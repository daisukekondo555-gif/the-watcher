"""
THE WATCHER — Hip-Hop News Auto-Update
Entry point for GitHub Actions and local runs.

Required environment variables:
  GEMINI_API_KEY
  NOTION_API_KEY
  NOTION_DATABASE_ID

Optional:
  CONFIG_PATH  (default: config.json in the repo root)
"""

import json
import logging
import os
import sys

from src.rss_fetcher import fetch_all
from src.duplicate_checker import deduplicate, filter_against_history
from src.topic_filter import is_jpop_off_topic
from src.translator import process_articles
from src.notion_writer import save_all
from src.publication_budget import slots, prioritize

# Windows では標準出力が cp932 になるため UTF-8 に統一する
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def _require_env(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        logger.error(f"Missing required environment variable: {name}")
        sys.exit(1)
    return val


def load_config(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


OFF_TOPIC_PATH = "data/off_topic_urls.json"


def _load_off_topic_urls() -> set[str]:
    """永続ブロック済み URL を読み込む。"""
    try:
        with open(OFF_TOPIC_PATH, encoding="utf-8") as f:
            return set(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        return set()


def _save_off_topic_urls(new_urls: list[str]) -> None:
    """off_topic URL をブロックリストに追記。"""
    existing = _load_off_topic_urls()
    existing.update(u for u in new_urls if u)
    os.makedirs("data", exist_ok=True)
    with open(OFF_TOPIC_PATH, "w", encoding="utf-8") as f:
        json.dump(sorted(existing), f, ensure_ascii=False, indent=2)


def main() -> None:
    config_path = os.environ.get("CONFIG_PATH", "config.json")
    config = load_config(config_path)

    gemini_key = _require_env("GEMINI_API_KEY")
    notion_key = _require_env("NOTION_API_KEY")
    notion_db = _require_env("NOTION_DATABASE_ID")

    site = config.get("site_name", "THE WATCHER")
    logger.info("=" * 50)
    logger.info(f" {site} - Auto Update")
    logger.info("=" * 50)

    # ── Step 1: Fetch RSS ───────────────────────────────────────────────────
    logger.info("STEP 1 / 5 - Fetching RSS feeds")
    articles = fetch_all(
        sources=config["sources"],
        max_articles=config.get("max_articles_per_source", 20),
        max_age_hours=config.get("max_age_hours", 30),
    )

    if not articles:
        logger.warning("No articles fetched. Nothing to do.")
        return

    # ── Step 2: Filter already-known URLs (コスト最適化) ─────────────────
    # data/articles.json に既に記録されている URL は翻訳・保存済み。
    # ここで事前除外しておかないと process_articles で Claude を
    # 呼んでしまい、毎 run $2〜3 の重複課金が発生する。
    # (既存の save_article にも _article_exists チェックはあるが、それは
    #  翻訳の "後" なので Claude 呼び出しを止められない)
    logger.info("STEP 2 / 6 - Filtering already-known URLs")
    known_urls: set[str] = set()
    past_articles: list[dict] = []
    try:
        with open("data/articles.json", encoding="utf-8") as f:
            past_articles = json.load(f).get("articles", [])
        for a in past_articles:
            for u in (a.get("source_urls") or "").split(","):
                u = u.strip()
                if u:
                    known_urls.add(u)
    except FileNotFoundError:
        raise RuntimeError("Cannot enforce publication limit without import history")
    except Exception as e:
        raise RuntimeError("Cannot read publication history") from e

    # off_topic ブロックリストも統合 (翻訳済み + 非関連 = 二度と処理しない URL)
    blocked = _load_off_topic_urls()
    known_urls.update(blocked)

    before = len(articles)
    articles = [a for a in articles if a.get("url") not in known_urls]
    logger.info(
        f"  既知URL除外: {before} → {len(articles)} 件 "
        f"(除外 {before - len(articles)} 件, 既知URL DB {len(known_urls)} 件)"
    )

    if not articles:
        logger.info("新規記事なし。翻訳・保存はスキップ。")
        return

    # ── Step 2.5: J-POP / 国内チャート単独記事を翻訳前に除外 ─────────────
    # Billboard chart-beat 等の一般音楽媒体から入る邦楽ポップス記事対策。
    # URL は off_topic ブロックリストへ (再取得防止)。
    jpop = [a for a in articles if is_jpop_off_topic(a)]
    if jpop:
        articles = [a for a in articles if not is_jpop_off_topic(a)]
        _save_off_topic_urls([a.get("url") for a in jpop if a.get("url")])
        logger.info(f"  J-POP/国内チャート無関係 {len(jpop)} 件を除外 (永続ブロック):")
        for a in jpop:
            logger.info(f"    - {a.get('title', '')[:80]}")
    if not articles:
        logger.info("新規記事なし (J-POP除外後)。翻訳・保存はスキップ。")
        return

    # ── Step 3: Deduplicate within current run ──────────────────────────────
    # 同一 cron run 内で複数サイトが同一話題を報じている場合の重複統合
    logger.info("STEP 3 / 6 - Deduplication (within-run)")
    articles = deduplicate(
        articles,
        threshold=config.get("duplicate_threshold", 0.8),
    )

    if not articles:
        logger.warning("All articles were duplicates. Nothing new to save.")
        return

    # ── Step 4: Filter cross-run duplicates against history ─────────────────
    # 過去 cron run で既に保存された記事と同一出来事を報じる新規記事を
    # 翻訳前に除外する (Claude コストとサイト上の記事重複を同時に防止)。
    # 言語混在のため英語固有名詞トークンの集合一致で判定。
    logger.info("STEP 4 / 6 - Filtering cross-run duplicates against history")
    articles = filter_against_history(articles, past_articles)

    if not articles:
        logger.info("全記事が履歴と重複。翻訳・保存はスキップ。")
        return

    # ── Step 5: Translate & Categorise ──────────────────────────────────────
    # 固有名詞辞書を読み込み、プロンプト埋め込み + 後置換に使用
    name_mapping: dict = {}
    try:
        with open("data/name_mapping.json", encoding="utf-8") as f:
            name_mapping = json.load(f)
        logger.info(f"  固有名詞辞書: {len(name_mapping) - (1 if '__keep_english' in name_mapping else 0)} エントリ")
    except FileNotFoundError:
        logger.info("  data/name_mapping.json 不在 → 辞書なしで翻訳")
    except Exception as e:
        logger.warning(f"  name_mapping.json 読み込み失敗: {e}")

    logger.info("STEP 5 / 6 - Translating & categorising with Gemini Flash-Lite")
    capacity = slots(past_articles)
    if not capacity:
        logger.info("本日の時間帯別公開枠を消化済み。収集のみ。")
        return
    articles = process_articles(prioritize(articles)[:capacity + 2], gemini_key, name_mapping=name_mapping)

    # 翻訳失敗した記事を除外 — 英語のまま公開されるのを防ぐ。
    # translation_failed=True の記事は URL フィルタ (STEP 2) に登録されないため
    # 次回 cron で再取得→再翻訳される。
    failed = [a for a in articles if a.get("translation_failed")]
    if failed:
        articles = [a for a in articles if not a.get("translation_failed")]
        logger.warning(
            f"翻訳失敗 {len(failed)} 件を保存対象から除外 (次回 cron で再試行):"
        )
        for a in failed:
            logger.warning(f"  - {a.get('title', '')[:80]}")

    # ヒップホップ無関係記事を除外 — off_topic=True の記事は Notion に保存しない。
    # URL をブロックリストに追加して今後のcronでも再取得しないようにする。
    off_topic = [a for a in articles if a.get("off_topic")]
    if off_topic:
        articles = [a for a in articles if not a.get("off_topic")]
        _save_off_topic_urls([a.get("url") for a in off_topic if a.get("url")])
        logger.info(
            f"ヒップホップ無関係 {len(off_topic)} 件を除外 (永続ブロック):"
        )
        for a in off_topic:
            logger.info(f"  - {a.get('title', '')[:80]}")

    if not articles:
        logger.info("翻訳成功した記事なし。保存はスキップ。")
        return

    # ── Step 6: Save to Notion ───────────────────────────────────────────────
    logger.info("STEP 6 / 6 - Saving to Notion")
    saved = save_all(articles[:capacity], notion_key, notion_db)

    logger.info("=" * 50)
    logger.info(f" Done. {saved} new article(s) saved to Notion.")
    logger.info("=" * 50)


if __name__ == "__main__":
    main()
