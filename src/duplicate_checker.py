"""
Duplicate detection using difflib.SequenceMatcher.

Rule: two articles are duplicates when BOTH conditions hold:
  1. Their normalised titles share at least one "artist token"
     (a capitalised word of 2+ chars)
  2. Title similarity >= threshold (default 0.80)

The first-seen article is kept; subsequent duplicates contribute
their source URL and site name (both appended comma-separated).

`url` and `source_names` are always kept in sync as parallel
comma-separated lists so the frontend can zip them together:
  url          = "https://hiphopdx.com/...,https://xxlmag.com/..."
  source_names = "HipHopDX,XXL"
"""

import logging
import re
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from typing import Optional

from dateutil import parser as dateparser

logger = logging.getLogger(__name__)

# Words that look like common English words / stop words — not artist names
_STOPWORDS = {
    "the", "a", "an", "in", "on", "at", "to", "for", "of", "and", "or",
    "is", "was", "are", "has", "have", "had", "will", "with", "his", "her",
    "their", "he", "she", "they", "it", "its", "this", "that", "from",
    "new", "says", "about", "after", "over", "into", "up", "out", "off",
    "how", "why", "when", "what", "who", "not", "but", "by", "be", "been",
    "album", "single", "song", "track", "music", "rapper", "artist",
    "releases", "drops", "debut", "shares", "reveals", "announces",
}

# クロスラン重複判定で除外する追加 stopwords (汎用名詞・常出ハッシュタグ)
_HISTORY_STOPWORDS = _STOPWORDS | {
    "rap", "hop", "hip", "news", "video", "live", "show", "year", "day",
    "back", "make", "made", "first", "last", "feat", "feature", "ft",
    "hiphopnews", "hiphop",
}


def _normalise(title: str) -> str:
    title = title.lower()
    title = re.sub(r"[^\w\s]", " ", title)
    return re.sub(r"\s+", " ", title).strip()


def _artist_tokens(title: str) -> set[str]:
    """
    Return capitalised words from the ORIGINAL title as candidate artist names.
    Skips stop words, numbers, and single-char tokens.
    """
    tokens: set[str] = set()
    for word in title.split():
        clean = re.sub(r"[^\w]", "", word)
        if (
            len(clean) >= 2
            and word[0].isupper()
            and clean.lower() not in _STOPWORDS
            and not clean.isdigit()
        ):
            tokens.add(clean.lower())
    return tokens


def _similarity(t1: str, t2: str) -> float:
    return SequenceMatcher(None, _normalise(t1), _normalise(t2)).ratio()


def _shares_artist(t1: str, t2: str) -> bool:
    return bool(_artist_tokens(t1) & _artist_tokens(t2))


def _is_duplicate(a: dict, b: dict, threshold: float) -> bool:
    if _similarity(a["title"], b["title"]) < threshold:
        return False
    return _shares_artist(a["title"], b["title"])



# ─────────────────────────────────────────────────────────────────────
# 同一話題クラスタ判定 (固有名詞ペア + 追加シグナル)
# 言い回しが違う同一話題 (例: T.I. x Iggy Azalea を3媒体が別表現で報道)
# はタイトル類似度 0.8 に届かないため、共通する固有名詞ペア
# (2語以上の名前) に、もう1つの共通シグナル (別人名・イニシャル・
# 話題キーワード) が重なった場合に同一話題と判定する。
# ペア単独では判定しない (同じ2人の別事件を潰さないため)。
# ─────────────────────────────────────────────────────────────────────

_GENERIC_PAIR_WORDS = {
    "new", "york", "los", "angeles", "billboard", "hot", "grand",
    "hustle", "music", "video", "live", "show", "award", "awards",
}


def _proper_name_pairs(title: str) -> set[tuple[str, str]]:
    """タイトル中の連続する大文字始まり2語を固有名詞ペアとして抽出。
    例: "Iggy Azalea" -> {("iggy", "azalea")}"""
    pairs: set[tuple[str, str]] = set()
    for m in re.finditer(r"\b([A-Z][a-z]+(?:\s+[A-Z][a-z]+)+)\b", title or ""):
        words = [w.lower() for w in m.group(1).split()]
        for a, b in zip(words, words[1:]):
            if a in _STOPWORDS or b in _STOPWORDS:
                continue
            if a in _GENERIC_PAIR_WORDS or b in _GENERIC_PAIR_WORDS:
                continue
            pairs.add((a, b))
    return pairs


def _initial_tokens(text: str) -> set[str]:
    """T.I. のようなドット付きイニシャルを "ti" として抽出。
    短くて通常トークン化から漏れる名前をシグナル化する。"""
    return {
        m.group(0).replace(".", "").lower()
        for m in re.finditer(r"\b(?:[A-Za-z]\.){2,}", text or "")
    }


def _title_signal_tokens(title: str) -> set[str]:
    return _significant_tokens_from_title(title) | _initial_tokens(title)


def _is_same_story(a: dict, b: dict) -> bool:
    """固有名詞ペア共通 + 追加の共通シグナルで同一話題と判定。"""
    pairs_a = _proper_name_pairs(a.get("title", ""))
    pairs_b = _proper_name_pairs(b.get("title", ""))
    shared_pairs = pairs_a & pairs_b
    if not shared_pairs:
        return False
    pair_words = {w for pair in shared_pairs for w in pair}
    extra = (_title_signal_tokens(a.get("title", ""))
             & _title_signal_tokens(b.get("title", ""))) - pair_words
    if extra:
        return True
    return _similarity(a.get("title", ""), b.get("title", "")) >= 0.65


def deduplicate(articles: list[dict], threshold: float = 0.8) -> list[dict]:
    """
    Remove duplicates. Within a duplicate cluster the article with the
    longest RSS content (richest coverage) is kept; the others
    contribute their source URL / site name.

    `url` and `source_names` are kept as parallel comma-separated lists.
    """
    unique: list[dict] = []

    for article in articles:
        article = dict(article)
        if "source_names" not in article:
            article["source_names"] = article.get("source_name", "")

        merged = False
        for idx, existing in enumerate(unique):
            if _is_duplicate(existing, article, threshold) or _is_same_story(existing, article):
                urls = [u.strip() for u in existing["url"].split(",") if u.strip()]
                names = [n.strip() for n in existing.get("source_names", "").split(",")]
                while len(names) < len(urls):
                    names.append("")
                new_url = article["url"].strip()
                if new_url not in urls:
                    urls.append(new_url)
                    names.append(article.get("source_names", article.get("source_name", "")))

                # 内容が一番濃い (本文が一番長い) 記事を残す
                if len(article.get("content") or "") > len(existing.get("content") or ""):
                    keep = dict(article)
                    keep["url"] = ",".join(urls)
                    keep["source_names"] = ",".join(names)
                    unique[idx] = keep
                    logger.info(
                        f"Duplicate merged (richer kept):\n"
                        f"  keep → {keep['title'][:80]}\n"
                        f"  skip → {existing['title'][:80]}"
                    )
                else:
                    existing["url"] = ",".join(urls)
                    existing["source_names"] = ",".join(names)
                    logger.info(
                        f"Duplicate merged:\n"
                        f"  keep → {existing['title'][:80]}\n"
                        f"  skip → {article['title'][:80]}"
                    )
                merged = True
                break

        if not merged:
            unique.append(article)

    logger.info(f"Deduplication: {len(articles)} → {len(unique)} articles")
    return unique


# ─────────────────────────────────────────────────────────────────────
# クロスラン重複検出 (articles.json 履歴との照合)
# ─────────────────────────────────────────────────────────────────────
# 同一出来事を別ソースが時間差で報じたケースを検出する。
# 旧 _is_duplicate は同一 run 内のみが対象 (タイトル類似度) なので、
# 過去 cron run で既に Notion / articles.json に保存された記事との重複は
# 検出できなかった。ここで補完する。
#
# 言語: 新規記事は英語(RSS)、過去記事は日本語(タイトル/要約)+英語(ハッシュタグ)
# が混在する。直接の文字列類似度はクロス言語で機能しないため、
# **英語固有名詞トークンの集合論的一致** で判定する。
#
# 過去記事側の英語シグナル取得元:
#   1. ハッシュタグ (#KendrickLamar など、CamelCase 分解で {kendrick, lamar})
#   2. summary 内の "カタカナ（English）" 併記の英語部分
#      (translator.py のプロンプトで初出時の英語併記が義務化済)


def _significant_tokens_from_title(title: str) -> set[str]:
    """英語タイトルから有意な単語トークンを抽出。
    大文字制約を撤廃し sentence case / lowercase タイトルも処理する。
    ストップワードと文字数 (≥3) でフィルタ。"""
    tokens: set[str] = set()
    for word in (title or "").split():
        clean = re.sub(r"[^\w]", "", word).lower()
        if (
            len(clean) >= 3
            and clean not in _HISTORY_STOPWORDS
            and not clean.isdigit()
        ):
            tokens.add(clean)
    return tokens


def _decompose_camel(s: str) -> list[str]:
    """KendrickLamar → ['Kendrick', 'Lamar'], BIGSEAN → ['BIGSEAN'],
    GRAMMYs2026 → ['GRAMMY', 's']"""
    return re.findall(r"[A-Z][a-z]+|[A-Z]+(?=[A-Z]|$)|[a-z]+", s)


def _signature_from_past(past: dict) -> set[str]:
    """過去記事から英語シグナルトークン集合を抽出。
    ハッシュタグ + summary 内の (English) 併記部分を対象。"""
    sig: set[str] = set()

    # ハッシュタグ (already English mostly): "#KendrickLamar #NotLikeUs"
    for tag in (past.get("hashtags") or "").split():
        clean = tag.lstrip("#").strip()
        for part in _decompose_camel(clean):
            p = part.lower()
            if (
                len(p) >= 3
                and p not in _HISTORY_STOPWORDS
                and not p.isdigit()
            ):
                sig.add(p)

    # ドット付きイニシャル (例: #T.I. -> "ti")
    sig |= _initial_tokens(past.get("hashtags") or "")
    sig |= _initial_tokens(past.get("summary") or "")

    # summary の括弧内英語: 「ケンドリック・ラマー（Kendrick Lamar）」→ {kendrick, lamar}
    # 全角(）と半角() 両対応
    summary = past.get("summary") or ""
    for paren in re.findall(r"[（(]([A-Za-z][\w\s\-\.&']{1,60}?)[）)]", summary):
        for word in paren.split():
            clean = re.sub(r"[^\w]", "", word).lower()
            if (
                len(clean) >= 3
                and clean not in _HISTORY_STOPWORDS
                and not clean.isdigit()
            ):
                sig.add(clean)

    return sig


def _is_recent(published_at: str, cutoff: datetime) -> bool:
    if not published_at:
        return False
    try:
        dt = dateparser.parse(published_at)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt >= cutoff
    except Exception:
        return False


def filter_against_history(
    articles: list[dict],
    past_articles: list[dict],
    recency_days: int = 7,
    min_shared_tokens: int = 2,
) -> list[dict]:
    """新規 RSS 記事を articles.json の過去記事と照合し、
    同一出来事を報じた重複と判定されたものを除外する。

    判定:
      - 新規記事タイトルから固有名詞トークン群を抽出
      - 過去記事 (公開日時 が `recency_days` 日以内) のシグナルトークンと比較
      - 共通トークン数 >= `min_shared_tokens` で重複扱い

    引数:
      articles:      これから翻訳・保存しようとしている新規記事
      past_articles: 既に articles.json に存在する記事 (履歴)
      recency_days:  過去何日まで遡って比較するか (default 7)
      min_shared_tokens: 重複判定の閾値 (default 2)

    戻り値: 重複と判定されなかった記事のリスト
    """
    if not past_articles:
        return articles

    cutoff = datetime.now(timezone.utc) - timedelta(days=recency_days)

    # 過去記事のシグナルを事前計算 (新規記事数 × 過去記事数 のループのため)
    past_sigs: list[tuple[dict, set[str]]] = []
    for p in past_articles:
        if not _is_recent(p.get("published_at") or "", cutoff):
            continue
        sig = _signature_from_past(p)
        if sig:
            past_sigs.append((p, sig))

    if not past_sigs:
        return articles

    survivors: list[dict] = []
    skipped = 0
    for new in articles:
        new_tokens = _title_signal_tokens(new.get("title", ""))
        if len(new_tokens) < min_shared_tokens:
            # 判別材料が乏しいので除外せず通す (過剰除外を避ける)
            survivors.append(new)
            continue

        new_pairs = _proper_name_pairs(new.get("title", ""))
        match = None
        for past, past_sig in past_sigs:
            overlap = new_tokens & past_sig
            # 固有名詞ペア一致 + 追加シグナルは強い重複シグナル
            pair_hit = any(set(pair) <= past_sig for pair in new_pairs)
            if pair_hit:
                pair_words = {w for pair in new_pairs for w in pair}
                if overlap - pair_words:
                    match = (past, overlap)
                    break
            if len(overlap) < min_shared_tokens:
                continue
            # Jaccard 類似度で false positive を防止
            # (同じアーティストの別事件: overlap=1名前 だけでは通さない)
            jaccard = len(overlap) / len(new_tokens | past_sig)
            if jaccard >= 0.3:
                match = (past, overlap)
                break

        if match:
            past, overlap = match
            logger.info(
                f"Cross-run dup skipped:\n"
                f"  new  → {new.get('title', '')[:80]}\n"
                f"  past → {past.get('title', '')[:80]}\n"
                f"  共通トークン: {sorted(overlap)}"
            )
            skipped += 1
        else:
            survivors.append(new)

    logger.info(
        f"Cross-run dedup: {len(articles)} → {len(survivors)} "
        f"(履歴重複を {skipped} 件除外、過去比較対象 {len(past_sigs)} 件)"
    )
    return survivors
