#!/usr/bin/env python3
"""カテゴリ / タグの静的ページ (category/<slug>.html, tag/<slug>.html) を生成する。

data/articles.json を読み、8カテゴリと「記事3件以上のタグ」について
最新100件の記事一覧を実リンク付きで埋め込んだ静的HTMLを書き出す。
各ページには差分判定用のハッシュマーカーを埋め込み、内容が変わって
いないページは書き換えない。対象から外れた生成済みページは削除する。
"""
from __future__ import annotations

import hashlib
import html
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "articles.json"
CATEGORY_DIR = ROOT / "category"
TAG_DIR = ROOT / "tag"

SITE_URL = "https://thewatcherjp.com"
SITE_NAME = "THE WATCHER"
GA_ID = "G-SWZML504ND"
ADSENSE_CLIENT = "ca-pub-8582205342495931"
TEMPLATE_VERSION = "2"
DEFAULT_OGP_IMAGE = f"{SITE_URL}/assets/logo-mark.png"
MAX_ARTICLES = 100
MIN_TAG_ARTICLES = 3
INDEX_TAG_ARTICLES = 5
# Verified spellings of A$AP Rocky; keep legacy URLs accessible.
TAG_ALIASES = {"aaprocky": "asaprocky", "aasaprocky": "asaprocky"}
HASH_PLACEHOLDER = "__TAXONOMY_HASH__"

# (slug, 日本語ラベル, 英語ラベル, 説明文)
CATEGORIES = [
    ("news", "ニュース", "NEWS", "ヒップホップ／ラップシーンの最新ニュースを毎日更新。海外・国内アーティストの動向を日本語でお届けします。"),
    ("release", "リリース", "RELEASE", "新曲・アルバム・MVなど、ヒップホップの最新リリース情報をまとめてチェックできます。"),
    ("interview", "インタビュー", "INTERVIEW", "アーティストのインタビューや発言、制作の裏側に関する記事の一覧です。"),
    ("beef", "ビーフ", "BEEF", "ラッパー同士のビーフやディス、対立の経緯を追った記事の一覧です。"),
    ("live", "ライブ", "LIVE", "ライブ・フェス・ツアーなど、ヒップホップの公演情報をまとめた記事の一覧です。"),
    ("business", "ビジネス", "BUSINESS", "レーベル、契約、収益などヒップホップ・ビジネスに関する記事の一覧です。"),
    ("chart", "チャート", "CHART", "Billboardなど各種チャートの順位や記録に関する記事の一覧です。"),
    ("fashion", "ファッション", "FASHION", "スニーカー、ブランド、スタイルなどヒップホップ・ファッションの記事の一覧です。"),
]
# 既存ナビの並び (ニュース / リリース / ライブ / ビーフ / ビジネス)
NAV_SLUGS = ["news", "business", "beef", "release", "live"]

# articles.json の category 値 (日本語) と slug / 英語表記の両方を受け付ける
CATEGORY_SLUGS: dict[str, str] = {}
for _slug, _ja, _en, _desc in CATEGORIES:
    CATEGORY_SLUGS[_ja] = _slug
    CATEGORY_SLUGS[_slug] = _slug
    CATEGORY_SLUGS[_en.lower()] = _slug

CSS = """
:root{--navy:#0f1f38;--navy2:#1a3254;--gold:#c8a830;--gold2:#a8891f;--ink:#1a1a1a;--mut:#666;--line:#e8e4d8}
*{box-sizing:border-box}body{margin:0;background:#fff;color:var(--ink);font-family:'Noto Sans JP',sans-serif;line-height:1.7}
a{color:inherit;text-decoration:none}
.site-header{background:var(--navy);color:#fff}
.header-inner{max-width:1100px;margin:0 auto;padding:18px 20px 14px;display:flex;align-items:center;gap:32px;flex-wrap:wrap}
.logo{display:flex;align-items:center;gap:10px;font-family:'Bebas Neue',sans-serif;font-size:30px;letter-spacing:.12em;line-height:1}
.logo img{height:34px;width:auto}.logo span{color:var(--gold)}
.site-nav{display:flex;gap:22px;flex-wrap:wrap;font-size:14px;font-weight:500}.site-nav a{padding-bottom:2px;border-bottom:2px solid transparent}.site-nav a:hover{color:var(--gold);border-color:var(--gold)}
main{max-width:1100px;margin:0 auto;padding:36px 20px 72px}
.breadcrumb{font-size:13px;color:var(--mut);margin-bottom:28px}.breadcrumb a:hover{color:var(--gold2)}
.page-head{border-bottom:3px solid var(--navy);padding-bottom:20px;margin-bottom:34px}
.page-head .en{font-family:'Bebas Neue',sans-serif;color:var(--gold2);letter-spacing:.35em;font-size:15px;margin:0}
.page-head h1{font-family:'Noto Serif JP',serif;font-size:38px;margin:6px 0 10px;line-height:1.3;color:var(--navy)}
.page-head .desc{color:#444;margin:0;max-width:760px}.page-head .count{color:var(--mut);font-size:14px;margin:12px 0 0}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:28px 24px}
.card{background:#fff;border:1px solid var(--line);display:flex;flex-direction:column;transition:box-shadow .2s,transform .2s}
.card:hover{box-shadow:0 8px 24px rgba(15,31,56,.14);transform:translateY(-2px)}
.card .thumb{aspect-ratio:16/9;background:linear-gradient(135deg,var(--navy),var(--navy2));overflow:hidden}
.card .thumb img{width:100%;height:100%;object-fit:cover;display:block}
.card .body{padding:16px 18px 18px;display:flex;flex-direction:column;gap:8px;flex:1}
.card .meta{font-size:12px;color:var(--mut);display:flex;gap:12px;align-items:center}
.card .meta .cat{color:var(--gold2);font-weight:700}
.card h2{font-family:'Noto Serif JP',serif;font-size:18px;line-height:1.55;margin:0}
.card:hover h2{color:var(--navy2)}
.card .excerpt{font-size:14px;color:#555;margin:0;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.empty{color:var(--mut);padding:56px 0;text-align:center}
.site-footer{background:var(--navy);color:#cfd8e6;padding:36px 20px;text-align:center;font-size:13px}
.site-footer nav{display:flex;gap:20px;justify-content:center;flex-wrap:wrap;margin-bottom:16px}
.site-footer a:hover{color:var(--gold)}
@media(max-width:640px){.page-head h1{font-size:30px}.header-inner{gap:14px}.logo{font-size:26px}}
"""


def esc(value: object) -> str:
    return html.escape(str(value or ""), quote=True)


def article_date(article: dict) -> str:
    return str(article.get("published_at") or article.get("published_date") or article.get("imported_at") or article.get("date") or article.get("created_at") or "")


def date_label(article: dict) -> str:
    return article_date(article)[:10].replace("-", ".")


def excerpt(article: dict, limit: int = 120) -> str:
    text = ""
    for key in ("summary_jp", "summary", "description", "excerpt", "body_jp", "body"):
        if article.get(key):
            text = str(article[key])
            break
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"[#>*_`]", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit] + ("…" if len(text) > limit else "")


def thumbnail(article: dict) -> str:
    for key in ("image_url", "thumbnail", "image", "og_image"):
        value = str(article.get(key) or "").strip()
        if value:
            if value.startswith("//"):
                return "https:" + value
            if value.startswith("/"):
                return SITE_URL + value
            return value
    return ""


def proxy_img(url: str, w: int = 640) -> str:
    """外部画像をプロキシ経由にする (build_share_pages.py と同じ方式)。"""
    if not url or not url.startswith("http") or "thewatcherjp.com" in url:
        return url
    if "allhiphop.com" in url:
        stripped = url.split("://", 1)[-1]
        return f"https://i0.wp.com/{stripped}?w={w}&ssl=1"
    return f"https://images.weserv.nl/?url={quote(url, safe='')}&w={w}&output=webp"


def article_url(article: dict) -> str:
    return f"/articles/{quote(str(article.get('id')), safe='-_.')}.html"


def load_articles() -> list[dict]:
    if not DATA_FILE.exists():
        print(f"[taxonomy] {DATA_FILE} が見つかりません")
        return []
    data = json.loads(DATA_FILE.read_text(encoding="utf-8"))
    articles = data.get("articles", []) if isinstance(data, dict) else data
    articles = [a for a in articles if isinstance(a, dict) and a.get("id") and a.get("title")]
    articles.sort(key=article_date, reverse=True)
    return articles


def category_slug(article: dict) -> str:
    raw = str(article.get("category") or "").strip()
    return CATEGORY_SLUGS.get(raw, CATEGORY_SLUGS.get(raw.lower(), ""))


def extract_tags(article: dict) -> list[str]:
    raw = article.get("hashtags") or article.get("tags") or article.get("tag") or []
    if isinstance(raw, str):
        parts = [p for p in re.split(r"[\s,、]+", raw) if p.startswith("#")]
    elif isinstance(raw, (list, tuple)):
        parts = [str(p) for p in raw]
    else:
        parts = []
    tags = []
    for part in parts:
        tag = part.strip().lstrip("#").strip()
        if tag:
            tags.append(tag)
    return tags


def slugify_tag(tag: str) -> str:
    """タグ名をファイル名 slug に変換する (tag.html 側の JS と同じ規則)。

    小文字化し、空白/アンダースコアをハイフンに、文字・数字・ハイフン
    以外を除去する。日本語タグはそのまま残る (URL では percent-encode)。
    """
    slug = re.sub(r"[\s_]+", "-", tag.strip().lstrip("#").lower())
    slug = "".join(ch for ch in slug if ch.isalnum() or ch == "-")
    slug = re.sub(r"-+", "-", slug).strip("-")
    return TAG_ALIASES.get(slug, slug)


def collect_tags(articles: list[dict]) -> dict[str, dict]:
    """slug -> {name: 表示名, articles: [記事...]} (同一 slug は統合)"""
    grouped: dict[str, dict] = {}
    for article in articles:
        seen: set[str] = set()
        for tag in extract_tags(article):
            slug = slugify_tag(tag)
            if not slug or slug in seen:
                continue
            seen.add(slug)
            entry = grouped.setdefault(slug, {"names": Counter(), "articles": {}})
            entry["names"][tag] += 1
            entry["articles"][str(article["id"])] = article
    result = {}
    for slug, entry in grouped.items():
        name = entry["names"].most_common(1)[0][0]
        items = sorted(entry["articles"].values(), key=article_date, reverse=True)
        result[slug] = {"name": name, "articles": items}
    return result


def nav_html() -> str:
    by_slug = {slug: ja for slug, ja, _en, _desc in CATEGORIES}
    links = ['<a href="/">ALL</a>'] + [f'<a href="/category/{slug}.html">{esc(by_slug[slug])}</a>' for slug in NAV_SLUGS]
    links.append('<a href="/watch/">WATCH</a>')
    links.append('<a href="/search.html">検索</a>')
    return "".join(links)


def card_html(article: dict) -> str:
    thumb = thumbnail(article)
    thumb_html = (
        f'<div class="thumb"><img src="{esc(proxy_img(thumb))}" alt="{esc(article.get("title"))}" loading="lazy"></div>'
        if thumb else '<div class="thumb"></div>'
    )
    slug = category_slug(article)
    cat_label = str(article.get("category") or "")
    cat_html = f'<span class="cat">{esc(cat_label)}</span>' if cat_label else ""
    date = date_label(article)
    date_html = f'<time datetime="{esc(article_date(article)[:10])}">{esc(date)}</time>' if date else ""
    return (
        f'<article class="card"><a href="{esc(article_url(article))}">{thumb_html}'
        f'<div class="body"><div class="meta">{cat_html}{date_html}</div>'
        f'<h2>{esc(article.get("title"))}</h2>'
        f'<p class="excerpt">{esc(excerpt(article))}</p></div></a></article>'
    )


def render_page(kind: str, slug: str, label: str, en_label: str,
                description: str, articles: list[dict], total: int) -> str:
    canonical = f"{SITE_URL}/{kind}/{quote(slug)}.html"
    if kind == "category":
        page_title = f"{label}のヒップホップ記事一覧 | {SITE_NAME}"
        heading = label
    else:
        page_title = f"#{label} の記事一覧 | {SITE_NAME}"
        heading = f"#{label}"
    shown = articles[:MAX_ARTICLES]
    og_image = next((thumbnail(a) for a in shown if thumbnail(a)), DEFAULT_OGP_IMAGE)
    og_image_html = f'<meta property="og:image" content="{esc(og_image)}">\n' if og_image else ""
    twitter_card = "summary_large_image" if og_image else "summary"
    json_ld = {
        "@context": "https://schema.org",
        "@graph": [
            {
                "@type": "CollectionPage",
                "name": page_title,
                "description": description,
                "url": canonical,
                "inLanguage": "ja",
                "isPartOf": {"@type": "WebSite", "name": SITE_NAME, "url": SITE_URL + "/"},
            },
            {
                "@type": "ItemList",
                "numberOfItems": len(shown),
                "itemListElement": [
                    {
                        "@type": "ListItem",
                        "position": i + 1,
                        "url": SITE_URL + article_url(a),
                        "name": str(a.get("title") or ""),
                    }
                    for i, a in enumerate(shown)
                ],
            },
            {
                "@type": "BreadcrumbList",
                "itemListElement": [
                    {"@type": "ListItem", "position": 1, "name": "HOME", "item": SITE_URL + "/"},
                    {"@type": "ListItem", "position": 2, "name": heading, "item": canonical},
                ],
            },
        ],
    }
    json_ld_text = json.dumps(json_ld, ensure_ascii=False).replace("</", "<\\/")
    cards = "\n".join(card_html(a) for a in shown)
    listing = f'<div class="grid">\n{cards}\n</div>' if shown else '<p class="empty">記事はまだありません。</p>'
    if kind == "category":
        older = [a for a in articles[MAX_ARTICLES:] if not a.get("_noindex")]
        months = defaultdict(list)
        for a in older:
            months[article_date(a)[:7]].append(a)
        for month, entries in months.items():
            links = ''.join(f'<li><a href="{esc(article_url(a))}">{esc(a["title"])}</a></li>' for a in entries)
            listing += f'<details><summary>{esc(month)} の過去記事（{len(entries)}件）</summary><ul>{links}</ul></details>'
    count_note = f"全{total}件" + (f"（最新{len(shown)}件を表示）" if total > len(shown) else "")
    content = f"""<!DOCTYPE html>
<!-- taxonomy-hash:{HASH_PLACEHOLDER} -->
<html lang="ja">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{esc(page_title)}</title>
<meta name="description" content="{esc(description)}">
<meta name="robots" content="{'noindex' if kind == 'tag' and total < INDEX_TAG_ARTICLES else 'index'}, follow">
<link rel="canonical" href="{esc(canonical)}">
<link rel="icon" type="image/png" href="/assets/favicon.png">
<meta property="og:locale" content="ja_JP">
<meta property="og:type" content="website">
<meta property="og:site_name" content="{SITE_NAME}">
<meta property="og:title" content="{esc(page_title)}">
<meta property="og:description" content="{esc(description)}">
<meta property="og:url" content="{esc(canonical)}">
{og_image_html}<meta name="twitter:card" content="{twitter_card}">
<meta name="twitter:title" content="{esc(page_title)}">
<meta name="twitter:description" content="{esc(description)}">
<script type="application/ld+json">{json_ld_text}</script>
<script async src="https://www.googletagmanager.com/gtag/js?id={GA_ID}"></script>
<script>window.dataLayer=window.dataLayer||[];function gtag(){{dataLayer.push(arguments);}}gtag('js',new Date());gtag('config','{GA_ID}');</script>
<script async src="https://pagead2.googlesyndication.com/pagead/js/adsbygoogle.js?client={ADSENSE_CLIENT}" crossorigin="anonymous"></script>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=Noto+Sans+JP:wght@400;500;700&family=Noto+Serif+JP:wght@600;700&display=swap" rel="stylesheet">
<style>{CSS}</style>
<link rel="stylesheet" href="/assets/interaction.css">
<script src="/assets/interaction.js"></script>
</head>
<body>
<header class="site-header"><div class="header-inner">
<a class="logo" href="/"><img src="/assets/logo-mark.png" alt="">THE <span>WATCHER</span></a>
<nav class="site-nav">{nav_html()}</nav>
</div></header>
<main>
<nav class="breadcrumb"><a href="/">HOME</a> / {esc(heading)}</nav>
<div class="page-head">
<p class="en">{esc(en_label)}</p>
<h1>{esc(heading)}</h1>
<p class="desc">{esc(description)}</p>
<p class="count">{esc(count_note)}</p>
</div>
{listing}
</main>
<footer class="site-footer">
<nav>{nav_html()}<a href="/about.html">運営者情報</a><a href="/privacy.html">プライバシーポリシー</a><a href="/contact.html">お問い合わせ</a></nav>
<p>&copy; {SITE_NAME}</p>
</footer>
</body>
</html>
"""
    digest = hashlib.sha256((TEMPLATE_VERSION + content).encode("utf-8")).hexdigest()[:16]
    return content.replace(HASH_PLACEHOLDER, digest)


def write_page(path: Path, content: str) -> str:
    match = re.search(r"taxonomy-hash:([0-9a-f]+)", content)
    if path.exists() and match:
        existing = path.read_text(encoding="utf-8", errors="ignore")
        if f"taxonomy-hash:{match.group(1)}" in existing:
            return "skipped"
        path.write_text(content, encoding="utf-8", newline="\n")
        return "updated"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8", newline="\n")
    return "created"


def prune(directory: Path, expected: set[str]) -> int:
    """対象から外れた生成済みページ (ハッシュマーカー付き) を削除する。"""
    removed = 0
    if not directory.exists():
        return 0
    for path in directory.glob("*.html"):
        if path.name in expected:
            continue
        head = path.read_text(encoding="utf-8", errors="ignore")[:512]
        if "taxonomy-hash:" in head:
            path.unlink()
            removed += 1
    return removed


def main() -> None:
    articles = load_articles()
    if __package__:
        from .build_share_pages import excluded_archive
    else:
        from build_share_pages import excluded_archive
    excluded = excluded_archive(articles)
    for article in articles:
        article["_noindex"] = article["id"] in excluded
    stats: Counter = Counter()

    by_category: dict[str, list[dict]] = defaultdict(list)
    for article in articles:
        slug = category_slug(article)
        if slug:
            by_category[slug].append(article)

    expected_categories: set[str] = set()
    for slug, ja, en, description in CATEGORIES:
        items = by_category.get(slug, [])
        content = render_page("category", slug, ja, en, description, items, len(items))
        stats[write_page(CATEGORY_DIR / f"{slug}.html", content)] += 1
        expected_categories.add(f"{slug}.html")
    stats["deleted"] += prune(CATEGORY_DIR, expected_categories)

    expected_tags: set[str] = set()
    for slug, entry in sorted(collect_tags(articles).items()):
        items = entry["articles"]
        if len(items) < MIN_TAG_ARTICLES:
            continue
        name = entry["name"]
        description = f"「{name}」に関するヒップホップ記事を新しい順に紹介します。"
        if len(items) >= INDEX_TAG_ARTICLES:
            cats = Counter(str(a.get("category") or "") for a in items if a.get("category"))
            themes = "・".join(cat for cat, _ in cats.most_common(2))
            description += f" 掲載期間は{date_label(items[-1])}〜{date_label(items[0])}。主な分類は{themes}です。" if themes else ""
        content = render_page("tag", slug, name, "TAG", description, items, len(items))
        stats[write_page(TAG_DIR / f"{slug}.html", content)] += 1
        expected_tags.add(f"{slug}.html")
        for alias, target in TAG_ALIASES.items():
            if slug == target:
                alias_page = content.replace('content="index, follow"', 'content="noindex, follow"')
                alias_page = alias_page.replace("taxonomy-hash:", "taxonomy-hash:0")
                stats[write_page(TAG_DIR / f"{alias}.html", alias_page)] += 1
                expected_tags.add(f"{alias}.html")
    stats["deleted"] += prune(TAG_DIR, expected_tags)

    print(
        f"[taxonomy] category={len(expected_categories)} tag={len(expected_tags)} "
        f"created={stats['created']} updated={stats['updated']} "
        f"skipped={stats['skipped']} deleted={stats['deleted']}"
    )


if __name__ == "__main__":
    main()
