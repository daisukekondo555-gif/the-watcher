"""
静的記事ページ生成スクリプト (方向性D)

articles/<id>.html を「完全な静的記事ページ」として生成する。
Google が JS 実行なしに記事本文を読めるため、インデックス登録率が根本的に改善される。

含まれる要素:
  - 記事本文 (articles.json の summary)
  - 記事固有の title / meta description / OGP / Twitter Card
  - canonical (自己参照: articles/XXX.html)
  - JSON-LD NewsArticle 構造化データ
  - ヒーロー画像 (wsrv.nl プロキシ経由)
  - カテゴリ・日付・読了時間・ソース情報
  - ハッシュタグリンク
  - シェアボタン (X + LINE)
  - 前後記事ナビゲーション
  - 同カテゴリ関連記事 (最大4件)
  - ヘッダー・フッター・ナビゲーション
  - 広告スロット
  - GA4 + AdSense

差分ビルド:
  content_hash + TEMPLATE_VERSION で判定。
  テンプレートバージョンが変わると全件再生成。
  記事データだけ変わった場合は該当記事のみ再生成。
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import math
import re
import sys
from pathlib import Path
from urllib.parse import quote, urlencode

if __package__:
    from .reader_note import reader_note
    from .archive_policy import archive_decisions
    from .build_taxonomy_pages import MIN_TAG_ARTICLES, collect_tags, slugify_tag
else:
    from reader_note import reader_note
    from archive_policy import archive_decisions
    from build_taxonomy_pages import MIN_TAG_ARTICLES, collect_tags, slugify_tag

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

ROOT = Path(__file__).resolve().parent.parent
ARTICLES_JSON = ROOT / "data" / "articles.json"
OUTPUT_DIR = ROOT / "articles"

SITE_URL = "https://thewatcherjp.com"
SITE_NAME = "THE WATCHER"
SITE_TAGLINE = "ヒップホップ・ジャーナル"
DEFAULT_OGP_IMAGE = f"{SITE_URL}/assets/logo-mark.png"
LOGO_URL = f"{SITE_URL}/assets/logo-mark.png"
DESC_MAX_LEN = 120

TEMPLATE_VERSION = 11

# カテゴリ静的ページ (category/<slug>.html) への対応表
CATEGORY_SLUGS = {
    "ニュース": "news",
    "リリース": "release",
    "インタビュー": "interview",
    "ビーフ": "beef",
    "ライブ": "live",
    "ビジネス": "business",
    "チャート": "chart",
    "ファッション": "fashion",
}


def _category_url(category: str) -> str:
    slug = CATEGORY_SLUGS.get((category or "").strip())
    if slug:
        return f"/category/{slug}.html"
    return f"/category.html?cat={quote(category or '')}"
HASH_MARKER_RE = re.compile(
    r"<!--\s*content_hash:\s*([0-9a-f]+(?:-hub)?)(?:\s+template_v:(\d+))?\s*-->"
)

GA_ID = "G-SWZML504ND"
ADSENSE_ID = "ca-pub-8582205342495931"


# ── Helpers ──────────────────────────────────────────────────────────────

def _esc(value: str) -> str:
    return html.escape(value or "", quote=True)


import re as _re

def _bold_numbers(escaped: str) -> str:
    return _re.sub(
        r'(\d[\d,\.]*\s*(?:ドル|円|ポンド|フィート|インチ|日間|週間|か月|ヶ月|年|位|冠|本|枚|曲|人|％|%))',
        r'<strong>\1</strong>', escaped)

def _body_html(summary: str, youtube_ids=None) -> str:
    """Render article body with lead box, subheads, paragraph spacing.

    Markers in summary text:
      【要点】 followed by up to 3 lines -> lead box
      lines starting with '## ' -> subhead
      【編集部の視点】 -> editorial block
    Old articles without markers still get paragraph styling.
    """
    if not summary:
        return ""
    main, sep, ed = summary.partition("【編集部の視点】")
    lines = [ln.rstrip() for ln in main.split("\n")]
    lead = []
    if lines and lines[0].strip() == "【要点】":
        lines = lines[1:]
        while lines and len(lead) < 3 and lines[0].strip():
            lead.append(lines[0].strip()); lines = lines[1:]
    out = []
    if lead:
        items = "<br>".join(_bold_numbers(_esc(x)) for x in lead)
        out.append(f'<div class="article-lead"><span class="article-lead-label">この記事の要点</span>{items}</div>')
    for ln in lines:
        t = ln.strip()
        if not t:
            continue
        if all(c in '.\u3002\u2026\u30fb' for c in t):
            continue
        if t.startswith("## "):
            out.append(f'<h2 class="article-subhead">{_esc(t[3:].strip())}</h2>')
        else:
            out.append(f'<p>{_bold_numbers(_esc(t))}</p>')
    html = f'<div class="article-text">{"".join(out)}</div>'
    for vid in (youtube_ids or [])[:3]:
        html += (f'<div class="article-video"><iframe src="https://www.youtube-nocookie.com/embed/{vid}" '
                 f'title="YouTube video" loading="lazy" allowfullscreen '
                 f'referrerpolicy="strict-origin-when-cross-origin"></iframe></div>')
    if sep:
        ed_paras = "".join(
            f'<p>{_esc(x.strip())}</p>' for x in ed.split("\n") if x.strip())
        if ed_paras:
            html += (f'<div class="article-editorial">'
                     f'<span class="article-editorial-label">編集部の視点</span>{ed_paras}</div>')
    return html

def _summarize(text: str, limit: int = DESC_MAX_LEN) -> str:
    s = (text or "").replace("\n", " ").replace("\r", " ").strip()
    s = re.sub(r"\s{2,}", " ", s)
    if len(s) > limit:
        s = s[: limit - 1].rstrip() + "…"
    return s


def _proxy_img(url: str, w: int = 640) -> str:
    if not url:
        return ""
    if url.startswith("https://thewatcherjp.com/assets/"):
        return url
    if "wsrv.nl" in url or "i0.wp.com/allhiphop.com" in url:  # already Photon
        return url
    if "allhiphop.com" in url:  # direct=Cloudflare bot block, wsrv=403 -> Photon
        return re.sub(r"^https?://(www\.)?allhiphop\.com/", "https://i0.wp.com/allhiphop.com/", url)
    return f"https://wsrv.nl/?url={quote(url, safe='')}&w={w}&output=webp"


_OG_SIZE_RE = re.compile(r"-(\d{3,4})x(\d{3,4})\.(?:jpg|jpeg|png|webp)", re.I)

def _og_size_tags(img_url: str) -> str:
    """og:image:width/height when the size is encoded in the filename.

    Meta caches link previews asynchronously; declaring dimensions lets
    the first share render the thumbnail without waiting for the image
    to be fetched and measured. Unknown size -> no tags (never guess).
    """
    m = _OG_SIZE_RE.search(img_url or "")
    if not m:
        return ""
    return (
        f'<meta property="og:image:width" content="{m.group(1)}">\n'
        f'<meta property="og:image:height" content="{m.group(2)}">\n'
    )


def _fmt_date_ja(iso: str) -> str:
    if not iso:
        return ""
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})", iso)
    if not m:
        return ""
    y, mo, d, h, mi = m.groups()
    return f"{y}年{int(mo)}月{int(d)}日 {h}:{mi}"


def _calc_read_time(text: str) -> int:
    length = len(re.sub(r"\s", "", text or ""))
    return max(1, math.ceil(length / 500))


def _build_breadcrumb_ld(article: dict) -> str:
    """BreadcrumbList 構造化データを生成する。"""
    category = article.get("category", "")
    title = article.get("title", "")
    aid = article["id"]
    items = [
        {"@type": "ListItem", "position": 1, "name": "ホーム", "item": SITE_URL + "/"},
    ]
    if category:
        items.append({
            "@type": "ListItem", "position": 2,
            "name": category,
            "item": f"{SITE_URL}{_category_url(category)}",
        })
    items.append({
        "@type": "ListItem",
        "position": len(items) + 1,
        "name": title,
    })
    ld = {
        "@context": "https://schema.org",
        "@type": "BreadcrumbList",
        "itemListElement": items,
    }
    return json.dumps(ld, ensure_ascii=False, separators=(",", ":"))


def _build_json_ld(article: dict) -> str:
    aid = article["id"]
    title = article.get("title", SITE_NAME)
    full_title = f"{title} — {SITE_NAME}"
    desc = _summarize(article.get("summary", ""))
    image_url = article.get("image_url") or DEFAULT_OGP_IMAGE
    published = article.get("published_at", "")
    source_url = (article.get("source_urls") or "").split(",")[0].strip()

    ld = {
        "@context": "https://schema.org",
        "@type": "NewsArticle",
        "headline": full_title,
        "description": desc,
        "image": image_url,
        "datePublished": published,
        "dateModified": article.get("imported_at") or published,
        "author": {
            "@type": "Organization",
            "name": "THE WATCHER編集部",
            "url": f"{SITE_URL}/about.html",
        },
        "publisher": {
            "@type": "NewsMediaOrganization",
            "name": SITE_NAME,
            "url": SITE_URL,
            "logo": {"@type": "ImageObject", "url": LOGO_URL},
        },
        "mainEntityOfPage": f"{SITE_URL}/articles/{aid}.html",
        "inLanguage": "ja",
    }
    if source_url:
        ld["isBasedOn"] = source_url
    return json.dumps(ld, ensure_ascii=False, separators=(",", ":"))


def _build_hashtag_links(hashtags: str, static_tags: set[str]) -> str:
    tags = [t for t in (hashtags or "").split() if t.startswith("#")]
    return " ".join(
        f'<a href="/tag/{quote(slug)}.html">{_esc(t)}</a>'
        if (slug := slugify_tag(t)) in static_tags else _esc(t) for t in tags
    ) if tags else _esc(hashtags or "")


def _build_share_buttons(title: str, article_id: str) -> str:
    share_url = f"{SITE_URL}/articles/{article_id}.html"
    x_text = quote(f"{title} — {SITE_NAME}", safe="")
    x_href = f"https://twitter.com/intent/tweet?text={x_text}&url={quote(share_url, safe='')}"
    line_href = f"https://social-plugins.line.me/lineit/share?url={quote(share_url, safe='')}"
    return f"""<div class="share-row">
<a class="share-btn share-btn-x" href="{_esc(x_href)}" target="_blank" rel="noopener">
<svg width="13" height="13" viewBox="0 0 24 24" fill="currentColor"><path d="M18.244 2.25h3.308l-7.227 8.26 8.502 11.24H16.17l-4.714-6.231-5.401 6.231H2.744l7.736-8.851L2.25 2.25h6.861l4.258 5.631zm-1.161 17.52h1.833L7.084 4.126H5.117z"/></svg>
POST</a>
<a class="share-btn share-btn-line" href="{_esc(line_href)}" target="_blank" rel="noopener">
<svg width="13" height="13" viewBox="0 0 512 512" fill="currentColor"><path d="M256 48C141 48 48 124.5 48 219c0 70.5 47.5 131.7 118.4 163.4-5.2 19.4-18.8 70.5-21.6 81.5-.3 1.3.5 2.6 1.8 2.9.7.2 1.4 0 2-.5 2.7-2 99.1-65.7 111.1-73.7C267.3 394.4 275.5 396 284 396c-5.3-1.2-10.5-2.3 0 0h-28c115 0 208-76.5 208-171S371 48 256 48z"/></svg>
LINE</a>
</div>"""


def _build_article_nav(articles: list[dict], idx: int) -> str:
    prev_a = articles[idx + 1] if idx + 1 < len(articles) else None
    next_a = articles[idx - 1] if idx > 0 else None
    if not prev_a and not next_a:
        return ""

    def _nav_link(a, direction, css_extra=""):
        if not a:
            return '<div class="article-nav-spacer"></div>'
        label = "← 前の記事" if direction == "prev" else "次の記事 →"
        return (
            f'<a class="article-nav-link{css_extra}" href="/articles/{a["id"]}.html">'
            f'<div class="article-nav-dir">{label}</div>'
            f'<div class="article-nav-title">{_esc(a.get("title",""))}</div></a>'
        )

    return (
        '<div class="article-nav">'
        + _nav_link(prev_a, "prev", " nav-prev")
        + _nav_link(next_a, "next", " nav-next")
        + "</div>"
    )


def _related_map(articles: list[dict], max_items: int = 5) -> dict[str, list[dict]]:
    """関連記事を全記事分まとめて選ぶ（インデックス対策の内部リンク）。

    - 共有ハッシュタグは希少なものほど重く（#Drake 等のアーティスト名が効き、
      #HipHopNews のような汎用タグはほぼ効かない）
    - 同カテゴリは候補の母集団として使い、記事ごとに回転させて分散させる
    - 既に多くリンクされた記事にはペナルティを付け、孤立記事を減らす
    """
    n = len(articles)
    tag_freq: dict[str, int] = {}
    tag_index: dict[str, list[int]] = {}
    cat_index: dict[str, list[int]] = {}
    tags_of: list[set[str]] = []
    for i, a in enumerate(articles):
        tags = {t.lower() for t in (a.get("hashtags") or "").split() if t.startswith("#")}
        tags_of.append(tags)
        for t in tags:
            tag_freq[t] = tag_freq.get(t, 0) + 1
            tag_index.setdefault(t, []).append(i)
        cat_index.setdefault(a.get("category", ""), []).append(i)

    def _ts(a: dict) -> float:
        try:
            from datetime import datetime
            return datetime.fromisoformat((a.get("published_at") or "").replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0.0

    times = [_ts(a) for a in articles]
    inbound = [0] * n
    result: dict[str, list[dict]] = {}
    for i, a in enumerate(articles):
        cand: dict[int, float] = {}
        for t in tags_of[i]:
            w = math.log((n + 1) / (tag_freq[t] + 1))  # 希少タグほど大きい
            if w < 1.0:
                continue  # 汎用タグは関連判定に使わない
            for j in tag_index[t]:
                if j != i:
                    cand[j] = cand.get(j, 0.0) + w
        # 同カテゴリ候補: 位置を回転させて毎回同じ記事に寄らないようにする
        same_cat = cat_index.get(a.get("category", ""), [])
        if same_cat:
            start = (i * 7) % len(same_cat)
            for k in range(min(60, len(same_cat))):
                j = same_cat[(start + k) % len(same_cat)]
                if j != i:
                    cand[j] = cand.get(j, 0.0) + 0.5
        scored = []
        for j, base in cand.items():
            score = base
            if times[i] and times[j]:
                diff_days = abs(times[i] - times[j]) / 86400
                if diff_days < 30:
                    score += 0.5
                elif diff_days < 180:
                    score += 0.2
            score -= inbound[j] * 1.2  # 被リンク分散
            tie = int(hashlib.md5(f"{a.get('id')}:{articles[j].get('id')}".encode()).hexdigest()[:6], 16) / 0xFFFFFF
            scored.append((score + tie * 0.01, j))
        scored.sort(key=lambda x: -x[0])
        picked = [articles[j] for _, j in scored[:max_items]]
        for _, j in scored[:max_items]:
            inbound[j] += 1
        result[a.get("id", "")] = picked
    return result


def _build_related(article: dict, articles: list[dict], max_items: int = 5,
                   related: list[dict] | None = None) -> str:
    if related is None:
        related = _related_map(articles, max_items).get(article.get("id", ""), [])
    if not related:
        return ""

    items_html = ""
    for a in related:
        img_url = a.get("image_url", "")
        if img_url:
            img = (
                f'<img src="{_esc(_proxy_img(img_url))}" referrerpolicy="no-referrer" '
                f'style="width:90px;height:60px;object-fit:cover;flex-shrink:0;" alt="">'
            )
        else:
            img = '<div class="news-thumb-placeholder"></div>'
        items_html += (
            f'<a href="/articles/{a["id"]}.html" class="news-item" style="text-decoration:none;">'
            f'{img}<div class="news-content">'
            f'<div class="news-cat">{_esc(a.get("category",""))}</div>'
            f'<div class="news-title">{_esc(a.get("title",""))}</div>'
            f'<div class="news-meta">{_fmt_date_ja(a.get("published_at",""))}</div>'
            f'</div></a>'
        )

    return (
        '<div class="sec-label"><span>RELATED ARTICLES</span></div>'
        f'<div class="related-grid">{items_html}</div>'
    )


def _build_source_block(source_urls: str, source_names: str) -> str:
    urls = [u.strip() for u in (source_urls or "").split(",") if u.strip()]
    names = [n.strip() for n in (source_names or "").split(",") if n.strip()]
    if not urls:
        return ""
    links = "".join(
        f'<a href="{_esc(u)}" target="_blank" rel="noopener">via {_esc(names[i] if i < len(names) else u)} ↗</a>'
        for i, u in enumerate(urls)
    )
    return (
        '<div class="article-source-block">'
        '<div class="article-source-label">SOURCE</div>'
        f'<div class="article-via-links">{links}</div></div>'
    )



# ── Topic hubs ───────────────────────────────────────────────────────────
# 編集者が選んだ記事だけを束ねる静的ハブページ (/topics/<slug>/）。
# 選定記事には記事ページからハブへの戻りリンクが付く。戻りリンクの有無は
# content_hash マーカーの "-hub" サフィックスで差分判定するため、
# 選定の追加・削除では該当記事だけが再生成される（全件再生成なし）。

JAY_Z_RANKING = """<section class="hub-ranking" style="overflow-wrap:anywhere">
<h2>もっと深く聴く：Okayplayer選 JAY-Z全30曲ベスト</h2>
<p>『Reasonable Doubt』の発売30周年に合わせ、Okayplayerが「30年で30曲」を選びました。評価の基準はパフォーマンス、革新性、音楽性、文化的影響、歴史的重要性、そして内容。客演バースやフリースタイルは対象外です。</p>
<p style="margin-top:1em">まず聴く3曲の次に、どこから掘るか。そんなときの地図になるのが、このランキングです。「Empire State of Mind」と「Izzo (H.O.V.A.)」は、どちらも30位以内に入っていません。</p>
<ol style="padding-left:2.4em;line-height:2">
<li class="hub-pick"><h3>Public Service Announcement (Interlude)（2003）</h3><p>人物描写、格好つけ、音の気持ちよさがそろい、世代を問わず歌える。そのすべてを同時にやっている曲は他にない、というのが1位の理由です。</p></li>
<li class="hub-pick"><h3>Can I Live（1996）</h3><p>貧困とハッスルの矛盾を最も濃く描いた、『Reasonable Doubt』の核心。</p></li>
<li class="hub-pick"><h3>Dead Presidents II（1996）</h3><p>映画のような情景描写と、危険さえ魅力的に見せてしまう危うさ。</p></li>
<li class="hub-pick"><h3>Big Pimpin' feat. UGK（1999）</h3><p>TimbalandのビートにUGKを迎え、商業的な頂点の一つを築いた曲。</p></li>
<li class="hub-pick"><h3>Hard Knock Life (Ghetto Anthem)（1998）</h3><p>『Annie』のサンプリングを機に、マフィア路線から白TとTimbsの地に足のついた姿へ。</p></li>
<li class="hub-pick"><h3>Where I'm From（1997）</h3><p>ニューヨーク賛歌の裏側にあるMarcyの現実を、最も正確に描いた曲。</p></li>
<li class="hub-pick"><h3>Streets Is Watching（1997）</h3><p>ドラッグゲームの危険を描く手引書のような曲。Biggieが繰り返し聴いたという逸話も。</p></li>
<li class="hub-pick"><h3>Can't Knock the Hustle feat. Mary J. Blige（1996）</h3><p>デビューアルバムの冒頭で、その後のすべてを予告した滑らかさ。</p></li>
<li class="hub-pick"><h3>Otis with Kanye West（2011）</h3><p>Otis Reddingのフリップに乗せて、二人が互角に渡り合った瞬間。</p></li>
<li class="hub-pick" style="margin-bottom:14px"><h3>U Don't Know（2001）</h3><p>Just Blazeのチップマンク・ソウルと、普段はクールなJAY-Zが見せる熱量。</p></li>
<li>What More Can I Say（2003）</li>
<li>99 Problems（2003）</li>
<li>Takeover（2001）</li>
<li>Never Change（2001）</li>
<li>D'Evils（1996）</li>
<li>Song Cry（2001）</li>
<li>Dirt Off Your Shoulder（2003）</li>
<li>Hovi Baby（2002）</li>
<li>Imaginary Players（1997）</li>
<li>I Just Wanna Love U (Give It 2 Me)（2000）</li>
<li>Renegade feat. Eminem（2001）</li>
<li>Intro（2000）</li>
<li>N—a What, N—a Who (Originator 99) feat. Big Jaz &amp; Amil（1998）</li>
<li>Fallin'（2007）</li>
<li>So Ghetto（1999）</li>
<li>Smile feat. Gloria Carter（2017）</li>
<li>Marcy Me（2017）</li>
<li>A Week Ago feat. Too Short（1998）</li>
<li>Ghost of Soulja Slim with Jay Electronica（2020）</li>
<li>A Million and One Questions (DJ Premier Extended Remix)（1998）</li>
</ol>
<div class="hub-pick"><p>29位の「Ghost of Soulja Slim」は例外です。Okayplayerは、JAY-ZがJay Electronicaのアルバム全10曲中8曲にクレジットなしで参加しているため、実質的なコラボとみなしたと説明しています。</p></div>
<p style="margin-top:14px;font-size:13px;color:#444">出典：Okayplayer（Peter A. Berry、Dash Lewis、Abe Beame、John Kennedy、andre gee）<br>
<a href="https://x.com/okayplayer/status/2070206711542272040" target="_blank" rel="noopener" style="color:#0f1f38">The Actual 30 Best JAY-Z Songs of All Time, Ranked ↗</a></p>
</section>
"""

TOPIC_HUBS = [
    {
        "slug": "jay-z",
        "ranking_html": JAY_Z_RANKING,
        "title": "JAY-Z（ジェイ・Z）入門｜名盤・代表曲と2027年スーパーボウル",
        "description": "JAY-Zの名盤2枚とまず聴く3曲、2027年スーパーボウル ハーフタイム出演の確定情報、背景を読む関連記事をまとめた入門ページ。",
        "intro": (
            "ブルックリン出身のラッパー、JAY-Z（ジェイ・Z）。1996年のデビューから30年、"
            "音楽だけでなくビジネスでもヒップホップの景色を変え続けてきた存在です。"
            "2027年2月15日（日本時間）には第61回スーパーボウルのハーフタイムショーへの出演が予定されています。"
            "このページでは、出演の確定情報、まず聴くべき名盤と代表曲、そして背景が分かる関連記事をまとめました。"
        ),
        "event_heading": "2027年スーパーボウル ハーフタイム出演",
        "event_body": (
            "JAY-Zは2027年2月15日（日本時間）に開催される第61回スーパーボウルの"
            "ハーフタイムショーに出演する予定です。"
            "日本国内での放送・配信の有無や、ショーの登場時刻・セットリストは現時点で未確認のため、"
            "確定情報が出次第このページと関連記事でお伝えします。"
        ),
        "albums": [
            ("Reasonable Doubt（1996）",
             "デビュー作にして不朽の名盤。ストリートの現実と野心を描いたリリックは、30年経った今も色あせていません。まずここから。"),
            ("The Blueprint（2001）",
             "ソウル・サンプリングを軸にしたプロダクションで時代を定義した一枚。JAY-Zの頂点期を象徴するアルバムです。"),
        ],
        "songs": [
            ("Empire State of Mind（feat. Alicia Keys）",
             "ニューヨークへの愛を歌ったアンセム。JAY-Zを初めて聴くならこの曲から。"),
            ("99 Problems",
             "リック・ルービン制作のロックなビートに乗る、鋭さとユーモアが同居した代表曲。"),
            ("Izzo (H.O.V.A.)",
             "ジャクソン5をサンプリングした『The Blueprint』の顔。キャッチーさと技巧の両立を聴いてほしい一曲。"),
        ],
        "articles": [
            ("379913ba47ba816c9dd0d150dbcfc22e", "デビュー作『Reasonable Doubt』が今なおクラシックと呼ばれる理由を掘り下げた記事。"),
            ("346913ba47ba818aa58df6c233ed7bf6", "名盤『The Blueprint』にまつわる謎めいた起源説を追った読み物。"),
            ("351913ba47ba8150ada8f28672cb7854", "NYタイムズが選ぶ偉大なソングライターに名を連ねた評価の背景。"),
            ("350913ba47ba81fe96e9d381ade4d2c9", "本人が新進アーティストへ語った、普遍的な楽曲制作の知恵。"),
            ("371913ba47ba81f0a0eedd352d1de3f5", "Roots Picnicのヘッドライナー公演で何が起きたかを伝える現地レポート。"),
            ("385913ba47ba8147a665cac3cfb59cf4", "『Reasonable Doubt』30周年をニューヨークで祝った体験型イベントの様子。"),
            ("37a913ba47ba81b7b035dd8fdc80b6a4", "パリとロサンゼルスでの30周年記念公演の発表を伝える記事。"),
            ("374913ba47ba816eaaaff806a5d9dcd7", "長年の盟友Lenny SがJAY-Zの遺産を祝うイベントを主催した話。"),
            ("362913ba47ba81c38db7ee6779c7ae08", "ドレイクとの尊敬とビーフの歴史を振り返る長編。"),
            ("436913ba47ba81029e1cedf4cc2ac9a4", "財団を通じてブルックリンの子供たちへギフトを贈る、慈善活動の一面。"),
        ],
        "related_match": r"JAY-Z|ジェイ・Z|Jay-Z",
        "backlink_text": "JAY-Zの名盤と関連記事を読む",
        # ヒーロー画像は既存記事で使用中のものを流用（新規転載を増やさない）
        "hero_image_url": "https://hiphopwired.com/wp-content/uploads/sites/43/2026/06/17806800870069.jpg?quality=85&strip=all&w=1024&crop=0,0,100,602px",
        "hero_image_alt": "JAY-Z",
        "hero_credit_article_id": "379913ba47ba816c9dd0d150dbcfc22e",
        "external_links": [
            ("Apple Music特集『ジェイ・Z：ハーフタイムへの道』",
             "https://music.apple.com/jp/multi-room/6799221010"),
        ],
    },
]

HUB_ARTICLE_IDS = {aid for hub in TOPIC_HUBS for aid, _ in hub["articles"]}
HUB_BY_ARTICLE = {aid: hub for hub in TOPIC_HUBS for aid, _ in hub["articles"]}


def excluded_archive(articles):
    hub_ids = set(HUB_ARTICLE_IDS)
    for hub in TOPIC_HUBS:
        matches = (a['id'] for a in articles if a['id'] not in HUB_ARTICLE_IDS and re.search(hub['related_match'], a['title']))
        from itertools import islice
        hub_ids.update(islice(matches, 6))
    return archive_decisions(articles, hub_ids)


def _hub_card(article: dict, reason: str = "") -> str:
    date = _fmt_date_ja(article.get("published_at", ""))[:12]
    reason_html = f'<div class="hub-reason">{_esc(reason)}</div>' if reason else ""
    return (
        f'<a class="hub-card" href="/articles/{article["id"]}.html">'
        f'<div class="hub-card-date">{_esc(date)}</div>'
        f'<div class="hub-card-title">{_esc(article.get("title", ""))}</div>'
        f"{reason_html}</a>"
    )


def _render_topic_hub(hub: dict, articles: list[dict]) -> str:
    by_id = {a["id"]: a for a in articles}
    selected = [(by_id[aid], reason) for aid, reason in hub["articles"] if aid in by_id]
    selected_ids = {a["id"] for a, _ in selected}
    pat = re.compile(hub["related_match"])
    related = [a for a in articles
               if a["id"] not in selected_ids and pat.search(a.get("title", ""))][:6]
    canonical = f"{SITE_URL}/topics/{hub['slug']}/"
    t, d = _esc(hub["title"]), _esc(hub["description"])
    albums_html = "".join(
        f'<div class="hub-pick"><h3>{_esc(name)}</h3><p>{_esc(text)}</p></div>'
        for name, text in hub["albums"])
    songs_html = "".join(
        f'<div class="hub-pick"><h3>{_esc(name)}</h3><p>{_esc(text)}</p></div>'
        for name, text in hub["songs"])
    cards_html = "".join(_hub_card(a, r) for a, r in selected)
    related_html = "".join(_hub_card(a) for a in related)
    hero_html = ""
    if hub.get("hero_image_url"):
        credit = ""
        if hub.get("hero_credit_article_id"):
            credit = (f'<figcaption class="hub-hero-credit">写真は関連記事'
                      f'<a href="/articles/{hub["hero_credit_article_id"]}.html">'
                      f'『Reasonable Doubt』クラシック論</a>より</figcaption>')
        hero_html = (f'<figure class="hub-hero"><img src="{_esc(_proxy_img(hub["hero_image_url"], 1200))}" '
                     f'alt="{_esc(hub.get("hero_image_alt", ""))}" fetchpriority="high">{credit}</figure>')
    ext_html = "".join(
        f'<a class="hub-ext" href="{_esc(u)}" target="_blank" rel="noopener">{_esc(label)} ↗</a>'
        for label, u in hub.get("external_links", []))
    if ext_html:
        ext_html = f'<div class="hub-ext-links">{ext_html}</div>'
    return f"""<!doctype html>
<html lang="ja">
<head>
<script async src="https://www.googletagmanager.com/gtag/js?id={GA_ID}"></script>
<script>window.dataLayer=window.dataLayer||[];function gtag(){{dataLayer.push(arguments)}}gtag('js',new Date());gtag('config','{GA_ID}');</script>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<link rel="icon" type="image/png" href="/assets/favicon.png">
<title>{t} — {SITE_NAME}</title>
<meta name="description" content="{d}">
<link rel="canonical" href="{canonical}">
<meta name="robots" content="index,follow">
<meta property="og:type" content="website">
<meta property="og:site_name" content="{SITE_NAME}">
<meta property="og:title" content="{t}">
<meta property="og:description" content="{d}">
<meta property="og:image" content="{_esc(_proxy_img(hub['hero_image_url'], 1200)) if hub.get('hero_image_url') else DEFAULT_OGP_IMAGE}">
<meta property="og:url" content="{canonical}">
<meta property="og:locale" content="ja_JP">
<meta name="twitter:card" content="summary_large_image">
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=Noto+Serif+JP:wght@700;900&family=Noto+Sans+JP:wght@400;500&display=swap" rel="stylesheet">
<link rel="stylesheet" href="/assets/header.css">
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
html,body{{background:#fff;color:#222;font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:16px;line-height:1.85;font-weight:500;letter-spacing:.01em}}
.breadcrumb{{border-bottom:1px solid #f0f0f0;padding:10px 24px;font-size:11px;color:#bbb}}
.breadcrumb a{{color:#0f1f38;text-decoration:none}}
.hub-wrap{{max-width:760px;margin:0 auto;padding:36px 24px 60px}}
.hub-hero{{margin:0 0 28px}}
.hub-hero img{{width:100%;height:auto;display:block}}
.hub-hero-credit{{font-size:11px;color:#999;margin-top:6px;text-align:right}}
.hub-hero-credit a{{color:#999}}
.hub-ext-links{{margin-top:16px}}
.hub-ext{{display:inline-block;border:1px solid rgba(255,255,255,.5);color:#fff;text-decoration:none;padding:8px 16px;font-size:13px}}
.hub-ext:hover{{background:rgba(255,255,255,.12)}}
.hub-kicker{{font-family:'Bebas Neue',sans-serif;letter-spacing:3px;font-size:12px;color:#c8a830;margin-bottom:8px}}
h1{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:28px;font-weight:900;line-height:1.6;margin-bottom:16px}}
.hub-intro{{font-size:16px;line-height:1.85;color:#222;margin-bottom:36px}}
h2{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:20px;font-weight:900;border-bottom:2px solid #0f1f38;padding-bottom:8px;margin:36px 0 16px}}
.hub-event{{background:#0f1f38;color:#fff;padding:22px 24px}}
.hub-event h2{{border:none;color:#fff;margin:0 0 10px;padding:0}}
.hub-event p{{line-height:1.9;color:rgba(255,255,255,.88)}}
.hub-pick{{padding:14px 0;border-bottom:1px solid #eee}}
.hub-pick h3{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:16px;margin-bottom:4px}}
.hub-pick p{{color:#222;line-height:1.85}}
.hub-card{{display:block;padding:16px 0;border-bottom:1px solid #eee;text-decoration:none;color:inherit}}
.hub-card:hover .hub-card-title{{text-decoration:underline}}
.hub-card-date{{font-size:11px;color:#999}}
.hub-card-title{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:16px;font-weight:700;line-height:1.6}}
.hub-reason{{font-size:13px;color:#555;margin-top:4px;line-height:1.8}}
footer{{background:#0f1f38;border-top:2px solid #c8a830}}.footer-inner{{padding:0 24px;height:58px;display:flex;align-items:center;justify-content:flex-end}}
</style>
<link rel="stylesheet" href="/assets/interaction.css">
<script src="/assets/interaction.js"></script>
</head>
<body>
<header>
<a class="logo-wrap" href="/"><div class="logo-en"><span>THE</span><img class="logo-mark" src="/assets/logo-mark.png" alt=""><span>WATCHER</span></div><div class="logo-ja">ザ・ウォッチャー</div></a>
</header>
<div class="breadcrumb"><a href="/">ホーム</a> › {_esc(hub["title"])}</div>
<main class="hub-wrap">
<div class="hub-kicker">TOPIC GUIDE</div>
<h1>{t}</h1>
{hero_html}
<p class="hub-intro">{_esc(hub["intro"])}</p>
<section class="hub-event">
<h2>{_esc(hub["event_heading"])}</h2>
<p>{_esc(hub["event_body"])}</p>
{ext_html}
</section>
<h2>まず聴く名盤2枚</h2>
{albums_html}
<h2>まず聴く3曲</h2>
{songs_html}
{hub.get('ranking_html', '')}<h2>背景を読む記事</h2>
{cards_html}
<h2>更新された関連記事</h2>
{related_html}
</main>
<footer><div class="footer-inner"><div style="display:flex;flex-direction:row;align-items:center;gap:24px">
<a href="/about.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">About Us</a>
<a href="/privacy.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">プライバシーポリシー</a>
<a href="/contact.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">お問い合わせ</a>
<div style="font-size:10px;color:rgba(255,255,255,.25);letter-spacing:1px">© 2026 THE WATCHER</div>
</div></div></footer>
</body>
</html>"""


def _build_topic_hubs(articles: list[dict]) -> None:
    for hub in TOPIC_HUBS:
        out = ROOT / "topics" / hub["slug"] / "index.html"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(_render_topic_hub(hub, articles), encoding="utf-8")
        logger.info(f"topic hub built: /topics/{hub['slug']}/")


# ── Main template ────────────────────────────────────────────────────────

def _render_article_page(article: dict, articles: list[dict], idx: int, related_map: dict | None, static_tags: set[str]) -> str:
    aid = article["id"]
    raw_title = article.get("title", SITE_NAME)
    full_title = f"{raw_title} — {SITE_NAME}"
    desc = _summarize(article.get("summary", "")) or f"{SITE_NAME} — {SITE_TAGLINE}"
    image_url = article.get("image_url") or DEFAULT_OGP_IMAGE
    summary = article.get("summary", "")
    category = article.get("category", "")
    published = article.get("published_at", "")
    source_urls = article.get("source_urls", "")
    source_names = article.get("source_names", "")
    hashtags = article.get("hashtags", "")
    content_hash = article.get("content_hash", "")
    hub = HUB_BY_ARTICLE.get(aid)
    if content_hash:
        links = _build_hashtag_links(hashtags, static_tags)
        content_hash = hashlib.sha256((content_hash + links + article.get("_reader_note", "") + ("noindex" if article.get("_noindex") else "")).encode()).hexdigest()
    marker_hash = content_hash + "-hub" if hub and content_hash else content_hash
    hub_backlink = (
        f'<div class="hub-backlink"><a href="/topics/{hub["slug"]}/">{_esc(hub["backlink_text"])} →</a></div>'
        if hub else ""
    )

    t = _esc(full_title)
    d = _esc(desc)
    img = _esc(_proxy_img(image_url, 1200) if "allhiphop.com" in image_url else image_url)
    canonical = f"{SITE_URL}/articles/{aid}.html"

    # Source names for meta row
    src_list = [n.strip() for n in source_names.split(",") if n.strip()]
    src_meta = ""
    if src_list:
        src_meta = (
            '<span class="article-meta-sep">·</span>'
            f'<span class="article-source-name">{_esc(" / ".join(src_list))}</span>'
        )

    read_time = _calc_read_time(summary)

    # Hero image
    if image_url:
        hero = (
            f'<img class="article-hero-img" src="{_esc(_proxy_img(image_url, 1200))}" alt="{_esc(raw_title)}"'
            f' fetchpriority="high"'
            f' onerror="this.outerHTML=\'<div class=article-hero-placeholder>THE WATCHER</div>\'">'
        )
    else:
        hero = '<div class="article-hero-placeholder">THE WATCHER</div>'

    body_html = _body_html(summary, article.get("_youtube_ids"))
    hashtag_html = f'<div class="article-hashtags">{_build_hashtag_links(hashtags, static_tags)}</div>' if hashtags else ""

    return f"""<!doctype html>
<!-- content_hash: {marker_hash} template_v:{TEMPLATE_VERSION} -->
<html lang="ja">
<head>
<script async src="https://www.googletagmanager.com/gtag/js?id={GA_ID}"></script>
<script>window.dataLayer=window.dataLayer||[];function gtag(){{dataLayer.push(arguments)}}gtag('js',new Date());gtag('config','{GA_ID}');</script>
<meta charset="UTF-8">
<script async src="https://pagead2.googlesyndication.com/pagead/js/adsbygoogle.js?client={ADSENSE_ID}" crossorigin="anonymous"></script>
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<link rel="icon" type="image/png" href="/assets/favicon.png">
<link rel="apple-touch-icon" href="/assets/favicon.png">
<title>{t}</title>
<meta name="description" content="{d}">
<link rel="canonical" href="{_esc(canonical)}">
<meta name="robots" content="{'noindex' if article.get('_noindex') else 'index'},follow">
<meta property="og:type" content="article">
<meta property="og:site_name" content="{_esc(SITE_NAME)}">
<meta property="og:title" content="{t}">
<meta property="og:description" content="{d}">
<meta property="og:image" content="{img}">
{_og_size_tags(img)}<meta property="og:url" content="{_esc(canonical)}">
<meta property="og:locale" content="ja_JP">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="{t}">
<meta name="twitter:description" content="{d}">
<meta name="twitter:image" content="{img}">
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=Noto+Serif+JP:wght@700;900&family=Noto+Sans+JP:wght@400;500&display=swap" rel="stylesheet">
<link rel="stylesheet" href="/assets/header.css">
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
html,body{{background:#fff!important;color:#111!important;font-family:'Noto Sans JP',sans-serif;font-size:15px;line-height:1.6;overflow-x:hidden}}
.breadcrumb{{background:#fff;border-bottom:1px solid #f0f0f0;padding:10px 24px;font-size:11px;color:#bbb;display:flex;align-items:center;gap:6px;flex-wrap:wrap}}
.breadcrumb a{{color:#0f1f38;text-decoration:none}}.breadcrumb a:hover{{text-decoration:underline}}
.breadcrumb-sep{{color:#ddd}}.breadcrumb-current{{color:#aaa;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:300px}}
.article-hero-img{{width:100%;max-height:360px;object-fit:contain;display:block;background:#0f1f38}}
@media(min-width:768px){{.article-hero-img{{max-height:520px}}}}
.article-hero-placeholder{{width:100%;height:260px;background:linear-gradient(135deg,#0f1f38 0%,#1c3060 100%);display:flex;align-items:center;justify-content:center;font-family:'Bebas Neue',sans-serif;font-size:48px;color:rgba(255,255,255,.08);letter-spacing:6px}}
.article-wrap{{padding:36px 24px 60px;max-width:700px;margin:0 auto}}
.article-meta-row{{display:flex;align-items:center;gap:10px;margin-bottom:14px;flex-wrap:wrap}}
.article-cat{{font-size:11px;letter-spacing:2px;text-transform:uppercase;color:#0f1f38;font-weight:700}}
.article-meta-sep{{color:#ddd}}.article-date{{font-size:11px;color:#999}}
.article-readtime{{font-size:11px;color:#bbb}}.article-source-name{{font-size:11px;color:#aaa}}
.article-title{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:26px;font-weight:900;line-height:1.7;color:#111;margin-bottom:20px}}
@media(min-width:768px){{.article-title{{font-size:34px}}}}
.article-divider{{height:2px;background:#0f1f38;margin-bottom:28px}}
.article-text{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:16px;font-weight:500;letter-spacing:.01em;line-height:1.85;color:#222;margin-bottom:32px}}.article-text p{{margin:0 0 1.4em}}.article-lead{{background:#f4f5f7;border-left:4px solid #c8102e;padding:14px 16px;margin:0 0 28px;font-size:15px;line-height:1.8}}.article-lead-label{{display:block;font-size:11px;letter-spacing:2px;color:#c8102e;font-weight:700;margin-bottom:6px}}.article-subhead{{font-size:19px;line-height:1.5;color:#111;margin:2em 0 .8em;padding-left:10px;border-left:4px solid #111}}.article-video{{position:relative;aspect-ratio:16/9;margin:0 0 32px;background:#000}}.article-video iframe{{position:absolute;inset:0;width:100%;height:100%;border:0}}.article-editorial{{border-top:2px solid #111;margin:-8px 0 32px;padding-top:16px}}.article-editorial-label{{display:block;font-size:11px;letter-spacing:2px;font-weight:700;margin-bottom:8px}}.article-editorial p{{font-size:15px;line-height:1.85;color:#444;margin:0 0 .8em}}
.article-hashtags{{font-size:13px;color:#3a6bc4;line-height:2;margin-bottom:28px}}
.article-hashtags a{{color:inherit;text-decoration:none}}.article-hashtags a:hover{{text-decoration:underline}}
.article-source-block{{border-top:1px solid #e0e0e0;padding-top:20px}}
.article-source-label{{font-family:'Bebas Neue',sans-serif;font-size:12px;letter-spacing:2px;color:#aaa;margin-bottom:8px}}
.article-via-links{{font-size:13px;display:flex;flex-wrap:wrap;gap:12px}}
.article-via-links a{{color:#0f1f38;text-decoration:none;font-weight:700;border-bottom:1px solid #0f1f38;padding-bottom:1px}}
.article-via-links a:hover{{color:#c8a830;border-color:#c8a830}}
.hub-backlink{{margin-top:24px;padding:16px 18px;background:#0f1f38}}
.hub-backlink a{{color:#fff;text-decoration:none;font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-weight:700}}
.hub-backlink a:hover{{text-decoration:underline}}
.share-row{{display:flex;gap:10px;margin-bottom:28px;flex-wrap:wrap}}
.share-btn{{display:inline-flex;align-items:center;gap:7px;padding:8px 18px;font-size:12px;font-family:'Bebas Neue',sans-serif;letter-spacing:2px;cursor:pointer;text-decoration:none;border:1px solid;transition:all .15s;line-height:1}}
.share-btn-x{{color:#111;border-color:#111}}.share-btn-x:hover{{background:#111;color:#fff}}
.share-btn-line{{color:#06c755;border-color:#06c755}}.share-btn-line:hover{{background:#06c755;color:#fff}}
.ad-slot{{background:#f9f9f9;border-top:1px solid #e0e0e0;border-bottom:1px solid #e0e0e0;padding:16px 24px;text-align:center}}
.ad-inner{{display:inline-flex;width:100%;max-width:728px;height:90px;background:#f0f0f0;align-items:center;justify-content:center;margin:0 auto}}
.ad-inner span{{font-size:11px;color:#bbb;letter-spacing:2px}}
.sec-label{{padding:26px 24px 18px;display:flex;align-items:center;gap:14px;border-bottom:1px solid #e0e0e0}}
.sec-label span{{font-family:'Bebas Neue',sans-serif;font-size:30px;letter-spacing:4px;color:#111;white-space:nowrap}}
.sec-label::after{{content:'';flex:1;height:3px;background:#111}}
.news-item{{background:#fff;padding:22px 24px;cursor:pointer;display:flex;gap:16px;align-items:flex-start;transition:background .15s;position:relative;text-decoration:none;color:inherit}}
.news-item::after{{content:'';position:absolute;bottom:0;left:10%;right:10%;height:1px;background:#e0e0e0}}
.news-item:hover{{background:#f9f9f7}}
.news-thumb-placeholder{{flex-shrink:0;width:90px;height:60px;background:linear-gradient(135deg,#0f1f38,#1c3060)}}
.news-content{{flex:1;min-width:0}}.news-cat{{font-size:11px;letter-spacing:2px;text-transform:uppercase;color:#0f1f38;font-weight:700;margin-bottom:3px}}
.news-title{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:14px;font-weight:700;line-height:1.5;color:#111;margin-bottom:5px}}
.news-meta{{font-size:10px;color:#999}}
@media(min-width:768px){{.related-grid{{display:grid;grid-template-columns:1fr 1fr}}}}
.article-nav{{display:flex;justify-content:space-between;gap:12px;border-top:1px solid #e0e0e0;padding-top:20px;margin-top:28px}}
.article-nav-link{{flex:1;min-width:0;text-decoration:none;color:#111;padding:14px 16px;transition:background .15s}}
.article-nav-link:hover{{background:#f9f9f7}}.article-nav-link.nav-next{{text-align:right}}
.article-nav-dir{{font-family:'Bebas Neue',sans-serif;font-size:11px;letter-spacing:2px;color:#c8a830;margin-bottom:6px}}
.article-nav-title{{font-family:-apple-system,BlinkMacSystemFont,'Hiragino Sans','Noto Sans JP',sans-serif;font-size:13px;line-height:1.5;color:#111;overflow:hidden;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical}}
.article-nav-spacer{{flex:1}}
.back-to-top{{position:fixed;bottom:28px;right:24px;width:44px;height:44px;background:#0f1f38;border:none;cursor:pointer;display:none;align-items:center;justify-content:center;z-index:50;opacity:0;transition:opacity .25s}}
.back-to-top.visible{{display:flex;opacity:1}}.back-to-top:hover{{opacity:.75}}
.page-wrap{{max-width:1200px;margin:0 auto}}
footer{{background:#0f1f38;border-top:2px solid #c8a830}}.footer-inner{{padding:0 24px;height:58px;display:flex;align-items:center;justify-content:flex-end}}
</style>
<script type="application/ld+json">{_build_json_ld(article)}</script>
<script type="application/ld+json">{_build_breadcrumb_ld(article)}</script>
<link rel="stylesheet" href="/assets/interaction.css">
<script src="/assets/interaction.js"></script>
</head>
<body style="background:#fff">
<div style="background:#fff;min-height:100vh">
<header>
<a class="logo-wrap" href="/"><div class="logo-en"><span>THE</span><img class="logo-mark" src="/assets/logo-mark.png" alt=""><span>WATCHER</span></div><div class="logo-ja">ザ・ウォッチャー</div></a>
</header>
<div class="page-wrap">
<div class="breadcrumb"><a href="/">ホーム</a><span class="breadcrumb-sep">›</span><a href="{_category_url(category)}">{_esc(category)}</a><span class="breadcrumb-sep">›</span><span class="breadcrumb-current">{_esc(raw_title)}</span></div>
{hero}
<div class="ad-slot"><div class="ad-inner"><span>ADVERTISEMENT</span></div></div>
<div class="article-wrap">
<div class="article-meta-row">
<span class="article-cat">{_esc(category)}</span>
<span class="article-meta-sep">·</span>
<span class="article-date">{_fmt_date_ja(published)}</span>
<span class="article-meta-sep">·</span>
<span class="article-readtime">読了 {read_time}分</span>
{src_meta}
</div>
<h1 class="article-title">{_esc(raw_title)}</h1>
{_build_share_buttons(raw_title, aid)}
<div class="article-divider"></div>
{body_html}
{article.get("_reader_note", "")}{hashtag_html}
{_build_source_block(source_urls, source_names)}
{hub_backlink}
{_build_article_nav(articles, idx)}
</div>
<div class="ad-slot"><div class="ad-inner"><span>ADVERTISEMENT</span></div></div>
<div style="margin-top:20px">{_build_related(article, articles, related=(related_map or {}).get(article.get("id", "")))}</div>
</div>
<footer><div class="footer-inner"><div style="display:flex;flex-direction:row;align-items:center;gap:24px">
<a href="/about.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">About Us</a>
<a href="/privacy.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">プライバシーポリシー</a>
<a href="/contact.html" style="font-size:10px;color:rgba(255,255,255,.4);letter-spacing:1px;text-decoration:none">お問い合わせ</a>
<div style="font-size:10px;color:rgba(255,255,255,.25);letter-spacing:1px">© 2026 THE WATCHER</div>
</div></div></footer>
<button class="back-to-top" id="backToTop" aria-label="ページトップへ" onclick="window.scrollTo({{top:0,behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth'}})">
<svg width="18" height="18" viewBox="0 0 24 24" fill="#fff"><path d="M12 4L4 12h5v8h6v-8h5L12 4z"/></svg>
</button>
<script>window.addEventListener('scroll',function(){{var b=document.getElementById('backToTop');if(window.scrollY>200)b.classList.add('visible');else b.classList.remove('visible')}},{{passive:true}})</script>
</div>
</body>
</html>"""


# ── Build logic ──────────────────────────────────────────────────────────

def _read_existing_marker(path: Path) -> tuple[str | None, int | None]:
    try:
        with path.open("r", encoding="utf-8") as f:
            head = "".join(next(f, "") for _ in range(5))
        m = HASH_MARKER_RE.search(head)
        if m:
            return m.group(1), int(m.group(2)) if m.group(2) else None
        return None, None
    except FileNotFoundError:
        return None, None
    except Exception as e:
        logger.warning(f"marker read failed {path.name}: {e}")
        return None, None

def _update_index_static_links(articles: list[dict], max_items: int = 20) -> None:
    """トップページに最新記事の静的リンクを埋め込む（クローラー用内部リンク）。

    index.html 内の <!-- STATIC_LATEST_START --> 〜 <!-- STATIC_LATEST_END -->
    区間を置換する。マーカーが無ければ </body> 直前に挿入する。
    見た目は変えない（visually-hidden）。
    """
    index_path = ROOT / "index.html"
    if not index_path.exists():
        return
    items = []
    for a in articles[:max_items]:
        aid = a.get("id")
        if not aid:
            continue
        items.append(
            f'<li><a href="/articles/{aid}.html">{_esc(a.get("title", ""))}</a></li>'
        )
    block = (
        "<!-- STATIC_LATEST_START -->\n"
        '<details style="margin:0 auto;max-width:70rem;padding:20px 24px 28px;font-size:14px;line-height:1.9">'
        '<summary style="cursor:pointer;font-weight:700;color:#0f1f38">特集・カテゴリ・最新記事</summary>'
        '<div aria-label="記事案内"><h2>編集部の特集</h2><a href="/topics/jay-z/">JAY-Z 入門</a><ul>'
        + ''.join(f'<li><a href="/articles/{aid}.html">{_esc(reason)}</a></li>' for aid, reason in TOPIC_HUBS[0]["articles"][:3])
        + '</ul><h2>カテゴリ</h2><ul>'
        + ''.join(f'<li><a href="/category/{slug}.html">{label}</a></li>' for label, slug in CATEGORY_SLUGS.items())
        + f"</ul><h2>最新記事</h2><ul>{''.join(items)}</ul></div></details>\n"
        "<!-- STATIC_LATEST_END -->"
    )
    html_text = index_path.read_text(encoding="utf-8")
    if "<!-- STATIC_LATEST_START -->" in html_text:
        html_text = re.sub(
            r"<!-- STATIC_LATEST_START -->.*?<!-- STATIC_LATEST_END -->",
            lambda m: block, html_text, flags=re.S)
    else:
        html_text = html_text.replace("</body>", block + "\n</body>", 1)
    index_path.write_text(html_text, encoding="utf-8")
    logger.info(f"index.html static latest links updated: {len(items)}")


def build() -> dict:
    if not ARTICLES_JSON.exists():
        logger.error(f"articles.json not found: {ARTICLES_JSON}")
        sys.exit(1)

    data = json.loads(ARTICLES_JSON.read_text(encoding="utf-8"))
    articles = data.get("articles", [])
    if not articles:
        logger.warning("articles.json is empty")
        return {"generated": 0, "skipped": 0, "deleted": 0}

    OUTPUT_DIR.mkdir(exist_ok=True)

    # 要点・小見出しの後追いデータ（data/readable.json）を本文へ合成
    readable_path = ROOT / "data" / "readable.json"
    if readable_path.exists():
        try:
            readable = json.loads(readable_path.read_text(encoding="utf-8"))
        except Exception:
            readable = {}
        for article in articles:
            entry = readable.get(article.get("id"))
            if not entry:
                continue
            summary = article.get("summary", "")
            if "【要点】" in summary:
                continue
            main, sep, ed = summary.partition("【編集部の視点】")
            paras = [x for x in main.split("\n")]
            # subheads: {"after": paragraph_index_1based, "text": "..."}
            inserts = {}
            for sh in entry.get("subheads", []):
                inserts.setdefault(int(sh["after"]), []).append("## " + sh["text"])
            nonempty = 0
            out_lines = []
            for line in paras:
                out_lines.append(line)
                if line.strip():
                    nonempty += 1
                    for head in inserts.get(nonempty, []):
                        out_lines.append(head)
            new_main = "\n".join(out_lines)
            lead = entry.get("lead") or []
            if lead:
                new_main = "【要点】\n" + "\n".join(lead[:3]) + "\n\n" + new_main.lstrip("\n")
            article["summary"] = new_main + (sep + ed if sep else "")
            import hashlib as _h; article["content_hash"] = (article.get("content_hash") or "") + "-readable-" + _h.md5(json.dumps(entry,ensure_ascii=False,sort_keys=True).encode()).hexdigest()[:10]
    embeds_path = ROOT / "data" / "embeds.json"
    if embeds_path.exists():
        try:
            embeds_map = json.loads(embeds_path.read_text(encoding="utf-8")).get("embeds", {})
        except Exception:
            embeds_map = {}
        for article in articles:
            vids = embeds_map.get(article.get("id"))
            if vids:
                article["_youtube_ids"] = vids
                article["content_hash"] = (article.get("content_hash") or "") + "-yt"
    excluded = excluded_archive(articles)
    for article in articles:
        article["_noindex"] = article["id"] in excluded
    static_tags = {k for k, v in collect_tags(articles).items() if len(v["articles"]) >= MIN_TAG_ARTICLES}
    for article in articles:
        article["_reader_note"] = reader_note(article, articles)
    related_map = _related_map(articles)
    _update_index_static_links(articles)
    _build_topic_hubs(articles)
    valid_ids: set[str] = set()
    generated = 0
    skipped = 0

    for idx, article in enumerate(articles):
        aid = article.get("id")
        if not aid:
            continue
        valid_ids.add(aid)

        current_hash = article.get("content_hash", "")
        if current_hash:
            links = _build_hashtag_links(article.get("hashtags", ""), static_tags)
            current_hash = hashlib.sha256((current_hash + links + article.get("_reader_note", "") + ("noindex" if article.get("_noindex") else "")).encode()).hexdigest()
        if aid in HUB_ARTICLE_IDS and current_hash:
            current_hash += "-hub"
        out_path = OUTPUT_DIR / f"{aid}.html"
        existing_hash, existing_tv = _read_existing_marker(out_path)

        if (
            existing_hash
            and current_hash
            and existing_hash == current_hash
            and existing_tv == TEMPLATE_VERSION
        ):
            skipped += 1
            continue

        out_path.write_text(
            _render_article_page(article, articles, idx, related_map, static_tags), encoding="utf-8"
        )
        generated += 1

    deleted = 0
    for path in OUTPUT_DIR.glob("*.html"):
        if path.stem not in valid_ids:
            path.unlink()
            deleted += 1
            logger.info(f"  removed stale: {path.name}")


    # 重複削除記事の転送ページ（残す記事へ）
    _rp = ROOT / "data" / "redirects.json"
    if _rp.exists():
        import json as _json
        for _old, _new in _json.loads(_rp.read_text(encoding="utf-8")).items():
            if _old in valid_ids:
                continue
            _url = f"https://thewatcherjp.com/articles/{_new}.html"
            (OUTPUT_DIR / f"{_old}.html").write_text(
                "<!DOCTYPE html><html lang=\"ja\"><head><meta charset=\"utf-8\">"
                f"<link rel=\"canonical\" href=\"{_url}\">"
                f"<meta http-equiv=\"refresh\" content=\"0;url={_url}\">"
                f"<script>location.replace('{_url}')</script>"
                "<title>THE WATCHER</title></head><body>"
                f"<a href=\"{_url}\">記事はこちら</a></body></html>",
                encoding="utf-8")

    logger.info(
        f"Static article pages: generated={generated}, skipped={skipped}, "
        f"deleted={deleted} (total={len(valid_ids)}, template_v={TEMPLATE_VERSION})"
    )
    return {"generated": generated, "skipped": skipped, "deleted": deleted}


if __name__ == "__main__":
    build()
