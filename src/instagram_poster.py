"""Instagram nightly digest carousel for @thewatcherjp.

One post per night: cover slide + up to 9 news slides (image with the
headline burned in, 1080x1350 JPEG). Caption lists each headline with a
short summary and ends with a pointer to the bio link.

Two modes (the slide images must be public before the Graph API can
fetch them, and the workflow commits/pushes between the two):
  IG_MODE=generate  build slides under assets/sns/<JST date>/ + manifest
  IG_MODE=post      wait for the slide URLs to go live, publish carousel

Secrets:
  INSTAGRAM_ACCESS_TOKEN        long-lived Page token (instagram_content_publish)
  INSTAGRAM_BUSINESS_ACCOUNT_ID numeric IG business account id
Env:
  IG_FORCE=1    ignore the night-only / once-per-day guards (test post)
  SNS_DRY_RUN=1 generate slides + print caption, publish nothing
"""
import io
import json
import logging
import os
import sys
import textwrap
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests
from PIL import Image, ImageDraw, ImageFont

sys.path.insert(0, str(Path(__file__).parent))
from sns_state import load_state, save_state

logger = logging.getLogger(__name__)
GRAPH = "https://graph.facebook.com/v21.0"
SITE = "https://thewatcherjp.com"
JST = timezone(timedelta(hours=9))
MAX_NEWS = 9
CAPTION_MAX = 2200
W, H = 1080, 1350
NAVY = (10, 18, 38)
GOLD = (201, 162, 39)
WHITE = (245, 245, 245)
FONT_CANDIDATES = [
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
    "/usr/share/fonts/opentype/noto/NotoSerifCJK-Bold.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Bold.ttc",
]


def font(size: int) -> ImageFont.FreeTypeFont:
    for p in FONT_CANDIDATES:
        if Path(p).exists():
            return ImageFont.truetype(p, size)
    return ImageFont.load_default(size)


def today_jst() -> str:
    return datetime.now(JST).strftime("%Y-%m-%d")


def select_articles() -> list[dict]:
    data = json.loads(Path("data/articles.json").read_text(encoding="utf-8"))
    arts = data.get("articles", []) if isinstance(data, dict) else data
    cutoff = datetime.now(timezone.utc) - timedelta(hours=30)
    fresh = []
    for a in arts:
        if not a.get("image_url"):
            continue
        v = a.get("imported_at") or a.get("published_at") or ""
        try:
            dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        if dt >= cutoff:
            fresh.append((dt, a))
    fresh.sort(key=lambda x: x[0], reverse=True)
    return [a for _, a in fresh[:MAX_NEWS]]


def fetch_image(url: str) -> Image.Image | None:
    try:
        r = requests.get(url, timeout=20,
                         headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        return Image.open(io.BytesIO(r.content)).convert("RGB")
    except Exception as exc:
        logger.warning(f"image fetch failed {url[:80]}: {exc}")
        return None


def cover_crop(img: Image.Image, w: int, h: int) -> Image.Image:
    scale = max(w / img.width, h / img.height)
    img = img.resize((int(img.width * scale), int(img.height * scale)))
    x = (img.width - w) // 2
    y = (img.height - h) // 2
    return img.crop((x, y, x + w, y + h))


def wrap(draw, text, fnt, max_w):
    lines, cur = [], ""
    for ch in text:
        if draw.textlength(cur + ch, font=fnt) > max_w and cur:
            lines.append(cur)
            cur = ch
        else:
            cur += ch
    if cur:
        lines.append(cur)
    return lines


def make_cover(date_str: str, count: int) -> Image.Image:
    img = Image.new("RGB", (W, H), NAVY)
    d = ImageDraw.Draw(img)
    d.rectangle([0, H - 18, W, H], fill=GOLD)
    logo = Path("assets/logo-mark.png")
    y = 300
    if logo.exists():
        lg = Image.open(logo).convert("RGBA")
        lg.thumbnail((520, 360))
        img.paste(lg, ((W - lg.width) // 2, y), lg)
        y += lg.height + 60
    for text, size, color in [
            ("今日の主なニュース", 84, WHITE),
            (f"{date_str}  全{count}本", 52, GOLD),
            ("THE WATCHER", 44, WHITE)]:
        f = font(size)
        tw = d.textlength(text, font=f)
        d.text(((W - tw) / 2, y), text, font=f, fill=color)
        y += size + 36
    return img


def make_slide(a: dict, idx: int, total: int) -> Image.Image:
    img = Image.new("RGB", (W, H), NAVY)
    photo = fetch_image(a["image_url"])
    if photo:
        img.paste(cover_crop(photo, W, 800), (0, 0))
    d = ImageDraw.Draw(img)
    d.rectangle([0, 800, W, 812], fill=GOLD)
    f_num, f_title, f_foot = font(44), font(58), font(36)
    d.text((48, 844), f"{idx} / {total}", font=f_num, fill=GOLD)
    y = 916
    for line in wrap(d, a.get("title", ""), f_title, W - 96)[:5]:
        d.text((48, y), line, font=f_title, fill=WHITE)
        y += 76
    d.text((48, H - 64), "THE WATCHER  thewatcherjp.com",
           font=f_foot, fill=(170, 180, 200))
    return img


def build_caption(articles: list[dict], date_str: str) -> str:
    lines = [f"🎤 今日のヒップホップニュース（{date_str}）", ""]
    for i, a in enumerate(articles, 1):
        summary = (a.get("summary", "") or "").replace("\n", " ").strip()
        if len(summary) > 110:
            summary = summary[:109].rstrip() + "…"
        lines.append(f"{i}. {a.get('title', '')}")
        if summary:
            lines.append(summary)
        lines.append("")
    lines += ["全文はプロフィールのリンクから THE WATCHER へ",
              "", "#HipHop #ヒップホップ #TheWatcher #Rap #HipHopNews"]
    caption = "\n".join(lines)
    return caption[:CAPTION_MAX]


def manifest_path(date_str: str) -> Path:
    return Path(f"assets/sns/{date_str}/manifest.json")


def generate() -> None:
    date_str = today_jst()
    state = load_state()
    force = os.environ.get("IG_FORCE") == "1"
    if not force:
        if datetime.now(JST).hour < 20:
            logger.info("Before 20:00 JST — IG digest is night-only, skip")
            return
        if date_str in state.get("ig_posted_dates", []):
            logger.info(f"IG digest already posted for {date_str}, skip")
            return
    articles = select_articles()
    if len(articles) < 2:
        logger.info(f"Only {len(articles)} fresh article(s) — skip IG digest")
        return
    out = Path(f"assets/sns/{date_str}")
    out.mkdir(parents=True, exist_ok=True)
    slides = [make_cover(date_str, len(articles))]
    slides += [make_slide(a, i, len(articles))
               for i, a in enumerate(articles, 1)]
    names = []
    for i, s in enumerate(slides):
        name = f"slide-{i:02d}.jpg"
        s.save(out / name, "JPEG", quality=88)
        names.append(name)
    manifest = {"date": date_str, "slides": names,
                "caption": build_caption(articles, date_str),
                "article_ids": [a["id"] for a in articles]}
    manifest_path(date_str).write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    logger.info(f"IG slides generated: {len(names)} -> {out}")
    if os.environ.get("SNS_DRY_RUN") == "1":
        print(manifest["caption"])


def _graph(method, path, token, **kw):
    params = kw.pop("params", {})
    params["access_token"] = token
    r = getattr(requests, method)(f"{GRAPH}/{path}", params=params,
                                  timeout=30, **kw)
    data = r.json()
    if not r.ok or data.get("error"):
        raise RuntimeError(f"Graph API {r.status_code}: "
                           f"{data.get('error', {}).get('message', r.text[:200])}")
    return data


def _wait_container(cid, token):
    for _ in range(20):
        status = _graph("get", cid, token,
                        params={"fields": "status_code"}).get("status_code")
        if status == "FINISHED":
            return
        if status == "ERROR":
            raise RuntimeError(f"container {cid} ERROR")
        time.sleep(4)
    raise TimeoutError(f"container {cid} not finished")


def post() -> None:
    if os.environ.get("SNS_DRY_RUN") == "1":
        logger.info("dry run — not posting to Instagram")
        return
    token = os.environ.get("INSTAGRAM_ACCESS_TOKEN", "")
    ig_id = os.environ.get("INSTAGRAM_BUSINESS_ACCOUNT_ID", "")
    if not token or not ig_id:
        logger.info("INSTAGRAM secrets not set — skipping IG post")
        return
    date_str = today_jst()
    state = load_state()
    if date_str in state.get("ig_posted_dates", []) \
            and os.environ.get("IG_FORCE") != "1":
        logger.info(f"IG digest already posted for {date_str}, skip")
        return
    mp = manifest_path(date_str)
    if not mp.exists():
        logger.info("No IG manifest for today — nothing to post")
        return
    manifest = json.loads(mp.read_text(encoding="utf-8"))
    urls = [f"{SITE}/assets/sns/{date_str}/{n}" for n in manifest["slides"]]
    # wait for GitHub Pages to serve the slides
    for url in urls:
        for attempt in range(18):
            try:
                if requests.head(url, timeout=10).status_code == 200:
                    break
            except requests.RequestException:
                pass
            time.sleep(10)
        else:
            raise RuntimeError(f"slide not live after wait: {url}")
    child_ids = []
    for url in urls:
        cid = _graph("post", f"{ig_id}/media", token,
                     data={"image_url": url,
                           "is_carousel_item": "true"})["id"]
        _wait_container(cid, token)
        child_ids.append(cid)
    carousel_id = _graph("post", f"{ig_id}/media", token,
                         data={"media_type": "CAROUSEL",
                               "children": ",".join(child_ids),
                               "caption": manifest["caption"]})["id"]
    _wait_container(carousel_id, token)
    post_id = _graph("post", f"{ig_id}/media_publish", token,
                     data={"creation_id": carousel_id})["id"]
    state.setdefault("ig_posted_dates", []).append(date_str)
    save_state(state)
    logger.info(f"IG carousel published ✓ post_id={post_id}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout)])
    mode = os.environ.get("IG_MODE", "generate")
    try:
        generate() if mode == "generate" else post()
    except Exception as exc:
        logger.error(f"Instagram {mode} failed: {exc}")
        sys.exit(1)
