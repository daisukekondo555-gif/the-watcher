"""元記事ページからYouTube埋め込みIDを拾い data/embeds.json に保存する。

articles.json の新しい順に未チェック記事を最大 N 件調べる。
チェック済みIDは再取得しない（元記事が後から変わることは稀なため）。
"""
import json, re, sys
from pathlib import Path
import requests

ROOT = Path(__file__).resolve().parent.parent
ARTICLES = ROOT / "data" / "articles.json"
EMBEDS = ROOT / "data" / "embeds.json"
MAX_CHECK = int(sys.argv[1]) if len(sys.argv) > 1 else 60
YT_RE = re.compile(r'youtube(?:-nocookie)?\.com/embed/([A-Za-z0-9_-]{6,20})')
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; THEWATCHER/1.0)"}

def main():
    data = json.loads(ARTICLES.read_text(encoding="utf-8"))
    articles = data.get("articles", [])
    store = {"checked": [], "embeds": {}}
    if EMBEDS.exists():
        try:
            store = json.loads(EMBEDS.read_text(encoding="utf-8"))
        except Exception:
            pass
    checked = set(store.get("checked", []))
    embeds = store.get("embeds", {})
    done = 0
    for a in articles:
        if done >= MAX_CHECK:
            break
        aid = a.get("id")
        if not aid or aid in checked:
            continue
        urls = [u.strip() for u in (a.get("source_urls") or "").split(",") if u.strip()]
        ids = []
        for url in urls[:2]:
            try:
                r = requests.get(url, headers=HEADERS, timeout=15)
                if r.ok:
                    for vid in YT_RE.findall(r.text):
                        if vid not in ids:
                            ids.append(vid)
            except Exception as e:
                print(f"fetch failed {url}: {e}")
        checked.add(aid)
        done += 1
        if ids:
            embeds[aid] = ids[:3]
            print(aid, ids[:3])
    store = {"checked": sorted(checked), "embeds": embeds}
    EMBEDS.write_text(json.dumps(store, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"checked +{done}, total checked {len(checked)}, with embeds {len(embeds)}")

if __name__ == "__main__":
    main()
