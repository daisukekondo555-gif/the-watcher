"""December editorial review of the Apr–Jun 2026 archive (never delete pages)."""
import json
import re
from pathlib import Path

PROTECTED = set(json.loads((Path(__file__).resolve().parents[1] / 'config/index-protected-20261220.json').read_text(encoding='utf-8'))['protected'])
DURABLE = re.compile(r'周年|殿堂|追悼|死去|遺産|名盤|制作秘話|回顧|軌跡|解説|ガイド|原盤|著作権|判決|受賞|デビューアルバム|歴代|史上初')


def archive_decisions(articles, hub_ids=()):
    protected = PROTECTED.union(hub_ids)
    seen = set()
    excluded = {}
    for a in sorted(articles, key=lambda a: (a['id'] not in protected, -len(a.get('summary') or ''), a['id'])):
        if a.get('published_at', '')[:7] not in {'2026-04', '2026-05', '2026-06'}:
            continue
        title = a['title']; size = len((a.get('summary') or '').strip()); cat = a.get('category')
        key = re.sub(r'\W+', '', title.casefold())
        reason = None
        if a['id'] not in protected:
            if key and key in seen: reason = 'duplicate-title'
            elif size < 300: reason = 'short'
            elif DURABLE.search(title) or cat in {'インタビュー', 'ビジネス'}: pass
            elif size >= 1000 and cat == 'リリース': pass
            else: reason = 'archived-event-coverage'
        if reason: excluded[a['id']] = reason
        elif key: seen.add(key)
    return excluded
