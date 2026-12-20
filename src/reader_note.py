"""Reader notes separate from translations. No model calls or inferred local releases."""
from datetime import datetime, timedelta, timezone
from html import escape
import re

JST = timezone(timedelta(hours=9))
NOTES = [
    (r'Billboard Hot 100|米Hot 100|米Hot100', '米Billboard Hot 100は米国の楽曲チャートです。日本のJapan Hot 100とは別のランキングです。'),
    (r'Billboard 200|ビルボード200', 'Billboard 200は米国のアルバムチャートです。楽曲単位のHot 100や日本国内の順位とは区別して読んでください。'),
    (r'グラミー賞', 'グラミー賞ではノミネートと受賞は別です。この記事では原報で確認された段階を紹介します。'),
]


def reader_note(a, archive):
    if (a.get('imported_at') or '')[:10] < '2026-12-20':
        return ''
    try:
        dt = datetime.fromisoformat(a['published_at'].replace('Z', '+00:00')).astimezone(JST)
    except (KeyError, ValueError, AttributeError):
        return ''
    note = next((v for k, v in NOTES if re.search(k, a['title'] + a.get('summary', ''), re.I)), '')
    if not note:
        note = f'原報の掲載日時は日本時間で{dt.month}月{dt.day}日{dt.hour}時{dt.minute:02d}分です。記事中の出来事が起きた時刻とは異なります。'
    def tags(row):
        return set((row.get('hashtags') or '').lower().split()) - {'#hiphopnews', '#hiphop', '#rap', '#music', '#news'}
    relevant = tags(a); candidates = []
    for b in archive:
        if b['id'] == a['id'] or b.get('_noindex') or not ('' < (b.get('published_at') or '') < a['published_at']): continue
        overlap = len(relevant & tags(b)); same = b.get('category') == a.get('category')
        if overlap or same: candidates.append((overlap, same, b['published_at'], b['id'], b['title']))
    link = ''
    if candidates:
        overlap, _, _, aid, title = max(candidates)
        label = '同じ話題の過去記事' if overlap else '同じカテゴリの過去記事'
        link = f'<p>{label}：<a href="/articles/{escape(aid)}.html">{escape(title)}</a></p>'
    return f'<aside aria-label="日本の読者向け補足"><h2>日本の読者向け補足</h2><p>{escape(note)}</p>{link}</aside>'
