"""Reader notes separate from translations. No model calls or inferred local releases."""
from datetime import datetime, timedelta, timezone
from html import escape
import re
import unicodedata

JST = timezone(timedelta(hours=9))
NOTES = [
    (r'Billboard Hot 100|米Hot 100|米Hot100', '米Billboard Hot 100は米国の楽曲チャートです。日本のJapan Hot 100とは別のランキングです。'),
    (r'Billboard 200|ビルボード200', 'Billboard 200は米国のアルバムチャートです。楽曲単位のHot 100や日本国内の順位とは区別して読んでください。'),
    (r'グラミー賞', 'グラミー賞ではノミネートと受賞は別です。この記事では原報で確認された段階を紹介します。'),
]


_GENERIC = set('''hiphop rap music news hiphopmusic rapmusic newmusic newrelease album
    single release musicvideo mv rnb trap chart billboard billboard200 billboardhot100
    hot100 sneakers sneaker fashion streetwear entertainment culture artist rapper
    producer live tour festival sports nba nfl ヒップホップ 音楽 新曲 アルバム
    ミュージックビデオ リリース パフォーマンス インタビュー'''.split())


def _key(text):
    key = re.sub(r'[\W_]+', '', unicodedata.normalize('NFKC', text).casefold())
    return key.replace('ジェイz', 'jayz')


def _terms(title):
    return set(re.findall(r'[ァ-ヴー]{5,}', title)) - _GENERIC


def _tags(row):
    keys = {_key(t) for t in (row.get('hashtags') or '').split() if t.startswith('#')}
    return {t for t in keys - _GENERIC if len(t) >= 3 and not t.endswith('news') and not t.isdigit()}


def reader_note(a, archive):
    if (a.get('imported_at') or '')[:10] < '2026-12-20':
        return ''
    try:
        dt = datetime.fromisoformat(a['published_at'].replace('Z', '+00:00')).astimezone(JST)
    except (KeyError, ValueError, AttributeError):
        return ''
    note = next((v for k, v in NOTES if re.search(k, a['title'] + a.get('summary', ''), re.I)), '')
    published = f'原報掲載：{dt.month}月{dt.day}日{dt.hour}:{dt.minute:02d}（日本時間）'
    date_row = f'<p>{published}</p>'
    if note:
        date_row = (f'<details><summary style="cursor:pointer">{published}</summary>'
                    f'{escape(note)}</details>')

    relevant = _tags(a)
    headline = _key(a['title'])
    candidates = []
    for b in archive:
        if b['id'] == a['id'] or b.get('_noindex') or not ('' < (b.get('published_at') or '') < a['published_at']): continue
        shared = relevant & _tags(b)
        if len(shared) < 2:
            continue
        other = _key(b['title'])
        anchors = {t for t in shared if t in headline and t in other}
        if not anchors:
            continue
        # Require a second independent headline cue, not just the same artist.
        cues = anchors | (_terms(a['title']) & _terms(b['title']))
        if any(x not in y and y not in x for x in cues for y in cues):
            candidates.append((len(shared), b.get('category') == a.get('category'),
                               b['published_at'], b['id'], b['title']))
    link = ''
    if candidates:
        _, _, _, aid, title = max(candidates)
        label = '同じ話題の過去記事'
        link = (f'<p style="margin-top:3px">{label}：'
                f'<a href="/articles/{escape(aid)}.html" title="{escape(title)}" '
                'style="color:inherit;overflow-wrap:anywhere;'
                f'text-decoration:underline;text-underline-offset:2px">{escape(title)}</a></p>')
    return ('<aside class="reader-note" aria-label="原報と関連記事" '
            'style="border-top:1px solid #ddd;padding-top:12px;margin-bottom:24px;'
            f'font-size:13px;line-height:1.75;color:#686868">{date_row}{link}</aside>')
