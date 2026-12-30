"""見出し・名前修正を自動更新のたびに再適用する（Notion上書き対策）。
data/headline_fixes.json の修正を articles.json / readable.json に
記事単位で適用する。プログラムファイルには触れない。"""
import json, os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKIP = {'& ', '兄', '再結成'}
def clean(s, f):
    if not isinstance(s, str): return s
    for a, b in f.get('name_replacements', []):
        if a in SKIP or len(a) < 2: continue
        s = s.replace(a, b)
    return s

def paragraphize(text):
    """段落分けのない長い本文に、文の区切りで段落を入れる。"""
    import re
    if not isinstance(text, str) or len(text) < 400:
        return text
    if '\n\n' in text or '## ' in text:
        return text
    # 編集部ブロックは分離して保持
    marker = '【編集部の視点】'
    tail = ''
    if marker in text:
        text, tail = text.split(marker, 1)
        tail = marker + tail
    sentences = re.split(r'(?<=。)', text.strip())
    sentences = [x for x in sentences if x.strip()]
    if len(sentences) < 4:
        return text + tail
    paras, cur = [], ''
    for sent in sentences:
        cur += sent
        if len(cur) >= 180:
            paras.append(cur.strip()); cur = ''
    if cur.strip():
        if paras and len(cur.strip()) < 60:
            paras[-1] += cur.strip()
        else:
            paras.append(cur.strip())
    out = '\n\n'.join(paras)
    if tail:
        out += '\n\n' + tail.strip()
    return out

def main():
    fixes = json.load(open(os.path.join(ROOT,'data','headline_fixes.json'), encoding='utf-8'))
    by = {f['id']: f for f in fixes}
    p = os.path.join(ROOT,'data','articles.json')
    d = json.load(open(p, encoding='utf-8'))
    arts = d if isinstance(d, list) else d['articles']
    n = 0
    for a in arts:
        f = by.get(a['id'])
        if not f: continue
        if a['title'] == f['old_title']:
            a['title'] = f['new_title']; n += 1
        else:
            a['title'] = clean(a['title'], f)
        if 'summary' in a: a['summary'] = clean(a['summary'], f)
        if not (a.get('content_hash') or '').endswith('-fix1231'):
            a['content_hash'] = (a.get('content_hash') or '') + '-fix1231'
    for a in arts:
        if 'summary' in a:
            _new = paragraphize(a['summary'])
            if _new != a['summary']:
                a['summary'] = _new
                if not (a.get('content_hash') or '').endswith('-para1231'):
                    a['content_hash'] = (a.get('content_hash') or '') + '-para1231' 
    json.dump(d, open(p,'w',encoding='utf-8'), ensure_ascii=False, indent=1)
    rp = os.path.join(ROOT,'data','readable.json')
    r = json.load(open(rp, encoding='utf-8'))
    def walk(o, f):
        if isinstance(o, str): return clean(o, f)
        if isinstance(o, list): return [walk(x, f) for x in o]
        if isinstance(o, dict): return {k: walk(v, f) for k, v in o.items()}
        return o
    if isinstance(r, dict):
        for aid in list(r.keys()):
            if aid in by: r[aid] = walk(r[aid], by[aid])
    json.dump(r, open(rp,'w',encoding='utf-8'), ensure_ascii=False, indent=1)
    print(f'headline fixes applied: titles={n}')
    # 本文書き直し（短い記事の再執筆）も再適用する
    import os as _os
    bp = _os.path.join(ROOT,'data','body_rewrites.json')
    if _os.path.exists(bp):
        rewrites = {r['id']: r['new_summary'] for r in json.load(open(bp, encoding='utf-8'))}
        d2 = json.load(open(p, encoding='utf-8'))
        arts2 = d2 if isinstance(d2, list) else d2['articles']
        m = 0
        for a in arts2:
            if a['id'] in rewrites and a.get('summary') != paragraphize(rewrites[a['id']]):
                a['summary'] = paragraphize(rewrites[a['id']]); m += 1
                if not (a.get('content_hash') or '').endswith('-rw1231'):
                    a['content_hash'] = (a.get('content_hash') or '') + '-rw1231'
        json.dump(d2, open(p,'w',encoding='utf-8'), ensure_ascii=False, indent=1)
        print(f'body rewrites applied: {m}')

if __name__ == '__main__':
    main()
