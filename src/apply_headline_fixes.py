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
if __name__ == '__main__':
    main()
