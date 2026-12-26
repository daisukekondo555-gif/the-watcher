"""翻訳時と Notion 再取り込み時に同じ人名チェックを行う。"""
import logging
import re

# 誤変換されたカナ部分、取り残された英字、正表記。
REPAIRS = (
    ('ケ', 'ffe D', 'ケフィー・D（Keffe D）'),
    ('ラット', 'to', 'ラットー'),
    ('ティ', 'gger', 'ティガー'),
    ('ロドリ', 'go', 'ロドリゴ'),
    ('タニー・ヒンチ', 'cliffe', 'トニー・ヒンチクリフ'),
    ('ヒンチ', 'cliffe', 'ヒンチクリフ'),
    ('アル', 'abama Barker', 'アラバマ・バーカー'),
    ('オズ', 'una', 'オズナ'),
    ('ヴェンタ', 'ura', 'ヴェントゥーラ'),
    ('マー', 'rr', 'マー'),
    ('ジャ', 'zmine Sullivan', 'ジャズミン・サリヴァン'),
    ('マー', 'vin Gaye', 'マーヴィン・ゲイ'),
    ('アーチボ', 'ald', 'アーチボルド'),
    ('バー', 'ack', 'バラク'),
    ('サ', 'isi大統領', 'シーシー大統領'),
    ('NYFlavaaa（ク', 'oi）', 'NYFlavaaa'),
    ('ドラ', 'ake', 'ドレイク'),
    ('タ', 'sha K', 'ターシャ・K'),
    ('ラム', 'bert', 'ランバート'),
    ('ジェフ・ホリット', 'ji', 'ジェフ・ホーウィッツ'),
    ('アル', 'onzo', 'アロンゾ'),
    ('ドリズ', 'zy', 'ドリジー'),
)
_NAMES = {kana + tail: name for kana, tail, name in REPAIRS}
_KNOWN = re.compile('(?:' + '|'.join(map(re.escape, _NAMES)) + r')(?![A-Za-z])')
_MIXED = re.compile(r'[ァ-ヺー]+[a-z]+')


def check_names(text: str, context: str) -> str:
    if not text:
        return text
    text = _KNOWN.sub(lambda m: _NAMES[m.group()], text)
    # 作品名なども該当するので、未知の候補は推測で書き換えない。
    for token in sorted(set(_MIXED.findall(text))):
        logging.getLogger(__name__).warning('混在表記の要確認: %s (%s)', token, context)
    return text
