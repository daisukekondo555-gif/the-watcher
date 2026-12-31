"""翻訳時と Notion 再取り込み時に人名・地名・ブランド・作品名などの混在表記チェックを行う。"""
import logging
import re

# 誤変換されたカナ部分、取り残された英字、正表記。
REPAIRS = (
    ('クルー', 'プ', 'コラプト'),  # Kurupt
    ('カーラ', 'プト', 'コラプト'),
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
    # 固有名詞と一般語。曖昧な断片は前後の語を含めて限定する。
    ('ニ', 'ike', 'Nike'),
    ('タ', 'ampa', 'タンパ'),
    ('スパ', 'urs', 'スパーズ'),
    ('ティ', 'imberwolves', 'ティンバーウルブズ'),
    ('コ', 'mpton', 'コンプトン'),
    ('ハイ', 'undai', 'ヒョンデ'),
    ('ヒ', 'arris County Jail', 'ハリス郡拘置所'),
    ('アトム・イ', 'ats', 'アトム・イーツ'),
    ('ビッグボーイズ・ネ', 'ighborhood', 'ビッグボーイズ・ネイバーフッド'),
    ('ジ', 'ine', 'ジン'),
    ('プランティング・トマト', 'oes', 'Planting Tomatoes'),
    ('ロック', 'in・アラウント・ザ・クリスマス・ツリー', 'ロッキン・アラウンド・ザ・クリスマス・ツリー'),
    ('ジ', 'ingle Bell Rock', 'Jingle Bell Rock'),
    ('アルバム', 'you seem pretty sad for a girl so in love', 'アルバム『you seem pretty sad for a girl so in love』'),
    ('グラミーノ', 'ominations', 'グラミー賞ノミネート'),
    ('プロ', 'gressive', 'プログレッシブ'),
    ('ミクスチ', 'ape', 'ミックステープ'),
    ('バ', 'angers', 'バンガー'),
    ('ホラーム', 'ovie', 'ホラー映画'),
    ('スピ', 'oken word', 'スポークンワード'),
    ('アート', 'installation', 'アート作品'),
    ('グランドジャ', 'ury', '大陪審'),
    ('ワイヤーフ', 'raud', '通信詐欺'),
    ('セ', 'aling', '非公開申請'),
    ('プリズン', 'aband', '収監中'),
    ('フ', 'ustration', 'いら立ち'),
    ('プロビデ', 'entes級の浮遊ティキバー', 'プロビデンシアレス島沖の水上ティキバー'),
    ('ビッグ', 'gest of All Time', 'Biggest of All Time'),
    ('スパ', 'ankし、叩きつける', '強烈なインパクトを与える'),
    ('“ピンプ', 'peria”', '巧みな立ち回り'),
    ('1ドル', 'million', '100万ドル'),
    ('ベテランウィ', 'ide WR', 'ベテランのワイドレシーバー'),
    ('vir', 'アル', 'バイラル'),
    ('ライブ', 'Nation', 'Live Nation'),
    ('タンパ', 'Jewish Federation', 'Tampa Jewish Federation'),
    ('コ', 'Leading', '共同リード'),
    ('band', 'フォール', 'バンドのフォール'),
)
_NAMES = {kana + tail: name for kana, tail, name in REPAIRS}
# 英数字から始まる補正は、別の単語や金額の末尾に一致させない。
def _pattern(key: str) -> str:
    boundary = r'(?<![0-9.,])' if key[0].isdigit() else r'(?<![A-Za-z0-9])' if key[0].isascii() else ''
    return boundary + re.escape(key)


_KNOWN = re.compile('(?:' + '|'.join(map(_pattern, _NAMES)) + r')(?![A-Za-z])')
_MIXED = re.compile(r'[ァ-ヺー]+[a-z]+')


def check_names(text: str, context: str) -> str:
    if not text:
        return text
    text = _KNOWN.sub(lambda m: _NAMES[m.group()], text)
    # 作品名なども該当するので、未知の候補は推測で書き換えない。
    for token in sorted(set(_MIXED.findall(text))):
        logging.getLogger(__name__).warning('混在表記の要確認: %s (%s)', token, context)
    return text
