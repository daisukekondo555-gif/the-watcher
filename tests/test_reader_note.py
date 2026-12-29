import unittest
from src.reader_note import reader_note


class ReaderNoteTest(unittest.TestCase):
    def test_single_tag_and_category_fallback(self):
        current = dict(id='a', title='JeezyとMetro Boomin『Abominable』',
                       imported_at='2026-12-29', published_at='2026-12-28T19:32:00Z',
                       hashtags='#Jeezy #MetroBoomin #Abominable #HipHopNews', category='music')
        past = dict(current, id='b', title='エア ジョーダン「プラウラー」', category='shoes',
                    published_at='2026-12-27T00:00:00Z', hashtags='#AirJordan #MetroBoomin #SpiderVerse #SneakerNews')
        fallback = dict(past, id='c', category='music', hashtags='#Other')
        self.assertIn('同じカテゴリの過去記事', reader_note(current, [fallback]))
        rows = [fallback, past]
        self.assertIn('同じ話題の過去記事', reader_note(current, rows))
        self.assertIn('/articles/b.html', reader_note(current, rows))
        rows.append(dict(past, id='d', category='music', published_at='2026-12-25T00:00:00Z'))
        self.assertIn('/articles/d.html', reader_note(current, rows))
        rows.append(dict(past, id='e', category='music', published_at='2026-12-26T00:00:00Z'))
        self.assertIn('/articles/e.html', reader_note(current, rows))
        rows.append(dict(past, id='f', hashtags='#Jeezy #MetroBoomin', published_at='2026-12-24T00:00:00Z'))
        self.assertIn('/articles/f.html', reader_note(current, rows))

    def test_compact_jst_and_separate_archive_link(self):
        current = dict(id='a', title='JAY-Z、Roots Picnicのフリースタイル', imported_at='2026-12-29',
                       published_at='2026-12-28T19:32:00Z', hashtags='#JAYZ #RootsPicnic')
        past = dict(current, id='b', title='ジェイ・Zの Roots Picnic ヘア A & B',
                    hashtags='#JayZ #RootsPicnic', published_at='2026-12-27T00:00:00Z')
        note = reader_note(current, [current, past])
        self.assertNotIn('<h2', note)
        self.assertIn('原報掲載：12月29日4:32（日本時間）</p>', note)
        self.assertIn('同じ話題の過去記事：', note)
        self.assertIn('href="/articles/b.html"', note)
        self.assertIn('A &amp; B</a>', note)
        link_row = note.rsplit('<p', 1)[-1]
        self.assertNotIn('nowrap', link_row)
        self.assertNotIn('ellipsis', link_row)
        self.assertIn('overflow-wrap:anywhere', link_row)
        self.assertEqual(note.count('</p>'), 2)
        self.assertNotIn('<a ', reader_note(current, []))
        self.assertFalse(reader_note(dict(current, imported_at='2026-12-19'), [past]))
