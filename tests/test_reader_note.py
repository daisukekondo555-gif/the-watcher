import unittest
from src.reader_note import reader_note


class ReaderNoteTest(unittest.TestCase):
    def test_compact_jst_and_separate_archive_link(self):
        current = dict(id='a', title='News', imported_at='2026-12-29',
                       published_at='2026-12-28T19:32:00Z', hashtags='#artist')
        past = dict(current, id='b', title='A & B', published_at='2026-12-27T00:00:00Z')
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
