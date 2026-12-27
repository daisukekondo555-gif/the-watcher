import json
import unittest
from pathlib import Path

from src.name_guard import check_names


class NameGuardTest(unittest.TestCase):
    def test_kurupt(self):
        wrong = 'クルー' + 'プ'
        expected = 'コラプト（Kurupt）とコラプト'
        self.assertEqual(check_names(f'{wrong}（Kurupt）と{wrong}', 'translation'), expected)
        self.assertEqual(check_names(expected, 'notion:summary'), expected)
        mapping = Path(__file__).resolve().parents[1] / 'data' / 'name_mapping.json'
        self.assertEqual(json.loads(mapping.read_text(encoding='utf-8'))['Kurupt'], 'コラプト')
