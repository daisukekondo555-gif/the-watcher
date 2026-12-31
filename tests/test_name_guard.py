import json
import unittest
from pathlib import Path

from src.name_guard import check_names


class NameGuardTest(unittest.TestCase):
    def test_kurupt_after_headline_audit(self):
        from src.apply_headline_fixes import clean
        data = Path(__file__).resolve().parents[1] / 'data'
        rules = json.loads((data / 'headline_fixes.json').read_text(encoding='utf-8'))
        rule = {f['id']: f for f in rules}['442913ba47ba8129bf26e91713ac2e4d']
        self.assertTrue(rule['new_title'].startswith('コラプトと'))
        self.assertEqual(clean('コラプトとハス・キングピン', rule), 'コラプトとハス・キングピン')

    def test_kurupt_reimport(self):
        self.assertEqual(check_names('カーラ' + 'プト（Kurupt）', 'notion:summary'), 'コラプト（Kurupt）')

    def test_kurupt(self):
        wrong = 'クルー' + 'プ'
        expected = 'コラプト（Kurupt）とコラプト'
        self.assertEqual(check_names(f'{wrong}（Kurupt）と{wrong}', 'translation'), expected)
        self.assertEqual(check_names(expected, 'notion:summary'), expected)
        mapping = Path(__file__).resolve().parents[1] / 'data' / 'name_mapping.json'
        self.assertEqual(json.loads(mapping.read_text(encoding='utf-8'))['Kurupt'], 'コラプト')
