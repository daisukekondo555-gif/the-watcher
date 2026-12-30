import json
from types import SimpleNamespace
from unittest.mock import Mock, patch

from src import translator as tr, rss_fetcher as rss
from src.notion_writer import _rich_text_chunks
from export_notion import _text


def test_long_input_survives_enrichment():
    story = 'One. ' * 1600 + 'Calello would be back.'
    item = {}
    with patch.object(rss.trafilatura, 'extract', return_value=story):
        rss._enrich_content(item, '<article/>')
    assert item['content'] == story


def test_notion_roundtrip():
    text = '記事です。' * 1700
    parts = _rich_text_chunks(text)
    assert max(len(p['text']['content']) for p in parts) <= 2000
    assert _text({'rich_text': parts}) == text


def reply(body, reason='STOP'):
    data = dict(title_ja='記事', summary_ja=body, additional_facts=[],
                commentary=['解説です。', '考察です。'])
    return SimpleNamespace(candidates=[SimpleNamespace(finish_reason=reason)],
                           text=json.dumps(data))


def translate(*responses):
    client = Mock()
    client.generate.side_effect = responses
    with patch.object(tr.time, 'sleep'), patch.object(tr, '_generate_sns', return_value=('', '')):
        return tr._translate_one({'title': 'test'}, client, 'prompt', {})


def test_retry_even_valid_json_when_limited(caplog):
    story = '本文です。\n' * 1500 + '完結。'
    result = translate(reply('欠落。', 'MAX_TOKENS'), reply(story))
    assert result['summary_ja'].startswith(story)
    assert 'MAX_TOKENS' in caplog.text


def test_raise_translation_limit_on_retry():
    client = Mock()
    client.client.models.get.return_value.output_token_limit = 16384
    client.generate.side_effect = [reply('欠落。', 'MAX_TOKENS'), reply('完結。')]
    with patch.object(tr.time, 'sleep'), patch.object(tr, '_generate_sns', return_value=('', '')):
        tr._translate_one({'title': 'test'}, client, 'prompt', {})
    assert [c.kwargs['config'].max_output_tokens for c in client.generate.call_args_list] == [8192, 16384]


def test_partial_before_commentary(caplog):
    result = translate(*[reply('前文。カレッロはb')] * tr.RETRY_ATTEMPTS)
    assert result['summary_ja'].startswith('前文。\n\n【編集部の視点】')
    assert result['output_truncated'] and 'incomplete' in caplog.text


def test_no_sentence_or_persistent_limit_not_publishable():
    for response in [reply('途中で'), reply('一文。', 'MAX_TOKENS')]:
        assert translate(*[response] * tr.RETRY_ATTEMPTS)['translation_failed']
