"""Offline integration tests; only external service boundaries are replaced."""
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from src.editorial import run, JST, ROOT
from src.notion_writer import _build_properties
from src.publication_budget import Gemini, read_json, write_json
from src.selection import recent
from src.build_share_pages import _build_source_block
from export_notion import _page_to_article


NOW = datetime(2026, 12, 25, 20, tzinfo=JST)


def item(i):
    return dict(title=f"Story {i}", url=f"https://example.org/{i}", source_name=f"Media {i}",
                content=f"Only fact {i}", published=NOW.isoformat())


class BodyExtractionTests(unittest.TestCase):
    def test_author_card_does_not_replace_rss(self):
        from src.rss_fetcher import _enrich_content
        article = {"content": "A new single."}
        bio = "About The Author\nExample Name is the current editor-in-chief of Example."
        with patch("src.rss_fetcher.trafilatura.extract", return_value=bio):
            _enrich_content(article, "<div>profile</div>")
        self.assertEqual(article["content"], "A new single.")

    def test_author_only_page_uses_description(self):
        from src.rss_fetcher import _enrich_content
        article = {"content": ""}
        with patch("src.rss_fetcher.trafilatura.extract", return_value="Jane Doe is a staff writer for Example."):
            _enrich_content(article, '<meta name="description" content="A new single.">')
        self.assertEqual(article["content"], "A new single.")

    def test_keep_story_without_footer(self):
        from src.rss_fetcher import _clean_text, _article_text
        self.assertEqual(_clean_text('<p>Story.</p><div class="author-bio">Bio</div>'), "Story.")
        self.assertEqual(_article_text("Story.\nAbout the author\nBio"), "Story.")
        self.assertEqual(_article_text("Verify you are human"), "")
        self.assertEqual(_article_text("The editor announced a new album."), "The editor announced a new album.")


class EditorialTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(tmp.name)
        self.client = Gemini("offline-test")
        self.saved = []
        self.batches = []
        self.inputs = []
        self.rules = {}
        self.enterContext(patch.object(self.client.client.models, "generate_content", self.generate))
        self.enterContext(patch("src.editorial.save_article", self.save))
        self.enterContext(patch("src.translator.time.sleep"))

    def save(self, key, database, a):
        a["page_id"] = str(len(self.saved))
        self.saved.append(a)
        return True

    def generate(self, model, contents, config):
        if contents.startswith("{"):
            batch = json.loads(contents)
            self.batches.append(batch)
            results = []
            for x in batch["items"]:
                i = x["id"]
                row = dict(id=i, points=[i % 11] * 8, quality=5, same=-1, past=-1,
                           status="new", change="", reason="test")
                row.update(self.rules.get(i, {}))
                results.append(row)
            data = dict(results=results[::-1])
        elif contents.startswith("["):
            self.inputs.append(json.loads(contents))
            data = dict(additional_facts=["独自の数字は42人。" for x in self.inputs[-1][1:]],
                        title_ja="見出し", summary_ja="本文です。", category="ニュース",
                        hashtags=[], off_topic=False, commentary=["解説です。", "意見です。"])
        else:
            data = dict(x_post="", threads_post="")
        return SimpleNamespace(text=json.dumps(data))

    def collect(self, articles, history=(), now=NOW):
        return run(articles, history, self.client, "offline", "db", {}, now)

    def remaining(self, count):
        usage = self.client.usage
        usage.update(remaining=count, used=500-count, weekly=500-count)
        write_json(self.client.path, usage)

    def test_unlimited_and_preview(self):
        rows = self.collect([item(i) for i in range(100)])
        self.assertEqual([len(b["items"]) for b in self.batches], [20]*5)
        self.assertEqual(len(self.saved), 100)
        self.assertEqual(len(rows), 100)
        usage = self.client.usage
        self.assertEqual([usage[k] for k in ("selection", "translation", "sns", "remaining")],
                         [5, 100, 100, 295])
        scores = read_json(ROOT / "scores.json", {})
        self.assertEqual(scores["0"]["score"], 80)
        self.assertEqual(len(scores["0"]["score_breakdown"]), 8)
        preview = read_json(ROOT / "preview/2026-12-25.json", {})
        self.assertEqual(len(preview["top10"]), 10)
        self.assertEqual(preview["top10"][0]["score"], 80)
        self.assertEqual(self.saved[-1]["score"], 0)

    def test_cross_batch_merge_and_render(self):
        articles = [item(i) for i in range(21)]
        articles[20]["content"] += " detailed reporting" * 100
        self.rules[20] = dict(same=0)
        rows = self.collect(articles)
        self.assertEqual(len(self.saved), 20)
        self.assertEqual(sum(r["decision"] == "duplicate" for r in rows), 1)
        sources = next(x for x in self.inputs if len(x) == 2)
        self.assertEqual(sources[1]["content"], "Only fact 0")
        merged = next(x for x in self.saved if len(x["sources"]) == 2)
        article = _page_to_article(dict(id="abc", properties=_build_properties(merged)))
        self.assertEqual(article["source_names"], "Media 20, Media 0")
        html = _build_source_block(article["source_urls"], article["source_names"])
        for i in [0, 20]:
            self.assertIn(item(i)["url"], html)
        self.assertIn("Media 0による補足：独自の数字は42人。", article["summary"])
        self.assertTrue(article["summary"].endswith("【編集部の視点】\n解説です。\n意見です。"))

    def test_seven_days_and_follow_up(self):
        history = [dict(title="既報", imported_at=(NOW-timedelta(days=7, seconds=i)).isoformat())
                   for i in (0, 1)]
        self.assertEqual(len(recent(history, NOW)), 1)
        self.rules = {0: dict(past=0, status="repeat"),
                      1: dict(past=0, status="major", change="判決確定")}
        rows = self.collect([item(0), item(1)], history)
        self.assertEqual(len(self.saved), 1)
        self.assertTrue(self.saved[0]["title_ja"].startswith("【続報】"))
        self.assertIn("duplicate", [r["decision"] for r in rows])

    def test_priority_persistence_and_rescore(self):
        self.remaining(3)
        self.collect([item(0), item(1)])
        self.assertEqual(self.saved[0]["title"], "Story 1")
        self.assertEqual(self.client.usage["remaining"], 0)
        self.assertNotIn("Only fact", (ROOT / "pending.json").read_text())
        self.collect([])
        self.assertEqual(len(self.batches), 1)
        self.remaining(3)
        self.collect([item(3)], now=NOW+timedelta(days=1))
        self.remaining(3)
        self.rules[0] = dict(points=[9]*8)
        rows = self.collect([], now=NOW+timedelta(days=2))
        self.assertEqual((rows[0]["days_delayed"], rows[0]["score"]), (2, 72))
        self.assertEqual(len(self.batches), 3)
        self.assertIsNone(read_json(ROOT / "pending.json", False))

    def test_invalid_score_and_filters_visible(self):
        self.rules[0] = dict(points=[11]*8)
        rows = self.collect([item(0), item(0), dict(item(1), title="J-POP chart"), item(2)],
                            [dict(source_urls=item(2)["url"])])
        self.assertCountEqual([r["decision"] for r in rows],
                              ["duplicate", "duplicate", "excluded", "deferred"])
        self.assertFalse(self.saved)


    def test_export_retains_scores_on_full_and_incremental_runs(self):
        import export_notion as export
        self.collect([item(1)])
        row = export._page_to_article(dict(id="0", properties=_build_properties(self.saved[0]),
                                           created_time=NOW.isoformat()))
        with patch.dict(os.environ, NOTION_API_KEY="offline", NOTION_DATABASE_ID="db", SITE_URL=""), \
                patch.object(export, "fetch_published", side_effect=[[row], []]), \
                patch.object(export, "fetch_published_ids", return_value={"0"}):
            for _ in range(2):
                export.main()
                article = read_json("data/articles.json", {})["articles"][0]
                self.assertEqual(article["score"], sum(article["score_breakdown"].values()))

    def test_retry_cannot_overrun_budget(self):
        self.remaining(3)
        original = self.generate

        def broken(**kwargs):
            if kwargs["contents"].startswith("["):
                raise TimeoutError("test")
            return original(**kwargs)

        with patch.object(self.client.client.models, "generate_content", broken):
            rows = self.collect([item(1)])
        self.assertEqual(self.client.usage["translation"], 2)
        self.assertEqual(self.client.usage["remaining"], 0)
        self.assertEqual(rows[0]["decision"], "deferred")
        self.assertFalse(self.saved)
