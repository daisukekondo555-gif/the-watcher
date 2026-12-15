"""
Archive articles listed in data/removed_article_ids.json in Notion.

The export step (export_notion.py) reconciles every run, so archiving
the Notion page removes the article from data/articles.json and the
share-page builder drops its static page. Source URLs of removed
articles are kept in data/off_topic_urls.json so they are not
re-ingested.

Runs in GitHub Actions where NOTION_API_KEY is available as a secret.
Per-page failures are logged as warnings and do not block the export.
"""

import json
import logging
import os
import sys

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

REMOVED_PATH = "data/removed_article_ids.json"


def _uuid(raw: str) -> str:
    h = raw.replace("-", "")
    if len(h) == 32:
        return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"
    return raw


def main() -> None:
    api_key = os.environ.get("NOTION_API_KEY", "")
    if not api_key:
        logger.warning("NOTION_API_KEY not set - skip archiving")
        return
    try:
        with open(REMOVED_PATH, encoding="utf-8") as f:
            entries = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        logger.info("No removed-article list - nothing to archive")
        return

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Notion-Version": "2022-06-28",
    }
    for entry in entries:
        page_id = entry["id"] if isinstance(entry, dict) else entry
        title = entry.get("title", "") if isinstance(entry, dict) else ""
        try:
            resp = requests.patch(
                f"https://api.notion.com/v1/pages/{_uuid(page_id)}",
                headers=headers,
                json={"archived": True},
                timeout=30,
            )
            if resp.status_code == 200:
                logger.info(f"Archived in Notion: {page_id} {title}")
            else:
                logger.warning(
                    f"Archive failed ({resp.status_code}) for {page_id} {title}: {resp.text[:200]}"
                )
        except Exception as e:
            logger.warning(f"Archive error for {page_id} {title}: {e}")


if __name__ == "__main__":
    main()
