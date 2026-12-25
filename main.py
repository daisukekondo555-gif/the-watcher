"""
THE WATCHER — Hip-Hop News Auto-Update
Entry point for GitHub Actions and local runs.

Required environment variables:
  GEMINI_API_KEY
  NOTION_API_KEY
  NOTION_DATABASE_ID

Optional:
  CONFIG_PATH  (default: config.json in the repo root)
"""

import json
import logging
import os
import sys

from src.rss_fetcher import fetch_all
from src.editorial import run
from src.publication_budget import Gemini, read_json

# Windows では標準出力が cp932 になるため UTF-8 に統一する
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def _require_env(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        logger.error(f"Missing required environment variable: {name}")
        sys.exit(1)
    return val


def load_config(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def main() -> None:
    config_path = os.environ.get("CONFIG_PATH", "config.json")
    config = load_config(config_path)

    gemini_key = _require_env("GEMINI_API_KEY")
    notion_key = _require_env("NOTION_API_KEY")
    notion_db = _require_env("NOTION_DATABASE_ID")

    site = config.get("site_name", "THE WATCHER")
    logger.info("=" * 50)
    logger.info(f" {site} - Auto Update")
    logger.info("=" * 50)

    # ── Step 1: Fetch RSS ───────────────────────────────────────────────────
    logger.info("Fetching RSS feeds")
    articles = fetch_all(
        sources=config["sources"],
        max_articles=config.get("max_articles_per_source", 20),
        max_age_hours=config.get("max_age_hours", 30),
    )

    history = load_config("data/articles.json")["articles"]
    run(articles, history, Gemini(gemini_key), notion_key, notion_db,
        read_json("data/name_mapping.json", {}))


if __name__ == "__main__":
    main()
