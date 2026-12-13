"""Threads auto-poster for @thewatcherjp (official Threads API).

One post per article, ~10/day across the 3 daily workflow runs
(THREADS_MAX_PER_RUN, default 4). Dedupe via data/sns_state.json.

Secrets:
  THREADS_ACCESS_TOKEN  long-lived Threads token (60-day expiry;
                        auto-refreshed here and stored encrypted)
  THREADS_USER_ID       numeric Threads user id ("me" also works)
  SNS_STATE_KEY         Fernet key for the refreshed-token storage

Env:
  SNS_DRY_RUN=1         select + print posts, publish nothing
"""
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from sns_state import (load_state, save_state, get_threads_token,
                       store_threads_token, token_age_days)

logger = logging.getLogger(__name__)
API = "https://graph.threads.net/v1.0"
SITE = "https://thewatcherjp.com"
MAX_PER_RUN = int(os.environ.get("THREADS_MAX_PER_RUN", "4"))
LOOKBACK_HOURS = 36
TEXT_MAX = 500


def article_dt(a: dict) -> datetime | None:
    for key in ("imported_at", "published_at"):
        v = a.get(key, "")
        if v:
            try:
                dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
                return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            except ValueError:
                continue
    return None


def select_articles(posted_ids: set) -> list[dict]:
    data = json.loads(Path("data/articles.json").read_text(encoding="utf-8"))
    arts = data.get("articles", []) if isinstance(data, dict) else data
    cutoff = datetime.now(timezone.utc) - timedelta(hours=LOOKBACK_HOURS)
    fresh = []
    for a in arts:
        if a.get("id") in posted_ids:
            continue
        dt = article_dt(a)
        if dt and dt >= cutoff:
            fresh.append((dt, a))
    fresh.sort(key=lambda x: x[0], reverse=True)
    # category diversity: round-robin by category, newest first
    picked, seen_cat = [], {}
    for _, a in fresh:
        cat = a.get("category", "")
        seen_cat[cat] = seen_cat.get(cat, 0) + 1
        picked.append((seen_cat[cat], a))
    picked.sort(key=lambda x: x[0])
    return [a for _, a in picked[:MAX_PER_RUN]]


def build_text(a: dict) -> str:
    title = a.get("title", "").strip()
    summary = (a.get("summary", "") or "").replace("\n\n", "\n").strip()
    url = f"{SITE}/articles/{a['id']}.html"
    budget = TEXT_MAX - len(title) - len(url) - 4
    if len(summary) > budget:
        summary = summary[:budget - 1].rstrip() + "…"
    return f"{title}\n\n{summary}\n\n{url}"


def refresh_token_if_due(state: dict, token: str) -> str:
    if token_age_days(state) < 7:
        return token
    try:
        r = requests.get(
            "https://graph.threads.net/refresh_access_token",
            params={"grant_type": "th_refresh_token", "access_token": token},
            timeout=30)
        r.raise_for_status()
        new_token = r.json()["access_token"]
        if store_threads_token(state, new_token):
            save_state(state)
            logger.info("Threads token refreshed and stored")
        return new_token
    except Exception as exc:
        logger.warning(f"Threads token refresh failed (continuing): {exc}")
        return token


def post_one(user_id: str, token: str, text: str) -> str:
    r = requests.post(f"{API}/{user_id}/threads",
                      data={"media_type": "TEXT", "text": text,
                            "access_token": token}, timeout=30)
    r.raise_for_status()
    container_id = r.json()["id"]
    time.sleep(5)  # Meta recommends a short wait before publishing
    r = requests.post(f"{API}/{user_id}/threads_publish",
                      data={"creation_id": container_id,
                            "access_token": token}, timeout=30)
    r.raise_for_status()
    return r.json()["id"]


def main() -> None:
    dry = os.environ.get("SNS_DRY_RUN") == "1"
    state = load_state()
    token = get_threads_token(state)
    user_id = os.environ.get("THREADS_USER_ID", "me")
    if not token and not dry:
        logger.info("THREADS_ACCESS_TOKEN not set — skipping Threads post")
        return
    articles = select_articles(set(state.get("threads_posted_ids", [])))
    if not articles:
        logger.info("No unposted fresh articles for Threads")
        return
    if dry:
        for a in articles:
            print("--- DRY RUN Threads post ---")
            print(build_text(a))
        return
    token = refresh_token_if_due(state, token)
    for a in articles:
        try:
            post_id = post_one(user_id, token, build_text(a))
            state.setdefault("threads_posted_ids", []).append(a["id"])
            save_state(state)  # persist after each post: no dupes on crash
            logger.info(f"Threads posted {a['id'][:8]} -> {post_id}")
            time.sleep(10)
        except Exception as exc:
            logger.error(f"Threads post failed for {a['id'][:8]}: {exc}")
            break


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout)])
    main()
