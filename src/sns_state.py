"""Shared SNS posting state (dedupe + refreshed-token storage).

State lives in data/sns_state.json and is committed by the workflow, so
posting is idempotent across runs:
  - threads_posted_ids: article ids already posted to Threads
  - ig_posted_dates:    JST dates (YYYY-MM-DD) an IG digest was posted
  - threads_token_enc / threads_token_refreshed_at:
        Threads long-lived tokens expire after 60 days. The refreshed
        token is stored Fernet-encrypted (key = SNS_STATE_KEY secret)
        because a workflow cannot rewrite its own GitHub Secrets.
"""
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)
STATE_PATH = Path("data/sns_state.json")
MAX_KEPT_IDS = 2000


def load_state() -> dict:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except Exception as exc:
            logger.warning(f"sns_state unreadable ({exc}); starting fresh")
    return {"threads_posted_ids": [], "ig_posted_dates": []}


def save_state(state: dict) -> None:
    state["threads_posted_ids"] = state.get("threads_posted_ids", [])[-MAX_KEPT_IDS:]
    state["ig_posted_dates"] = state.get("ig_posted_dates", [])[-90:]
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    STATE_PATH.write_text(
        json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")


def _fernet():
    key = os.environ.get("SNS_STATE_KEY", "")
    if not key:
        return None
    try:
        from cryptography.fernet import Fernet
        return Fernet(key.encode())
    except Exception as exc:
        logger.warning(f"SNS_STATE_KEY unusable: {exc}")
        return None


def get_threads_token(state: dict) -> str:
    """Prefer the refreshed token from state; fall back to the secret."""
    enc = state.get("threads_token_enc", "")
    f = _fernet()
    if enc and f:
        try:
            return f.decrypt(enc.encode()).decode()
        except Exception as exc:
            logger.warning(f"stored Threads token undecryptable: {exc}")
    return os.environ.get("THREADS_ACCESS_TOKEN", "")


def store_threads_token(state: dict, token: str) -> bool:
    f = _fernet()
    if not f:
        logger.warning("SNS_STATE_KEY not set; refreshed token not persisted")
        return False
    state["threads_token_enc"] = f.encrypt(token.encode()).decode()
    state["threads_token_refreshed_at"] = datetime.now(timezone.utc).isoformat()
    return True


def token_age_days(state: dict) -> float:
    ts = state.get("threads_token_refreshed_at", "")
    if not ts:
        return 999.0
    try:
        dt = datetime.fromisoformat(ts)
        return (datetime.now(timezone.utc) - dt).total_seconds() / 86400
    except ValueError:
        return 999.0
