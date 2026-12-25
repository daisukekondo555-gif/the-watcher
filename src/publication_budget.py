"""Shared, single-writer Gemini ledger (Actions concurrency group update-main)."""
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from google import genai
from google.genai import types

PACIFIC = ZoneInfo("America/Los_Angeles")
LIMIT = 500


def read_json(path, default):
    path = Path(path)
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    tmp.replace(path)


class Exhausted(RuntimeError):
    pass


class Gemini:
    def __init__(self, api_key):
        # Count every attempt ourselves, including application-level retries.
        self.client = genai.Client(api_key=api_key, http_options=types.HttpOptions(
            retry_options=types.HttpRetryOptions(attempts=1)))

    @property
    def usage(self):
        day = datetime.now(PACIFIC).date().isoformat()
        self.path = Path(f"data/editorial/usage/{day}.json")
        return read_json(self.path, dict(day_pt=day, selection=0, translation=0,
                                         sns=0, weekly=0, used=0, remaining=LIMIT))

    def generate(self, kind, **kwargs):
        usage = self.usage
        if usage["remaining"] <= 0:
            raise Exhausted("Gemini daily budget exhausted")
        usage[kind] += 1
        usage["used"] += 1
        usage["remaining"] -= 1
        write_json(self.path, usage)
        return self.client.models.generate_content(**kwargs)
