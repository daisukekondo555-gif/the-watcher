"""
Pre-translation filter for J-POP / domestic-chart articles that are
unrelated to hip-hop (e.g. a Billboard Japan year-end chart piece about
a Japanese pop band slipping in via Billboard's chart-beat feed).

Rule (exclude-only; never loosens existing filters):
  article is off-topic when it carries a J-POP / domestic-chart
  indicator AND no hip-hop indicator.
  Japanese rappers, collaborations with overseas rappers, and direct
  hip-hop-culture coverage therefore stay in.
"""

import re

_JPOP_PATTERNS = [
    r"billboard japan",
    r"\boricon\b",
    r"\bj-?pop\b",
    r"japanese (?:pop|idol)",
    r"japan hot 100",
    # Major non-hip-hop Japanese acts (extensible denylist).
    # The hip-hop indicator check below still rescues collab coverage.
    r"mrs\.? green apple",
    r"\byoasobi\b",
    r"official hige dandism",
    r"\bhikaru utada\b",
    r"\bado\b.*\bjapan\b",
]

_HIPHOP_PATTERNS = [
    r"hip[- ]?hop",
    r"\brapper\b",
    r"\brap\b",
    r"\bmc\b.*\bbattle\b",
    # Japanese hip-hop artists (coverage of them is on-topic)
    r"\bawich\b", r"\bkohh\b", r"jp the wavy", r"bad hop",
    r"creepy nuts", r"\bzeebra\b", r"rhymester",
    r"yellow bucks", r"kvi baba", r"\banarchy\b",
]

_JPOP_RE = [re.compile(p, re.IGNORECASE) for p in _JPOP_PATTERNS]
_HIPHOP_RE = [re.compile(p, re.IGNORECASE) for p in _HIPHOP_PATTERNS]


def is_jpop_off_topic(article: dict) -> bool:
    text = (article.get("title", "") + "\n" + (article.get("content", "") or "")[:4000])
    if not any(r.search(text) for r in _JPOP_RE):
        return False
    if any(r.search(text) for r in _HIPHOP_RE):
        return False
    return True
