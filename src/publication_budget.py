"""Cumulative RSS publishing slots, Japan time. History counts intake, not story dates."""
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9))


def slots(history, now=None):
    now = (now or datetime.now(JST)).astimezone(JST)
    ceiling = 3 if now.hour < 11 else 6 if now.hour < 20 else 10
    # Rollout day already has twelve imports. Reserve two final-run slots once.
    if now.date().isoformat() == '2026-12-20' and now.hour >= 20:
        ceiling = 14
    used = sum(datetime.fromisoformat(a['imported_at'].replace('Z', '+00:00')).astimezone(JST).date() == now.date()
               for a in history if a.get('imported_at'))
    return max(0, ceiling - used)


def prioritize(items):
    def rank(a):
        sources = {s.strip() for s in (a.get('source_names') or '').split(',') if s.strip()}
        return len(sources), len(a.get('content') or '') >= 500, str(a.get('published') or ''), str(a.get('url') or '')
    return sorted(items, key=rank, reverse=True)
