"""Durable editorial decisions. Never publish the deferred source bodies in Pages."""
import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from .notion_writer import save_article
from .publication_budget import Exhausted, read_json, write_json
from .selection import merge, primary, recent, score
from .topic_filter import is_jpop_off_topic
from .translator import SYSTEM_PROMPT_TEMPLATE, _build_name_dict_block, _translate_one

ROOT = Path("data/editorial")
BLOCKED = Path("data/off_topic_urls.json")
JST = timezone(timedelta(hours=9))


def queue_cipher(secret):
    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=None,
               info=b"watcher/editorial/backlog/v1").derive(secret.encode())
    return Fernet(base64.urlsafe_b64encode(key))


def audit(a, decision, detail):
    fields = ("title", "url", "source_name", "score", "breakdown", "quality", "reason",
              "change", "days_delayed", "matched_title", "page_id", "title_ja")
    return dict({k: a.get(k) for k in fields}, decision=decision, detail=detail)


def record(day, now, rows, usage):
    path = ROOT / "runs" / f"{day}.json"
    runs = read_json(path, [])
    runs.append(dict(time=now.isoformat(), candidates=rows, usage=usage))
    write_json(path, runs)
    accepted, other = {}, {}
    for run in runs:
        for a in run["candidates"]:
            url = a["url"]
            if a["decision"] == "accepted":
                accepted[url] = a
                other.pop(url, None)
            elif url not in accepted and a["detail"] not in ("known URL", "same URL"):
                other[url] = a
    top = sorted(accepted.values(), key=lambda a: a["score"], reverse=True)[:10]
    write_json(ROOT / "preview" / f"{day}.json",
               dict(top10=top, excluded_or_deferred=list(other.values()), usage=usage))


def run(fetched, history, client, notion_key, database, names, now=None):
    now = now or datetime.now(JST)
    day = now.astimezone(JST).date().isoformat()
    cipher = queue_cipher(notion_key)
    token = read_json(ROOT / "pending.json", None)
    queue = json.loads(cipher.decrypt(token.encode())) if token else {}
    scores = read_json(ROOT / "scores.json", {})
    blocked = set(read_json(BLOCKED, []))
    known = {u.strip(): row for row in history for u in (row.get("source_urls") or "").split(",")}
    past = recent(history, now)
    rows, items, pending = [], [], {}
    seen = {}
    quota = client.usage
    for a in [*queue.values(), *fetched]:
        url = a["url"]
        if url in seen:
            rows.append(audit(a, "duplicate", "same URL"))
            continue
        seen[url] = a
        if url in known:
            a["score"] = known[url].get("score")
            rows.append(audit(a, "duplicate", "known URL"))
        elif url in blocked or is_jpop_off_topic(a):
            blocked.add(url)
            rows.append(audit(a, "excluded", "off topic / J-POP"))
        elif (a.get("delayed_on") == day or
              (a.get("delayed_on") and quota["remaining"] < 3 and
               a.get("delayed_pt") == quota["day_pt"])):
            # A JST morning can still be in yesterday's exhausted Pacific window.
            pending[url] = a
            rows.append(audit(a, "deferred", "waiting for next day"))
        else:
            a.pop("matched_title", None)
            items.append(a)

    def defer(group, detail):
        for a in group:
            a["days_delayed"] = a.get("days_delayed", 0) + 1
            a["delayed_on"] = day
            a["delayed_pt"] = client.usage["day_pt"]
            pending[a["url"]] = a
            rows.append(audit(a, "deferred", detail))

    # Reassess every eligible day (including two consecutive deferrals), even
    # with empty RSS: both the event history and the competing pool change.
    groups = score(items, past, client) if quota["remaining"] >= 3 else []
    scored = {a["url"] for group in groups for a in group}
    unscored = [a for a in items if a["url"] not in scored]
    defer(unscored, "Gemini budget" if client.usage["remaining"] < 3 else "scoring unavailable")
    prompt = SYSTEM_PROMPT_TEMPLATE.replace("{name_dict_block}", _build_name_dict_block(names))
    for group in groups:
        lead = primary(group)
        for a in group:
            if a["past"] >= 0:
                a["matched_title"] = past[a["past"]]["title"]
        if lead["status"] != "major" and any(a["status"] == "repeat" for a in group):
            rows.extend(audit(a, "duplicate", "published within 7 days") for a in group)
            continue
        if client.usage["remaining"] < 2:
            defer(group, "Gemini budget")
            continue
        try:
            article = _translate_one(merge(group), client, prompt, names)
        except Exhausted:
            defer(group, "Gemini budget")
            continue
        if article.get("translation_failed"):
            defer(group, "translation failed")
            continue
        if article.get("off_topic"):
            blocked.update(a["url"] for a in group)
            rows.extend(audit(a, "excluded", "off topic") for a in group)
            continue
        if not save_article(notion_key, database, article):
            if article.get("already_exists"):
                rows.extend(audit(a, "duplicate", "Notion") for a in group)
            else:
                defer(group, "Notion save failed")
            continue
        scores[article["page_id"]] = dict(score=lead["score"], score_breakdown=lead["breakdown"],
                                          score_reason=lead["reason"], follow_up=article["follow_up"])
        lead.update(page_id=article["page_id"], title_ja=article["title_ja"])
        rows.append(audit(lead, "accepted", "major update" if article["follow_up"] else "new"))
        rows.extend(audit(a, "duplicate", "merged into " + lead["url"]) for a in group if a is not lead)

    for row in rows:
        if row["detail"] == "same URL":
            original = seen[row["url"]]
            row.update(score=original.get("score"), breakdown=original.get("breakdown"))
    write_json(ROOT / "scores.json", scores)
    write_json(ROOT / "pending.json", cipher.encrypt(json.dumps(pending).encode()).decode() if pending else None)
    write_json(BLOCKED, sorted(blocked))
    record(day, now, rows, client.usage)
    logging.info("Editorial run: %d candidates, %d deferred, usage=%s", len(rows), len(pending), client.usage)
    return rows
