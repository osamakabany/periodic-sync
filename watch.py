#!/usr/bin/env python3
"""Watch the stored slots: alert (Telegram) on a missed slot, ok=0, or too many 404s. Standard library only.

Runs from a schedule during the trading session (Cairo time). Reads raw/<day>/ in the object store, never writes data files;
one marker object per (day, kind) keeps the same alert from repeating. Output is counts only.
"""
import datetime as dt
import gzip
import json
import os
import sys
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

import sync

CAIRO = ZoneInfo("Africa/Cairo")
SESSION = (dt.time(10, 0), dt.time(14, 30))     # Cairo, matches the collector window
LATE_MIN = 12                                    # newest slot older than this many minutes = missed
NOT_FOUND_MAX = 0.10                             # 404 share above this = flagged (baseline 22/460 = 4.8%)
REPEAT_MIN = 30
NO_CLOSE_FROM = dt.time(15, 15)                  # the close run is dispatched about 14:45
EXTRAS_MARKER = "alerts/extras.json"
EXTRAS_MAX_AGE_H = 96                            # a Thursday close is still reported on Sunday morning


def list_slots(cfg, day):
    q = "list-type=2&prefix=" + urllib.parse.quote(f"raw/{day}/", safe="")
    st, body = sync.store_request(cfg, "GET", "", query=q)
    import re
    return sorted(re.findall(r"<Key>raw/%s/(\d{4})\.jsonl\.gz</Key>" % day, body.decode("utf-8", "replace")))


def slot_meta(cfg, day, slot):
    st, raw = sync.store_request(cfg, "GET", f"raw/{day}/{slot}.jsonl.gz")
    return json.loads(gzip.decompress(raw).decode("utf-8").split("\n", 1)[0])


def evaluate(now, status):
    """Pure decision. now = Cairo time; status = the newest run's header (status/last.json) or None."""
    t = now.timetz().replace(tzinfo=None)
    if now.weekday() in (4, 5) or not (SESSION[0] <= t <= SESSION[1]):
        return []
    if not status:
        return [("missed", f"No run status found (Cairo {now:%H:%M}).")]
    out = []
    age = (now.timestamp() - status.get("t0", 0)) / 60
    if age > LATE_MIN:
        out.append(("missed", f"Missed slot: newest run (slot {status.get('slot')}) is {age:.0f} min old (Cairo {now:%H:%M})."))
    pages, ok, errs = status.get("pages", 0), status.get("ok", 0), status.get("errs", {})
    nf = errs.get("404", 0)
    if pages and ok == 0:
        out.append(("ok0", f"ALL SOURCES DOWN: slot {status.get('slot')} pages={pages} ok=0 errors={errs}."))
    elif pages and nf / pages > NOT_FOUND_MAX:
        out.append(("404", f"Many 404s: slot {status.get('slot')} pages={pages} ok={ok} 404={nf} ({100 * nf / pages:.0f}%, baseline about 5%)."))
    return out


def extras_text(note, sent, now_ts):
    """The alert text for status/extras_alert.json, or None: no note, an old one, this run already sent, or an alert just sent."""
    if not note or now_ts - note.get("t", 0) > EXTRAS_MAX_AGE_H * 3600:
        return None
    if sent and (sent.get("run") == note.get("t") or now_ts - sent.get("t", 0) < REPEAT_MIN * 60):
        return None
    parts = ["the source refused, extra pages were not all asked"] if note.get("refused") else []
    if note.get("missed"):
        parts.append("not read: " + ", ".join(note["missed"]))
    if note.get("not_final"):
        parts.append(f"investors not final (page stamp {note['not_final']})")
    return f"Extra pages, day {note.get('day')} slot {note.get('slot')} ({note.get('mode')}): {'; '.join(parts)}." if parts else None


def close_missing(now, status):
    """The evening warning when today had runs but no close run: its investors and block trades cannot be read on a later day. None otherwise."""
    if now.time() < NO_CLOSE_FROM or not status or dt.datetime.fromtimestamp(status.get("t0", 0), CAIRO).date() != now.date():
        return None
    if status.get("mode") == "close":
        return None
    return f"No close run today: investors of {now:%Y%m%d} and its block trades will be lost unless it is run now."


def read_json(cfg, key):
    try:
        return json.loads(sync.store_request(cfg, "GET", key)[1])
    except Exception:
        return None


def alert_extras(cfg, now_ts, run_url):
    note = read_json(cfg, sync.ALERT_OBJECT)
    text = extras_text(note, read_json(cfg, EXTRAS_MARKER), now_ts)
    if text and telegram(f"[EGX] Arab Finance cloud pull: {text} {run_url}".strip()):
        sync.store_request(cfg, "PUT", EXTRAS_MARKER, json.dumps({"run": note["t"], "t": int(now_ts)}).encode())
        print("alert sent: extras")


def alert_refused(cfg, now_ts, run_url):
    """One Telegram message per day for the refusal record of sync.py (status/refused.json)."""
    note = read_json(cfg, sync.REFUSED_OBJECT)
    if not note or now_ts - note.get("t", 0) > EXTRAS_MAX_AGE_H * 3600:
        return
    marker = f"alerts/{note.get('day')}/refused.json"
    if read_json(cfg, marker):
        return
    text = (f"Source refused: http={note.get('code')} on {note.get('page')}, day {note.get('day')} slot {note.get('slot')}. "
            "The pull is back on the old rules for the rest of that day.")
    if telegram(f"[EGX] Arab Finance cloud pull: {text} {run_url}".strip()):
        sync.store_request(cfg, "PUT", marker, json.dumps({"t": int(now_ts), "text": text}).encode())
        print("alert sent: refused")


def telegram(text):
    tok, chat = os.environ.get("TELEGRAM_NOTIFY_BOT_TOKEN"), os.environ.get("TELEGRAM_NOTIFY_CHAT_ID")
    if not tok or not chat:
        print("telegram: missing configuration")
        return False
    data = urllib.parse.urlencode({"chat_id": chat, "text": text, "disable_web_page_preview": "true"}).encode()
    with urllib.request.urlopen(urllib.request.Request(f"https://api.telegram.org/bot{tok}/sendMessage", data=data), timeout=20) as r:
        return r.status == 200


def main():
    cfg = {"endpoint": os.environ["S3_ENDPOINT"], "bucket": os.environ["S3_BUCKET"],
           "key_id": os.environ["S3_KEY_ID"], "secret": os.environ["S3_SECRET"]}
    now = dt.datetime.now(CAIRO)
    day = f"{now.astimezone(dt.timezone.utc):%Y%m%d}"
    try:
        status = json.loads(sync.store_request(cfg, "GET", "status/last.json")[1])
    except Exception:
        status = None
    slots = [status["slot"]] if status else []
    alerts = evaluate(now, status)
    late = close_missing(now, status)
    if late:
        alerts.append(("noclose", late))
    if os.environ.get("FORCE_TEST") == "true":      # proof that the channel works: one message, no marker, no state change
        alerts = [("test", f"TEST message (watch.py forced): day={day} slots={len(slots)} newest={slots[-1] if slots else None}.")]
    print(f"day={day} slots={len(slots)} newest={slots[-1] if slots else None} alerts={[k for k, _ in alerts]}")
    run = os.environ.get("RUN_URL", "")
    for kind, text in alerts:
        marker = f"alerts/{day}/{kind}.json"
        if kind == "test":
            print("alert sent: test" if telegram(f"[EGX] {text} {run}".strip()) else "alert failed: test")
            continue
        try:
            prev = json.loads(sync.store_request(cfg, "GET", marker)[1])
            if time_since(prev.get("t", 0)) < REPEAT_MIN * 60:
                continue
        except Exception:
            pass
        if telegram(f"[EGX] Arab Finance cloud pull: {text} {run}".strip()):
            sync.store_request(cfg, "PUT", marker, json.dumps({"t": int(now.timestamp()), "text": text}).encode())
            print(f"alert sent: {kind}")
    alert_extras(cfg, now.timestamp(), run)
    alert_refused(cfg, now.timestamp(), run)
    return 0


def time_since(t):
    return dt.datetime.now().timestamp() - t


if __name__ == "__main__":
    sys.exit(main())
