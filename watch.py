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


def list_slots(cfg, day):
    q = "list-type=2&prefix=" + urllib.parse.quote(f"raw/{day}/", safe="")
    st, body = sync.store_request(cfg, "GET", "", query=q)
    import re
    return sorted(re.findall(r"<Key>raw/%s/(\d{4})\.jsonl\.gz</Key>" % day, body.decode("utf-8", "replace")))


def slot_meta(cfg, day, slot):
    st, raw = sync.store_request(cfg, "GET", f"raw/{day}/{slot}.jsonl.gz")
    return json.loads(gzip.decompress(raw).decode("utf-8").split("\n", 1)[0])


def evaluate(now, slots, meta):
    """Pure decision: list of (kind, text). now is Cairo time; slots are HHMM strings (UTC slot names); meta is the newest slot's header."""
    t = now.timetz().replace(tzinfo=None)
    if now.weekday() in (4, 5) or not (SESSION[0] <= t <= SESSION[1]):
        return []
    out = []
    utc = now.astimezone(dt.timezone.utc)
    if not slots:
        return [("missed", f"No slot stored today (Cairo {now:%H:%M}).")]
    last = utc.replace(hour=int(slots[-1][:2]), minute=int(slots[-1][2:]), second=0, microsecond=0)
    age = (utc - last).total_seconds() / 60
    if age > LATE_MIN:
        out.append(("missed", f"Missed slot: newest stored slot {slots[-1]} UTC is {age:.0f} min old (Cairo {now:%H:%M})."))
    if meta:
        pages, ok, errs = meta.get("pages", 0), meta.get("ok", 0), meta.get("errs", {})
        nf = errs.get("404", 0)
        if pages and ok == 0:
            out.append(("ok0", f"ALL SOURCES DOWN: slot {meta.get('slot')} pages={pages} ok=0 errors={errs}."))
        elif pages and nf / pages > NOT_FOUND_MAX:
            out.append(("404", f"Many 404s: slot {meta.get('slot')} pages={pages} ok={ok} 404={nf} ({100 * nf / pages:.0f}%, baseline about 5%)."))
    return out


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
    slots = list_slots(cfg, day)
    meta = slot_meta(cfg, day, slots[-1]) if slots else None
    alerts = evaluate(now, slots, meta)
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
    return 0


def time_since(t):
    return dt.datetime.now().timestamp() - t


if __name__ == "__main__":
    sys.exit(main())
