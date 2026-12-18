#!/usr/bin/env python3
"""Fetch order-book depth and trades per symbol from the JSON API and store the raw JSON, gzipped, in an object store.

Standard library only. All endpoints, key lists and credentials come from the environment.
Output is counts and timings only.
"""
import concurrent.futures as cf
import datetime as dt
import gzip
import hashlib
import hmac
import json
import os
import random
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
TABLE = re.compile(r"<table\b.*?</table>", re.I | re.S)
KEY_RE = re.compile(r"^[A-Za-z0-9_.-]{1,24}$")
CFG_OBJECT = "cfg/keys.json"
API = os.environ.get("SRC_API", "https://www.arabfinance.com/api/Feed/")
# kind a = order book depth, kind b = trades (JSON API; the old HTML pages return 404 since 2026-12-01)
ENDPOINT = {"a": ("getMarketDepthPerPrice", "isincode", "&count=1000"), "b": ("symboltrades", "symbolCode", "")}


# Extra public endpoints of the same site (mapped 2026-12-14): name -> (path under /api/, every N slots; 1 = every slot).
# Kept raw as records p="x" after the symbol pages; not counted in pages/ok. Static-ish data is fetched every 6th slot (30 min).
EXTRAS = {
    "egx_indices": ("Feed/egxindicesdetails", 1),
    "world_indices": ("International/getMajorIndexesChanges", 1),
    "metal_energy": ("International/getMetalAndEnergyChanges", 6),
    "gold": ("Home/Goldprice", 6),
    "commodities": ("Home/Commoditiesprice", 6),
    "fx_usd": ("Databank/currency-rates/latest?baseCurrency=usd", 6),
    "fx_egp": ("Databank/currency-rates/latest?baseCurrency=egp", 6),
    "policy_rate": ("Home/GetInterestrate", 6),
    "news_ar": ("Home/latestNews?lang=ar", 6),
    "news_en": ("Home/latestNews?lang=en", 6),
    "sectors": ("feed/getallsectornames", 6),
    "companies": ("Feed/getCompanyNameIsincodeRueter", 6),
    "calendar_today": ("News/GetCalendarByDate?date={today}", 6),
}


def extras_due(slot, mode):
    idx = (int(slot[:2]) * 60 + int(slot[2:])) // 5
    return [n for n, (_, every) in EXTRAS.items() if mode == "close" or idx % every == 0]


# ---------- planning ----------
def slot_of(now):
    m = now.hour * 60 + now.minute
    m -= m % 5
    return f"{m // 60:02d}{m % 60:02d}"


def plan(keys, prio, slot, mode, rotate=True):
    """Ordered list of (kind, key). Priority keys: both kinds every run. Other keys: with rotate, both kinds
    on alternating slots (each key every second slot, half of them per slot); without rotate, kind a every run
    and kind b on alternating slots. Close mode: everything."""
    idx = (int(slot[:2]) * 60 + int(slot[2:])) // 5
    pr = set(prio)
    first = [k for k in keys if k in pr]
    rest = [k for k in keys if k not in pr]
    if mode == "close":
        return [("a", k) for k in keys] + [("b", k) for k in keys]
    jobs = [("a", k) for k in first] + [("b", k) for k in first]
    if rotate:
        turn = [k for i, k in enumerate(rest) if (i + idx) % 2 == 0]
        return jobs + [("a", k) for k in turn] + [("b", k) for k in turn]
    return jobs + [("a", k) for k in rest] + [("b", k) for k in turn_half(rest, idx)]


def turn_half(rest, idx):
    return [k for i, k in enumerate(rest) if (i + idx) % 2 == 0]


# ---------- http ----------
def fetch(url, timeout=25, no_retry=(400, 401, 403, 404, 410)):
    last = 0
    for _ in (0, 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e.code
            if e.code in no_retry:
                break
        except Exception:
            last = 0
        time.sleep(0.4 + random.random() * 0.4)
    return last, ""


MW_BODY = {"b": ""}   # the market list body of this run: kept in the output file (daily open/high/low/close/vwap live in it)


def isin_map():
    """key (lower case, from Reuters code KEY.CA) -> ISIN, from the one-call market list."""
    status, body = fetch(API + "marketwatch", timeout=30)
    if status != 200:
        return status, {}
    MW_BODY["b"] = body
    j = json.loads(body)
    rows = j if isinstance(j, list) else next((v for v in j.values() if isinstance(v, list)), [])
    out = {}
    for x in rows:
        code = str(x.get("Reuters") or "").strip().upper()
        if code.endswith(".CA") and x.get("SYMBOL_CODE"):
            out[code[:-3].lower()] = x["SYMBOL_CODE"]
    return 200, out


def fetch_one(job, isins, jitter, deadline=None):
    kind, key = job
    if deadline is not None and time.time() > deadline:
        return {"p": kind, "k": key, "s": -1, "t": int(time.time()), "b": ""}
    time.sleep(random.random() * jitter)
    t = time.time()
    isin = isins.get(key.lower())
    if not isin:
        return {"p": kind, "k": key, "s": 404, "t": int(t), "b": ""}
    path, param, extra = ENDPOINT[kind]
    status, body = fetch(f"{API}{path}?{param}={urllib.parse.quote(isin, safe='')}{extra}")
    if status == 200:
        try:
            json.loads(body)
        except ValueError:
            status, body = 502, ""
    return {"p": kind, "k": key, "s": status, "t": int(t), "b": body if status == 200 else ""}


# ---------- object store (SigV4) ----------
def sign(method, path, query, headers, payload_hash, key_id, secret, amz_date, region="auto", service="s3"):
    date = amz_date[:8]
    names = sorted(headers)
    canon_headers = "".join(f"{n}:{headers[n].strip()}\n" for n in names)
    signed = ";".join(names)
    canonical = "\n".join([method, urllib.parse.quote(path, safe="/~"), query, canon_headers, signed, payload_hash])
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    k = ("AWS4" + secret).encode()
    for part in (date, region, service, "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={key_id}/{scope}, SignedHeaders={signed}, Signature={sig}"


def store_request(cfg, method, key, body=b"", query=""):
    base = cfg["endpoint"].rstrip("/")
    host = urllib.parse.urlparse(base).netloc
    path = f"/{cfg['bucket']}/{key}"
    amz = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ph = hashlib.sha256(body).hexdigest()
    headers = {"host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    auth = sign(method, path, query, headers, ph, cfg["key_id"], cfg["secret"], amz)
    req = urllib.request.Request(base + urllib.parse.quote(path, safe="/~") + (("?" + query) if query else ""), data=body if method == "PUT" else None,
                                 method=method,
                                 headers={"x-amz-content-sha256": ph, "x-amz-date": amz, "Authorization": auth})
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.status, r.read()


def load_keys(cfg):
    """Keys from the store object (refreshed daily by the owner side), else from the environment."""
    data = None
    try:
        st, raw = store_request(cfg, "GET", CFG_OBJECT)
        if st == 200:
            data = json.loads(raw.decode("utf-8"))
    except Exception:
        data = None
    if not data:
        env = [k.strip() for k in os.environ.get("SRC_KEYS", "").split(",") if k.strip()]
        data = {"all": env, "prio": []}
    keys = [k for k in data.get("all", []) if KEY_RE.match(k)]
    prio = [k for k in data.get("prio", []) if KEY_RE.match(k)]
    return keys, prio


# ---------- daily per-company pages (switch AF_DAILY=1, close mode only; default off) ----------
# page -> {path under /api/ with {id}, id kind (reuter = key upper case, isin = marketwatch ISIN), cadence (daily | thu),
# tail = keep rows newer than N days by a date key (the first run with AF_DAILY_FULL=1 keeps all rows),
# drop = keys removed from every kept row}. The code below knows nothing about the pages: add a page by adding a row.
DAILY_PAGES = {
    "disclosures": {"path": "News/CompanyProfileDisclosures?companyreuter={id}", "id": "reuter", "every": "daily",
                    "tail": {"key": "DATE_STAMP", "fmt": "iso", "days": 30}, "drop": ("CONTENT", "ARB_CONTENT")},
    "insider": {"path": "News/CompanyProfileInternalTrade?companyreuter={id}", "id": "reuter", "every": "daily",
                "tail": {"key": "date", "fmt": "dmy", "days": 60}},
    "treasury": {"path": "News/CompanyProfileTreasury?companyreuter={id}", "id": "reuter", "every": "daily"},
    "dividend": {"path": "News/CompanyProfileDividend?companyreuter={id}", "id": "reuter", "every": "daily"},
    "news": {"path": "News/GetCompanyNews?CompanyReuter={id}&lang=en", "id": "reuter", "every": "daily"},
    "info": {"path": "News/GetCompanyInfo?CompanyReuter={id}&lang=en", "id": "reuter", "every": "thu"},
    "holders": {"path": "News/GetSharholdersInfo?CompanyReuter={id}&lang=en", "id": "reuter", "every": "thu"},
    "board": {"path": "News/GetBoardMembersInfo?CompanyReuter={id}&lang=en", "id": "reuter", "every": "thu"},
    "statistics": {"path": "Feed/getSymbolStatistics?symbolCode={id}", "id": "isin", "every": "thu"},
}
DAILY_CAP = 2_000_000       # bytes of one record body after trimming; larger = stored as s=413 with no body
DAILY_STOP = 3              # stop the daily pass after this many answers 429 or 403
DAILY_NO_RETRY = (400, 401, 403, 404, 410, 429)


def _day_of(text, fmt):
    try:
        return dt.datetime.strptime(str(text)[:10], "%d/%m/%Y" if fmt == "dmy" else "%Y-%m-%d").date()
    except ValueError:
        return None


def trim_body(body, spec, day, full=False):
    """Validate the JSON body and apply the page's keep rule; returns text. A row whose date cannot be read is kept."""
    data = json.loads(body)
    tail, drop = spec.get("tail"), spec.get("drop", ())
    if not tail and not drop:
        return body
    cutoff = None if (full or not tail) else day - dt.timedelta(days=tail["days"])

    def rows(lst):
        out = []
        for x in lst:
            if not isinstance(x, dict):
                out.append(x)
                continue
            if cutoff is not None:
                d = _day_of(x.get(tail["key"]), tail["fmt"])
                if d is not None and d < cutoff:
                    continue
            out.append({k: v for k, v in x.items() if k not in drop})
        return out

    if isinstance(data, list):
        data = rows(data)
    elif isinstance(data, dict):
        data = {k: rows(v) if isinstance(v, list) else v for k, v in data.items()}
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"))


def daily_jobs(keys, isins, day):
    """(jobs, dead): jobs = [(page, key)] for today's cadence; dead = keys with no marketwatch row (skipped, like depth/trades 404)."""
    thu = day.weekday() == 3
    live = [k for k in keys if isins.get(k.lower())]
    pages = [p for p, s in DAILY_PAGES.items() if s["every"] == "daily" or thu]
    return [(p, k) for p in pages for k in live], len(keys) - len(live)


class Guard:
    """Counts answers 429/403 of the daily pass; stopped once the limit is reached."""
    def __init__(self, limit):
        self.limit, self.hits, self.lock = limit, 0, threading.Lock()

    def hit(self):
        with self.lock:
            self.hits += 1

    @property
    def stopped(self):
        return self.hits >= self.limit


def daily_one(job, ctx):
    page, key = job
    if ctx["guard"].stopped or time.time() > ctx["deadline"]:
        return {"p": "d", "k": f"{page}:{key.upper()}", "s": -1, "t": int(time.time()), "b": ""}
    time.sleep(random.random() * 0.1)
    spec = DAILY_PAGES[page]
    ident = ctx["isins"][key.lower()] if spec["id"] == "isin" else key.upper()
    t = time.time()
    st, body = fetch(ctx["root"] + spec["path"].replace("{id}", urllib.parse.quote(ident, safe="")), timeout=40, no_retry=DAILY_NO_RETRY)
    if st in (429, 403):
        ctx["guard"].hit()
    if st == 200:
        try:
            body = trim_body(body, spec, ctx["day"], ctx["full"])
            if len(body.encode("utf-8")) > DAILY_CAP:
                st, body = 413, ""
        except Exception:
            st, body = 502, ""
    return {"p": "d", "k": f"{page}:{key.upper()}", "s": st, "t": int(t), "b": body if st == 200 else ""}


def run_daily(cfg, keys, isins, day_text, root, workers):
    """Fetch the per-company pages and store raw/<day>/daily.jsonl.gz. Never raises into the caller's exit code."""
    t0 = time.time()
    day = dt.datetime.strptime(day_text, "%Y%m%d").date()
    full = os.environ.get("AF_DAILY_FULL", "0") == "1"
    if not isins:
        print("daily: skipped, no market list")
        return
    jobs, dead = daily_jobs(keys, isins, day)
    guard = Guard(max(1, int(os.environ.get("AF_DAILY_STOP", DAILY_STOP))))
    ctx = {"guard": guard, "deadline": t0 + float(os.environ.get("AF_DAILY_BUDGET", "600")), "isins": isins,
           "root": root, "day": day, "full": full}
    with cf.ThreadPoolExecutor(workers) as ex:
        recs = list(ex.map(lambda j: daily_one(j, ctx), jobs))
    done = [r for r in recs if r["s"] != -1]
    skipped = len(recs) - len(done)
    errs = {}
    for r in done:
        if r["s"] != 200:
            errs[str(r["s"])] = errs.get(str(r["s"]), 0) + 1
    ok = sum(1 for r in done if r["s"] == 200)
    meta = {"v": 1, "slot": "close", "mode": "daily", "t0": int(t0), "pages": len(done), "ok": ok, "errs": errs, "skipped": skipped,
            "fmt": "json", "down": ok == 0, "secs": round(time.time() - t0, 1), "dead": dead, "stopped": guard.stopped,
            "thu": day.weekday() == 3, "full": full}
    raw = gzip.compress("\n".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in [meta] + done).encode("utf-8"), 6, mtime=0)
    stored = False
    for attempt in range(3):
        try:
            stored = store_request(cfg, "PUT", f"raw/{day_text}/daily.jsonl.gz", raw)[0] in (200, 201)
            if stored:
                break
        except Exception:
            time.sleep(1 + attempt)
    print(f"daily: pages={len(done)} ok={ok} skipped={skipped} dead={dead} errors={errs} stopped={guard.stopped} "
          f"bytes={len(raw)} secs={meta['secs']} stored={stored}")
    if guard.stopped:
        print(f"::warning::daily pass stopped after {guard.hits} answers 429/403")


# ---------- run ----------
def main():
    t0 = time.time()
    need = ["S3_ENDPOINT", "S3_BUCKET", "S3_KEY_ID", "S3_SECRET"]
    if any(not os.environ.get(n) for n in need):
        print("missing configuration")
        return 2
    cfg = {"endpoint": os.environ["S3_ENDPOINT"], "bucket": os.environ["S3_BUCKET"],
           "key_id": os.environ["S3_KEY_ID"], "secret": os.environ["S3_SECRET"]}
    mode = "close" if os.environ.get("MODE") == "close" else "tick"
    now = dt.datetime.now(dt.timezone.utc)
    slot = os.environ.get("SLOT", "")
    if not re.fullmatch(r"\d{4}", slot):
        slot = slot_of(now)
    day = os.environ.get("DAY", "")
    if not re.fullmatch(r"\d{8}", day):
        day = f"{now:%Y%m%d}"
    keys, prio = load_keys(cfg)
    mw_status, isins = isin_map()
    if mw_status != 200 or not isins:
        print(f"::error::ALL SOURCES DOWN: marketwatch http={mw_status}")
        isins = {}
    if not keys:
        print("no keys")
        return 2
    jobs = plan(keys, prio, slot, mode, rotate=os.environ.get("SYNC_ROTATE", "1") != "0")
    workers = max(1, min(10, int(os.environ.get("SYNC_WORKERS", "8"))))
    budget = float(os.environ.get("SYNC_BUDGET", "100"))
    deadline = time.time() + budget if mode != "close" else None
    with cf.ThreadPoolExecutor(workers) as ex:
        recs = list(ex.map(lambda j: fetch_one(j, isins, 0.1, deadline), jobs))
    done = [r for r in recs if r["s"] != -1]
    skipped = len(recs) - len(done)
    recs = done
    ok = sum(1 for r in recs if r["s"] == 200)
    errs = {}
    for r in recs:
        if r["s"] != 200:
            errs[str(r["s"])] = errs.get(str(r["s"]), 0) + 1
    fetch_secs = round(time.time() - t0, 1)
    meta = {"v": 1, "slot": slot, "mode": mode, "t0": int(t0), "pages": len(recs), "ok": ok, "errs": errs, "skipped": skipped, "fmt": "json", "down": ok == 0, "secs": fetch_secs}
    extra = [{"p": "m", "k": "*", "s": 200, "t": int(t0), "b": MW_BODY["b"]}] if MW_BODY["b"] else []   # not counted in pages/ok
    root = API.rsplit("Feed/", 1)[0] if API.endswith("Feed/") else "https://www.arabfinance.com/api/"
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=2))).strftime("%Y-%m-%d")
    for name in extras_due(slot, mode):
        path = EXTRAS[name][0].replace("{today}", today)
        try:
            st, body = fetch(root + path, timeout=20)
            if st == 200:
                json.loads(body)
        except Exception:
            st, body = 502, ""
        extra.append({"p": "x", "k": name, "s": st, "t": int(time.time()), "b": body if st == 200 else ""})
    lines = [json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in [meta] + recs + extra]
    raw = gzip.compress("\n".join(lines).encode("utf-8"), 6, mtime=0)
    name = "close" if mode == "close" else slot
    key = f"raw/{day}/{name}.jsonl.gz"
    stored = False
    for attempt in range(3):
        try:
            stored = store_request(cfg, "PUT", key, raw)[0] in (200, 201)
            if stored:
                break
        except Exception:
            time.sleep(1 + attempt)
    print(f"pages={len(recs)} ok={ok} skipped={skipped} errors={errs} bytes={len(raw)} fetch_s={fetch_secs} "
          f"total_s={round(time.time() - t0, 1)} stored={stored}")
    if stored:   # status survives the PC draining raw/ (the watcher reads this, not the slot list)
        try:
            store_request(cfg, "PUT", "status/last.json", json.dumps(meta).encode())
        except Exception:
            pass
    if mode == "close" and stored and os.environ.get("AF_DAILY", "0") == "1":   # after the close file; never changes the result
        try:
            run_daily(cfg, keys, isins, day, root, workers)
        except Exception as e:
            print(f"::warning::daily pass failed: {type(e).__name__}")
    if ok == 0:
        print(f"::error::ALL SOURCES DOWN slot={slot}: pages={len(recs)} ok=0 errors={errs}")
    return 0 if stored and ok >= 0.7 * len(recs) else 1


if __name__ == "__main__":
    sys.exit(main())
