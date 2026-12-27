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


# Extra public endpoints of the same site (mapped 2026-12-14): name -> (path under /api/, every N slots; 1 = every slot, 0 = the close run only).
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
    # News pages of the same site (2026-12-23), after the rows above so a slow answer never delays them. The site's own pages send the language as a
    # boolean (true = Arabic, false = English; RankedNews calls it isarabic). The "lang=en" of news_en above is no language to the site: it answers the
    # Arabic stream again, so the English latest feed is latest_en. Ranked and trending carry the same articles as the latest feed plus a rank / most-read order.
    "latest_en": ("Home/latestNews?lang=false&num=10", 6),
    "ranked_ar": ("Home/RankedNews?isarabic=true&num=10", 6),
    "ranked_en": ("Home/RankedNews?isarabic=false&num=10", 6),
    "trending_ar": ("Home/TrendingNews?lang=true&take=10", 6),
    "trending_en": ("Home/TrendingNews?lang=false&take=10", 6),
}
# NewsByCategory, page 1, 12 articles (what the site's own category page asks), in both languages: newscat_<category id>_<ar|en>.
# The ids are the site's own category list (1 Macroeconomy, 2 Finance & Banking, 3 Real Estate & Tourism, 4 Health & Education, 5 Technology & Telecom,
# 6 Energy, 7 Automotive & Transportation, 8 Industries, 9 Retail & Consumables, 11 Financial Markets, 12 Startups); there is no 10.
NEWS_CATEGORIES = (1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12)
EXTRAS.update({f"newscat_{c}_{lang}": (f"Home/NewsByCategory?lang={flag}&categoryId={c}&page=1&take=12", 6)
               for lang, flag in (("ar", "true"), ("en", "false")) for c in NEWS_CATEGORIES})
# Foreign / Arab / Egyptian x individuals / institutions: buy, sell, net, turnover of the LAST session only, with the site's own Update_Date. One answer a day,
# so a run that is missed loses that session: close run only (every = 0), when the figure is final.
EXTRAS["investors"] = ("Feed/getAllInvestors", 0)
# The block deals of the session (ISIN, ticket number, price, volume, value, the site's own deal time). Read once on 2026-12-23 11:01: 41 deals, all of that day, []
# before the open. One answer a day at the close, when the day's list is complete; the PC importer keys it by the site's ticket number (af_extras.py).
EXTRAS["block_trades"] = ("Feed/getBlockTrades", 0)


def extras_due(slot, mode):
    idx = (int(slot[:2]) * 60 + int(slot[2:])) // 5
    return [n for n, (_, every) in EXTRAS.items() if mode == "close" or (every and idx % every == 0)]


EXTRA_WORKERS = 4        # the due extra pages are asked 4 at a time (27 news pages one by one would delay the slot file and the hot loop at :00 and :30)
REFUSED = (401, 403, 429)    # the source saying no: no further extra page is asked in that run
EXTRA_RETRY_WAIT = 30        # seconds before the one repeat of a failed close-only page
PENDING_OBJECT = "status/extras_pending.json"   # {page name: day whose figures were not read}; the next run reads it


def fetch_extras(root, names, today, workers=EXTRA_WORKERS, guard=None):
    """The p="x" records of the due extra pages, at most `workers` requests at a time. The records come back in the order of `names`
    (the order of the slot file does not change); a page that fails, is not JSON or times out is recorded with its status (502 for the last two) and no body.
    The first answer 401/403/429 stops the pass (requests already in flight finish); a page that was not asked has no record.
    The close-only pages are asked first: they serve one session only. block_trades leads them: it can be read on its own day only, while a refused or
    failed investors page is still asked until the next session ends."""
    guard = guard or Guard(1)

    def one(name):
        if guard.stopped:
            return None
        path = EXTRAS[name][0].replace("{today}", today)
        try:
            st, body = fetch(root + path, timeout=20, no_retry=DAILY_NO_RETRY)
            if st in REFUSED:
                guard.hit()
            if st == 200:
                json.loads(body)
        except Exception:
            st, body = 502, ""
        return {"p": "x", "k": name, "s": st, "t": int(time.time()), "b": body if st == 200 else ""}
    if not names:
        return []
    order = sorted(names, key=lambda n: (EXTRAS[n][1] != 0, n != "block_trades"))
    with cf.ThreadPoolExecutor(max(1, min(workers, len(names)))) as ex:
        got = dict(zip(order, ex.map(one, order)))
    return [got[n] for n in names if got[n]]


NEWS_PREFIXES = ("news_", "newscat_", "latest_", "ranked_", "trending_")
ALERT_OBJECT = "status/extras_alert.json"   # the last run whose extra pages were refused or missed at the close; watch.py sends it


def switched_off(text):
    """Extra pages turned off by EXTRAS_OFF (default: none): comma-separated page names, or `news` for every news page."""
    off = set()
    for word in (w.strip() for w in text.split(",")):
        if not word:
            continue
        hit = [n for n in EXTRAS if n == word or (word == "news" and n.startswith(NEWS_PREFIXES))]
        if not hit:
            print(f"::warning::EXTRAS_OFF: unknown page '{word}', nothing switched off for it")
        off.update(hit)
    return off


def close_only(names):
    return [n for n in names if EXTRAS[n][1] == 0]


def next_session(day):
    """The trading day after `day` (YYYYMMDD): Sunday to Thursday. Holidays are not known here."""
    d = dt.datetime.strptime(day, "%Y%m%d").date() + dt.timedelta(days=1)
    while d.weekday() in (4, 5):
        d += dt.timedelta(days=1)
    return f"{d:%Y%m%d}"


def expired(missed, day):
    """True when `day` is past the next session after `missed` (by the weekday rule, which knows no holidays)."""
    try:
        return day > next_session(missed)
    except ValueError:
        return True


def held_day(rec):
    """The session (YYYYMMDD) a page answer says it holds (its Update_Date); "" when it says none."""
    try:
        held = str(json.loads(rec["b"])["Update_Date"])[:10].replace("-", "")
    except Exception:
        return ""
    return held if re.fullmatch(r"\d{8}", held) else ""


INVESTORS_FINAL = "14:29"    # the page's own stamp (Cairo) from which the session's figures are final (2026-12-24: 14:15 at 14:40, 14:29:59 later)
INVESTORS_READS = 3          # further reads of a page that is not there yet, INVESTORS_WAIT seconds apart (12 minutes in all)
INVESTORS_WAIT = 240
# The final answer goes to its own object: the computer imports a file name once, so rewriting close.jsonl.gz would be ignored. A hot-style
# name (h + digits, never a slot) is imported for its extra pages and never counts towards the day's session files.
INVESTORS_OBJECT = "h9999"


def not_final(rec, day):
    """The stamp of an investors answer that is not yet `day`'s final figures ("none" when there is no answer or stamp); "" when it is,
    or when the page already holds a later day."""
    held = held_day(rec) if rec and rec["s"] == 200 else ""
    if held > day:
        return ""
    stamp = str(json.loads(rec["b"])["Update_Date"]) if held else ""
    return "" if held == day and stamp[11:16] >= INVESTORS_FINAL else stamp or "none"


def final_investors(root, best, today, day, guard):
    """Read the investors page again, slowly, until its stamp is final. `best` is the 200 record of the close file; returns the newest 200 one."""
    for _ in range(INVESTORS_READS):
        if not not_final(best, day) or guard.stopped:
            break
        time.sleep(INVESTORS_WAIT)
        for r in fetch_extras(root, ["investors"], today, guard=guard):
            if r["s"] == 200:
                best = r
        print(f"investors: read again, page stamp {not_final(best, day) or 'final'}")
    return best


def store_final_investors(cfg, rec, day):
    meta = {"v": 1, "slot": INVESTORS_OBJECT[1:], "mode": "investors", "t0": int(time.time()), "pages": 0, "ok": 0, "errs": {}}
    raw = gzip.compress("\n".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in (meta, rec)).encode("utf-8"), 6, mtime=0)
    for attempt in range(3):
        try:
            if store_request(cfg, "PUT", f"raw/{day}/{INVESTORS_OBJECT}.jsonl.gz", raw)[0] in (200, 201):
                return True
        except Exception:
            time.sleep(1 + attempt)
    return False


def load_pending(cfg, day):
    """(the file as read, the pages still to ask). The block-trade list holds the current session only, so an older one is reported and dropped;
    investors stay until next_pending has read them or given them up."""
    try:
        data = dict(json.loads(store_request(cfg, "GET", PENDING_OBJECT)[1].decode("utf-8")))
        pending = {n: str(d) for n, d in data.items() if n in EXTRAS and EXTRAS[n][1] == 0 and re.fullmatch(r"\d{8}", str(d))}
    except urllib.error.HTTPError as e:
        if e.code != 404:
            print(f"::warning::pending extras unreadable: http={e.code}")
        return {}, {}
    except Exception as e:
        print(f"::warning::pending extras unreadable: {type(e).__name__}")
        return {}, {}
    if pending.get("block_trades", day) != day:
        print(f"::warning::block_trades of {pending.pop('block_trades')} are lost: the site lists the current session only")
    return data, pending


def extras_with_retry(root, names, today, guard):
    """fetch_extras, then one later repeat of the close-only pages that did not answer 200, unless the source has refused."""
    recs = fetch_extras(root, names, today, guard=guard)
    ok = {r["k"] for r in recs if r["s"] == 200}
    failed = [n for n in close_only(names) if n not in ok]
    if not failed or guard.stopped:
        return recs
    time.sleep(EXTRA_RETRY_WAIT)
    merged = {r["k"]: r for r in recs}
    merged.update({r["k"]: r for r in fetch_extras(root, failed, today, guard=guard)})
    return [merged[n] for n in names if n in merged]


def next_pending(pending, asked, recs, day, mode):
    """The pending list after this run. A page that failed waits for the next run (a close run that fails stores its own day, the newest session); a later
    answer that no longer holds the missed day is reported. An answer whose Update_Date is older than the wanted session is not that session: it waits too.
    Past the next session (expired) a page is asked one last time, because a holiday may have left the missed day on it, and then dropped with a warning."""
    out = dict(pending)
    answers = {r["k"]: r for r in recs if r["s"] == 200}
    for name in close_only(asked):
        missed = out.pop(name, None)
        rec = answers.get(name)
        want = day if mode == "close" else missed
        held = held_day(rec) if rec else ""
        if rec is None or (held and want and held < want):
            if mode != "close" and missed and expired(missed, day):
                print(f"::warning::{name} of {missed} are lost: not read by the end of the next session, asked one last time")
                continue
            if mode == "close" and missed and missed != day and held != missed:
                print(f"::warning::{name} of {missed} are lost: a newer session has closed")
                missed = None
            elif mode == "close" and held == missed:
                missed = None                       # the older missed session was read just now; today's is still to come
            why = f"the page still holds {held}" if held else "no answer"
            print(f"::warning::{name} of {want or day} not read ({why}); the next run asks again")
            out[name] = want or day
        elif missed and missed != day and held != missed:
            print(f"::warning::{name} of {missed} are lost: the page now holds another session")
    return out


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
REFUSAL = {}      # {"first": {code, page}}: the first refusal the source gave this run (every request to it goes through fetch)


def fetch(url, timeout=25, no_retry=(400, 401, 403, 404, 410)):
    last = 0
    for _ in (0, 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e.code
            if e.code in REFUSED:      # the source saying no is never asked again for the same page
                REFUSAL.setdefault("first", {"code": e.code, "page": urllib.parse.urlparse(url).path.rsplit("/api/", 1)[-1]})
                break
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
# The site sometimes answers 200 with an empty disclosures list for a company that has history (50, 54 and 73 symbols on 2026-12-20, 21 and 22; 49 of the 73 had
# rows a day or two earlier), and a day's new items are lost when that happens. At the end of the same run each such answer is asked ONCE more, in one pass.
DISC_RETRY_CAP = 150        # most repeat requests in one run (one per empty answer, never a second round)
# The calendar window af_calendar.py reads (days back, days ahead): the days-count call per month, then one call per day that has events.
# The laptop skips af_calendar whenever the cloud daily file is loaded, so the cloud asks for it once a day and the importer stores it (af_company_pages).
CAL_BACK, CAL_AHEAD, CAL_DAY_CAP, CAL_PAUSE = 3, 30, 45, 1.0     # at most 45 day calls; 1 s between calls, like af_calendar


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
            if page == "disclosures" and site_empty(body):     # the site's own answer, judged before the keep rule trims it
                ctx["empty"].append(key.upper())
            body = trim_body(body, spec, ctx["day"], ctx["full"])
            if len(body.encode("utf-8")) > DAILY_CAP:
                st, body = 413, ""
        except Exception:
            st, body = 502, ""
    return {"p": "d", "k": f"{page}:{key.upper()}", "s": st, "t": int(t), "b": body if st == 200 else ""}


def rows_in(data):
    """Records in a page answer: a list is its length, an object is the length of its lists (the disclosures sections)."""
    if isinstance(data, list):
        return len(data)
    if isinstance(data, dict):
        return sum(len(v) for v in data.values() if isinstance(v, list))
    return 0


def site_empty(body):
    """True when a 200 answer holds no record (an empty object or list, or sections that are all empty). A long body cannot be empty."""
    if len(body) > 4000:
        return False
    try:
        return rows_in(json.loads(body)) == 0
    except ValueError:
        return False


def retry_empty_disclosures(recs, ctx, ex):
    """One more request, in one pass, for each disclosures answer that came back 200 and empty (at most DISC_RETRY_CAP). A retry that returns
    rows replaces the first answer in recs; one that does not leaves it. Returns the counts that go into the run record."""
    empties = sorted(set(ctx["empty"]))
    out = {"disc_empty": len(empties), "disc_retry": 0, "disc_filled": 0, "disc_still_empty": len(empties)}
    if not empties or ctx["guard"].stopped or time.time() > ctx["deadline"]:
        return out
    where = {r["k"]: i for i, r in enumerate(recs)}
    ctx["empty"] = []        # the repeat records what is still empty
    again = list(ex.map(lambda k: daily_one(("disclosures", k), ctx), empties[:DISC_RETRY_CAP]))
    still = set(ctx["empty"])
    out["disc_retry"] = sum(1 for r in again if r["s"] != -1)
    for r in again:
        if r["s"] == 200 and r["k"].split(":", 1)[1] not in still and r["k"] in where:
            recs[where[r["k"]]] = r
            out["disc_filled"] += 1
    out["disc_still_empty"] = len(empties) - out["disc_filled"]
    return out


def calendar_records(root, day, ctx):
    """Records p="d" of the calendar window [day - CAL_BACK, day + CAL_AHEAD]: calendar_days:<YYYY-MM> (the days-count answer of each month of the window)
    and calendar:<YYYY-MM-DD> (the events of each day that has some, at most CAL_DAY_CAP). Stops at the first 403/429, when the guard has stopped or after the deadline.
    Returns (records, calls). The importer (af_company_pages) already stores these through af_calendar.parse_events."""
    first, last = day - dt.timedelta(days=CAL_BACK), day + dt.timedelta(days=CAL_AHEAD)
    recs, calls, stop, unasked = [], [0], [False], [0]

    def one(kind, key, path):
        if stop[0] or ctx["guard"].stopped or time.time() > ctx["deadline"]:
            unasked[0] += 1
            return None
        if calls[0]:
            time.sleep(CAL_PAUSE)
        calls[0] += 1
        t = int(time.time())
        st, body = fetch(root + path, timeout=30, no_retry=DAILY_NO_RETRY)
        if st in (429, 403):
            ctx["guard"].hit()
            stop[0] = True        # the first refusal ends the calendar pass, like af_calendar.py
        if st == 200:
            try:
                json.loads(body)
            except ValueError:
                st, body = 502, ""
        recs.append({"p": "d", "k": f"{kind}:{key}", "s": st, "t": t, "b": body if st == 200 else ""})
        return json.loads(body) if st == 200 else None

    days, y, m = [], first.year, first.month
    while (y, m) <= (last.year, last.month):
        body = one("calendar_days", f"{y}-{m:02d}", f"News/GetCalendarDaysCount?year={y}&month={m}")
        for x in body if isinstance(body, list) else []:
            try:
                d = dt.datetime.strptime(str(x["day"]), "%d-%m-%Y").date()
                if int(x.get("numOfNews") or 0) > 0 and first <= d <= last:
                    days.append(d)
            except (TypeError, ValueError, KeyError, AttributeError):
                continue
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    for d in sorted(days)[:CAL_DAY_CAP]:
        one("calendar", d.isoformat(), f"News/GetCalendarByDate?date={d.isoformat()}")
    failed, over = sum(1 for r in recs if r["s"] != 200), max(0, len(days) - CAL_DAY_CAP)
    if failed or unasked[0] or over:       # the PC skips its own calendar pull when the daily file exists: a gap here must be said
        print(f"::warning::calendar incomplete: failed={failed} not_asked={unasked[0]} over_cap={over}")
    return recs, calls[0]


def run_daily(cfg, keys, isins, day_text, root, workers):
    """Fetch the per-company pages and store raw/<day>/daily.jsonl.gz. Never raises into the caller's exit code."""
    t0 = time.time()
    day = dt.datetime.strptime(day_text, "%Y%m%d").date()
    full = os.environ.get("AF_DAILY_FULL", "0") == "1"
    if not isins:
        print("::warning::daily pass skipped, no market list: no company pages, disclosures or calendar")
        return
    jobs, dead = daily_jobs(keys, isins, day)
    guard = Guard(max(1, int(os.environ.get("AF_DAILY_STOP", DAILY_STOP))))
    ctx = {"guard": guard, "deadline": t0 + float(os.environ.get("AF_DAILY_BUDGET", "600")), "isins": isins,
           "root": root, "day": day, "full": full, "empty": []}
    with cf.ThreadPoolExecutor(workers) as ex:
        recs = list(ex.map(lambda j: daily_one(j, ctx), jobs))
        retry = retry_empty_disclosures(recs, ctx, ex)       # one more request for each disclosures answer that came back empty
    done = [r for r in recs if r["s"] != -1]
    skipped = len(recs) - len(done)
    errs = {}
    for r in done:
        if r["s"] != 200:
            errs[str(r["s"])] = errs.get(str(r["s"]), 0) + 1
    ok = sum(1 for r in done if r["s"] == 200)
    cal, cal_calls = calendar_records(root, day, ctx)          # after the company pages; pages / ok / errs above count the company pages only
    meta = {"v": 1, "slot": "close", "mode": "daily", "t0": int(t0), "pages": len(done), "ok": ok, "errs": errs, "skipped": skipped,
            "fmt": "json", "down": ok == 0, "secs": round(time.time() - t0, 1), "dead": dead, "stopped": guard.stopped,
            "thu": day.weekday() == 3, "full": full, **retry, "cal_calls": cal_calls, "cal_ok": sum(1 for r in cal if r["s"] == 200)}
    raw = gzip.compress("\n".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in [meta] + done + cal).encode("utf-8"), 6, mtime=0)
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
    print(f"daily: disclosures empty={retry['disc_empty']} retried={retry['disc_retry']} filled={retry['disc_filled']} still_empty={retry['disc_still_empty']}; "
          f"calendar calls={cal_calls} ok={meta['cal_ok']}")
    disc_bad = sum(1 for r in recs if r["k"].startswith("disclosures:") and r["s"] != 200)
    if disc_bad or retry["disc_still_empty"]:
        print(f"::warning::disclosures incomplete: failed_or_not_asked={disc_bad} still_empty={retry['disc_still_empty']}")
    if not stored:
        print("::warning::daily file not stored")
    if guard.stopped:
        print(f"::warning::daily pass stopped after {guard.hits} answers 429/403")


# ---------- traded instruments outside the key list ----------
ALWAYS_KEYS = ("EGX30ETF", "KASABF", "GTWL_r1", "CCAP_r2", "RUBX_r2")   # traded on 2026-12-27 and not in cfg/keys.json


def mw_rows(body):
    """Rows of the market list; [] when the body cannot be read."""
    try:
        j = json.loads(body)
        return [x for x in (j if isinstance(j, list) else next((v for v in j.values() if isinstance(v, list)), [])) if isinstance(x, dict)]
    except (ValueError, AttributeError):
        return []


def number(v):
    try:
        return float(v or 0)
    except (TypeError, ValueError):
        return 0.0


def missing_keys(keys, body):
    """ALWAYS_KEYS the market list still has, and every traded .CA instrument, that the key list does not hold."""
    have = {k.lower() for k in keys}
    always = {k.lower() for k in ALWAYS_KEYS}
    out = []
    for x in mw_rows(body):
        code = str(x.get("Reuters") or "").strip()
        key = code[:-3]
        if not code.upper().endswith(".CA") or key.lower() in have or not KEY_RE.match(key) or not x.get("SYMBOL_CODE"):
            continue
        if key.lower() in always or number(x.get("TOTAL_TRADES")) > 0:
            have.add(key.lower())
            out.append(key)
    return out


# ---------- tape record: what was held today, and where the tape is short ----------
# The trades endpoint returns the last HOT_WINDOW trades only. This object carries, between runs, the newest tickets of each key (to test
# overlap with the previous pull) and the number of distinct trades held per second (to compare with the market list's TOTAL_TRADES).
TAPE_OBJECT = "status/tape.json.gz"
TAPE_SEEN = 200      # newest tickets kept per key
BUSY_N = 30          # keys polled most often in the opening minutes: the busiest of the previous day in the record


def tape_new(day, busy=()):
    return {"day": day, "busy": list(busy), "k": {}, "gaps": {}, "short": {}}


def tape_load(cfg, day):
    """The record of `day`; None when it cannot be read (then nothing is reported and nothing is overwritten)."""
    try:
        data = json.loads(gzip.decompress(store_request(cfg, "GET", TAPE_OBJECT)[1]))
        if data["day"] == day:
            return data
        held = {k: sum(v["h"].values()) for k, v in data["k"].items()}
        return tape_new(day, sorted(held, key=held.get, reverse=True)[:BUSY_N])
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return tape_new(day)
        print(f"::warning::tape record unreadable: http={e.code}")
    except Exception as e:
        print(f"::warning::tape record unreadable: {type(e).__name__}")
    return None


def tape_add(tape, key, rows, day, slot):
    """Add one trades answer. True when a full page shares no ticket with the previous pull of the key and is not an older snapshot:
    trades may have passed between the two (not proof: exactly HOT_WINDOW new trades look the same)."""
    date = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    rows = [x for x in rows if str(x.get("EXEC_TIME"))[:10] == date]
    st = tape["k"].setdefault(key, {"seen": [], "top": "", "h": {}})
    if not rows:
        return False
    seen = set(st["seen"])
    times = [str(x["EXEC_TIME"])[11:19] for x in rows]
    gap = len(rows) >= HOT_WINDOW and bool(seen) and min(times) >= st["top"] and not any(str(x["TICKET_NUMBER"]) in seen for x in rows)
    for x, sec in zip(rows, times):
        ticket = str(x["TICKET_NUMBER"])
        if ticket not in seen:
            seen.add(ticket)
            st["h"][sec] = st["h"].get(sec, 0) + 1
    st["seen"] = sorted(seen)[-TAPE_SEEN:]
    st["top"] = max(st["top"], max(times))
    if gap:
        slots = tape["gaps"].setdefault(key, [])
        if slot not in slots:
            slots.append(slot)
    return gap


def tape_report(tape, body, day, slot, pulled):
    """(cov_pct, no_pull codes). cov_pct: trades held up to each instrument's LAST_TRADE_DATE over TOTAL_TRADES, all traded instruments.
    A key pulled in this run (after the market list was read) that holds fewer is marked short in the record: that gap is proven."""
    date = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    by_key = {k.lower(): k for k in tape["k"]}
    held_all = total_all = 0
    no_pull = []
    for x in mw_rows(body):
        total, last = number(x.get("TOTAL_TRADES")), str(x.get("LAST_TRADE_DATE") or "")
        if total <= 0 or last[:10] != date:
            continue
        code = str(x.get("Reuters") or "").strip()
        key = by_key.get(code[:-3].lower() if code.upper().endswith(".CA") else code.lower())
        total_all += total
        if key is None:
            no_pull.append(code)
            continue
        held = sum(n for sec, n in tape["k"][key]["h"].items() if sec <= last[11:19])
        held_all += min(held, total)
        if key in pulled:
            if held < total:
                tape["short"][key] = [tape["short"].get(key, [slot])[0], held, int(total)]   # first slot seen short, latest counts
            else:
                tape["short"].pop(key, None)
    return (round(100 * held_all / total_all, 1) if total_all else None), sorted(no_pull)


def tape_save(cfg, tape, slot):
    """The record and the day's gap list (status/gaps_<day>.json, kept after raw/ is drained). Never fails the run."""
    try:
        store_request(cfg, "PUT", TAPE_OBJECT, gzip.compress(json.dumps(tape, separators=(",", ":")).encode(), 6, mtime=0))
        store_request(cfg, "PUT", f"status/gaps_{tape['day']}.json", json.dumps(
            {"day": tape["day"], "slot": slot, "no_overlap": tape["gaps"], "short": tape["short"]}, separators=(",", ":")).encode())
    except Exception as e:
        print(f"::warning::tape record not saved: {type(e).__name__}")


# ---------- fall back after a refusal ----------
# The first 401/403/429 of a day is stored here; for the rest of that day the hot loop runs as before the opening-minutes rule
# (rate rule only, ends at 285 s). watch.py sends the object by Telegram.
REFUSED_OBJECT = "status/refused.json"


def refusal_state(cfg, day, slot):
    """(the record of the day's first refusal or None, fall back). Stores this run's refusal when the day has none yet.
    A record that cannot be read falls back too. Never fails the run."""
    unreadable = False
    try:
        data = json.loads(store_request(cfg, "GET", REFUSED_OBJECT)[1])
        if data["day"] == day:
            return data, True
    except urllib.error.HTTPError as e:
        unreadable = e.code != 404
    except Exception:
        unreadable = True
    if unreadable:
        print("::warning::refusal record unreadable: falling back")
    if not REFUSAL:
        return None, unreadable
    rec = {"day": day, "slot": slot, "t": int(time.time()), **REFUSAL["first"]}
    print(f"::warning::the source refused (http={rec['code']}): old pull rules for the rest of {day}")
    for attempt in range(3):
        try:
            store_request(cfg, "PUT", REFUSED_OBJECT, json.dumps(rec).encode())
            break
        except Exception as e:
            if attempt == 2:
                print(f"::warning::refusal record not saved: {type(e).__name__}")
            time.sleep(1 + attempt)
    return rec, True


# ---------- hot trades (switch HOT_TRADES=1, tick mode only; default off) ----------
# The trades endpoint returns the last HOT_WINDOW trades only, so one pull per slot loses trades of busy keys. After the slot file is
# stored, keep pulling those keys until the next slot takes over and store the trades the slot file does not hold in a second object,
# raw/<day>/h<slot>.jsonl.gz: one record p="b" per key, body = JSON list of the distinct trades by ticket, original fields unchanged.
HOT_WINDOW = 50       # trades in one answer
HOT_TARGET = 20       # expected new trades before a key is pulled again
HOT_MIN_S = 20        # never sooner than this (the site refreshes about every 20 s)
HOT_SLOW_S = 300      # a key that needs longer than this for HOT_TARGET trades is left to the slot pass
HOT_MW_S = 150        # second read of the market list, this long after the run started
HOT_LAG_S = 600       # the market list is about 10 minutes behind the market
# Opening minutes (2026-12-27: most of the day's missing trades were already missing at the 10:19 market list). A key whose page is still
# empty has no rate and was not pulled again, so in this window every key has a longest wait, shortest for the busy ones of the day before.
HOT_OPEN_S = 900      # published market time after 10:00 (real 10:10-10:25 Cairo)
HOT_OPEN_LEAD_S = 60  # start this long before the first trades are published
HOT_OPEN_BUSY_S = 20  # longest wait of a busy key
HOT_OPEN_REST_S = 180  # longest wait of the other keys (30 busy every 20 s + 250 others every 180 s = 2.9 requests/s)
HOT_OPEN_ALL_S = 100  # longest wait of every key when no busy list exists yet (280 keys = 2.8 requests/s)


def trade_rows(body):
    """Trade dicts of one answer that carry a ticket; [] when the body is not a JSON list."""
    try:
        data = json.loads(body)
    except ValueError:
        return []
    return [x for x in data if isinstance(x, dict) and x.get("TICKET_NUMBER")] if isinstance(data, list) else []


def window_rate(rows):
    """Trades per second inside one answer; 0 with fewer than two readable times."""
    ts = []
    for x in rows:
        try:
            ts.append(dt.datetime.fromisoformat(str(x.get("EXEC_TIME"))[:19]))
        except ValueError:
            pass
    return (len(ts) - 1) / max((max(ts) - min(ts)).total_seconds(), 1.0) if len(ts) > 1 else 0.0


def trade_totals(body):
    """key (lower case) -> TOTAL_TRADES of the market list."""
    j = json.loads(body)
    out = {}
    for x in j if isinstance(j, list) else next((v for v in j.values() if isinstance(v, list)), []):
        code = str(x.get("Reuters") or "").strip().upper()
        if code.endswith(".CA"):
            try:
                out[code[:-3].lower()] = float(x.get("TOTAL_TRADES") or 0)
            except (TypeError, ValueError):
                pass
    return out


def session_seconds(now):
    """Seconds of trading the market list reflects at this moment (open 10:00 Cairo, minus the site delay)."""
    from zoneinfo import ZoneInfo
    local = dt.datetime.fromtimestamp(now, ZoneInfo("Africa/Cairo"))
    return (local - local.replace(hour=10, minute=0, second=0, microsecond=0)).total_seconds() - HOT_LAG_S


class HotKey:
    def __init__(self, key):
        self.key, self.rate, self.mw_rate, self.last, self.due = key, 0.0, 0.0, 0.0, float("inf")
        self.seen, self.new, self.busy = set(), {}, False

    def schedule(self):
        wait = HOT_TARGET / self.rate if self.rate > 0 else float("inf")
        self.due = float("inf") if wait >= HOT_SLOW_S else self.last + max(HOT_MIN_S, wait)

    def lost(self, now):
        """Sort key: trades expected to be beyond the window by now, then expected new trades."""
        n = self.rate * (now - self.last)
        return (max(0.0, n - HOT_WINDOW), n)


def hot_seed(keys, isins, recs, totals, t0):
    """State per key from the pages and the market list this run already has. A key without a page in this run (rotation)
    counts as last pulled one slot ago, so a busy one is pulled early."""
    states = {k: HotKey(k) for k in keys if isins.get(k.lower())}
    session = session_seconds(t0)
    for k, st in states.items():
        if session >= HOT_LAG_S:   # in the first minutes the list still carries the previous session's totals: no day average then
            st.rate = st.mw_rate = totals.get(k.lower(), 0.0) / session
        st.last = t0 - 300
    for r in recs:
        st = states.get(r["k"])
        if st is None or r["p"] != "b" or r["s"] != 200:
            continue
        rows = trade_rows(r["b"])
        st.seen = {str(x["TICKET_NUMBER"]) for x in rows}
        st.rate = max(window_rate(rows), st.mw_rate)
        st.last = r["t"]
    for st in states.values():
        st.schedule()
    return states


def hot_pull(st, isins, guard):
    path, param, extra = ENDPOINT["b"]
    url = f"{API}{path}?{param}={urllib.parse.quote(isins[st.key.lower()], safe='')}{extra}"
    status, body = fetch(url, timeout=10, no_retry=DAILY_NO_RETRY)
    if status in REFUSED:
        guard.hit()
    return st, status, body


def hot_due(st, now, busy):
    """When the key is due: by its rate, and in the opening minutes no later than its longest wait."""
    if not -HOT_OPEN_LEAD_S <= session_seconds(now) < HOT_OPEN_S:
        return st.due
    wait = (HOT_OPEN_BUSY_S if st.key in busy else HOT_OPEN_REST_S) if busy else HOT_OPEN_ALL_S
    return min(st.due, st.last + wait)


def run_hot(cfg, keys, isins, day_text, slot, recs, t0, tape=None, fallback=False):
    """Pull the busy keys until HOT_END_S seconds after the run started. The first refusal ends the loop.
    fallback (the source refused earlier today): no opening-minutes rule, the order and the end of the loop as before it.
    Never raises into the caller's exit code."""
    if not isins or not MW_BODY["b"]:
        print("hot: skipped, no market list")
        return
    start = time.time()
    end = t0 + float(os.environ.get("HOT_END_S", "285" if fallback else "300"))   # up to the next slot's dispatch: its slot pass takes another 30 s
    busy = set(tape["busy"]) if tape else set()
    spacing = 1.0 / max(0.1, float(os.environ.get("HOT_RPS", "3")))
    workers = max(1, min(8, int(os.environ.get("HOT_WORKERS", "4"))))
    totals = trade_totals(MW_BODY["b"])
    states = hot_seed(keys, isins, recs, totals, t0)
    guard = Guard(1)
    requests, ok, errs, next_ok, mw_due, pending = 0, 0, {}, start, t0 + HOT_MW_S, []

    def take(result):
        nonlocal ok
        st, status, body = result
        st.busy, st.last = False, time.time()
        if status != 200:
            errs[str(status)] = errs.get(str(status), 0) + 1
            st.due = st.last + HOT_MIN_S
            return
        ok += 1
        rows = trade_rows(body)
        if tape is not None:
            tape_add(tape, st.key, rows, day_text, slot)
        for x in rows:
            ticket = str(x["TICKET_NUMBER"])
            if ticket not in st.seen:
                st.seen.add(ticket)
                st.new[ticket] = x
        st.rate = max(window_rate(rows), st.mw_rate)
        st.schedule()

    ex = cf.ThreadPoolExecutor(workers)
    try:
        while time.time() < end and not guard.stopped:
            for f in [f for f in pending if f.done()]:
                pending.remove(f)
                take(f.result())
            now = time.time()
            if now >= next_ok and len(pending) < workers and not guard.stopped:
                if now >= mw_due:
                    mw_due, next_ok, requests = float("inf"), now + spacing, requests + 1
                    status, body = fetch(API + "marketwatch", timeout=15, no_retry=DAILY_NO_RETRY)
                    if status in REFUSED:
                        guard.hit()
                    if status == 200:
                        later = trade_totals(body)
                        for st in states.values():
                            k = st.key.lower()
                            st.mw_rate = max(0.0, (later.get(k, 0.0) - totals.get(k, 0.0)) / max(now - t0, 1.0))
                            if st.mw_rate > st.rate:
                                st.rate = st.mw_rate
                                st.schedule()
                    continue
                due = [s for s in states.values() if not s.busy and (s.due if fallback else hot_due(s, now, busy)) <= now]
                if due:
                    st = max(due, key=lambda s: s.lost(now) if fallback else (*s.lost(now), s.key in busy, now - s.last))
                    st.busy, next_ok, requests = True, now + spacing, requests + 1
                    if workers == 1:
                        take(hot_pull(st, isins, guard))
                    else:
                        pending.append(ex.submit(hot_pull, st, isins, guard))
                    continue
            time.sleep(0.05)
        for f in pending:
            take(f.result())
    finally:
        ex.shutdown()
    if REFUSAL:
        refusal_state(cfg, day_text, slot)     # stored at once: the next run reads it
    found = [st for st in states.values() if st.new]
    trades = sum(len(st.new) for st in found)
    stored, size = False, 0
    if found:
        stamp = int(time.time())
        meta = {"v": 1, "slot": slot, "mode": "hot", "t0": int(start), "pages": requests, "ok": ok, "errs": errs, "skipped": 0,
                "fmt": "json", "down": False, "secs": round(time.time() - start, 1), "stopped": guard.stopped}
        out = [{"p": "b", "k": st.key, "s": 200, "t": stamp,
                "b": json.dumps([st.new[n] for n in sorted(st.new, reverse=True)], ensure_ascii=False, separators=(",", ":"))}
               for st in found]
        raw = gzip.compress("\n".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in [meta] + out).encode("utf-8"),
                            6, mtime=0)
        size = len(raw)
        for attempt in range(3):
            try:
                stored = store_request(cfg, "PUT", f"raw/{day_text}/h{slot}.jsonl.gz", raw)[0] in (200, 201)
                if stored:
                    break
            except Exception:
                time.sleep(1 + attempt)
    print(f"hot: requests={requests} ok={ok} errors={errs} keys={len(found)} trades={trades} bytes={size} "
          f"secs={round(time.time() - start, 1)} stored={stored} stopped={guard.stopped}")
    if guard.stopped:
        print(f"::warning::hot loop stopped after {guard.hits} refusal(s)")
    if tape is not None:
        tape_save(cfg, tape, slot)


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
    REFUSAL.clear()
    keys, prio = load_keys(cfg)
    mw_status, isins = isin_map()
    if mw_status != 200 or not isins:
        print(f"::error::ALL SOURCES DOWN: marketwatch http={mw_status}")
        isins = {}
    if not keys:
        print("no keys")
        return 2
    added = missing_keys(keys, MW_BODY["b"]) if isins else []
    keys, prio = keys + added, prio + added     # priority: both kinds at every slot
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
    as_read, pending = load_pending(cfg, day)
    off = switched_off(os.environ.get("EXTRAS_OFF", ""))
    if off:
        print(f"{'::warning::' if mode == 'close' else ''}extra pages switched off (EXTRAS_OFF): {len(off)}")
    due = [n for n in extras_due(slot, mode) if n not in off]
    # a tick asks a missed page every 30 minutes, after all the others and without the repeat, so a page that stays refused starves nothing
    late = [n for n, missed in pending.items() if n not in due and n not in off and (int(slot[2:]) % 30 == 0 or expired(missed, day))]
    guard = Guard(1)
    if mw_status in REFUSED or any(r["s"] in REFUSED for r in recs):   # the source refused already: ask it for nothing more
        guard.hit()
    pages_x = extras_with_retry(root, due, today, guard)      # 4 at a time, same order as before
    pages_x += fetch_extras(root, late, today, guard=guard)
    first = next((r for r in pages_x if mode == "close" and r["k"] == "investors" and r["s"] == 200), None)
    stale = not_final(first, day) if first else ""      # no answer at all is the pending list's case
    if stale:                                           # stored marked now; read again after everything is stored
        meta["investors_not_final"] = stale
        pages_x = [dict(r, nf=1) if r is first else r for r in pages_x]
    due += late
    extra += pages_x
    for r in pages_x:
        if r["k"] == "investors" and r["s"] == 200:    # the site lags the market: the log keeps what it said it held, to compare with a later read
            print(f"investors: the page holds session {held_day(r) or 'unknown'}")
    read = {r["k"] for r in pages_x if r["s"] == 200}
    missed = [n for n in close_only(due) if n not in read]
    if missed:
        meta["extras_failed"] = missed
    if guard.stopped:
        print(f"::warning::the source refused; {len(due) - len(pages_x)} extra pages not asked")
    tape = tape_load(cfg, day)
    status = {}     # fields of status/last.json only
    if tape is not None:
        try:
            answered = [r for r in recs if r["p"] == "b" and r["s"] == 200]
            gaps = sorted(r["k"] for r in answered if tape_add(tape, r["k"], trade_rows(r["b"]), day, slot))
            pulled = {r["k"] for r in answered}
            cov, no_pull = tape_report(tape, MW_BODY["b"], day, slot, pulled)
            short = sorted(k for k in pulled if k in tape["short"])
            if gaps:
                meta["gap_keys"] = gaps      # the slot file says which tapes it cannot show as complete
            if short:
                meta["short_keys"] = short
            status = {"gap_shares": len(gaps)}
            if MW_BODY["b"]:
                status.update(cov_pct=cov, no_pull=len(no_pull), no_pull_keys=no_pull)
        except Exception as e:     # the record must never cost the slot file
            print(f"::warning::tape record skipped: {type(e).__name__}")
            tape, status = None, {}
    refused, fallback = refusal_state(cfg, day, slot)   # before the slot file: a job killed later keeps the record
    if refused:
        status["refused"] = refused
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
    left = next_pending(pending, due, pages_x if stored else [], day, mode)   # nothing counts as read before the file is stored
    if left != as_read:
        try:
            store_request(cfg, "PUT", PENDING_OBJECT, json.dumps(left).encode())
        except Exception as e:
            print(f"::warning::pending extras not saved: {type(e).__name__}")
    if stored and (guard.stopped or (missed and mode == "close")):   # kept until the next such run: a later slot does not overwrite it
        note = {"t": int(t0), "day": day, "slot": slot, "mode": mode, "refused": guard.stopped, "missed": missed}
        try:
            store_request(cfg, "PUT", ALERT_OBJECT, json.dumps(note).encode())
        except Exception as e:
            print(f"::warning::extras alert not saved: {type(e).__name__}")
    if stored and tape is not None:
        tape_save(cfg, tape, slot)
    if stored:   # status survives the PC draining raw/ (the watcher reads this, not the slot list)
        try:
            store_request(cfg, "PUT", "status/last.json", json.dumps({**meta, **status}).encode())
        except Exception:
            pass
    hot = mode == "tick" and stored and os.environ.get("HOT_TRADES", "0") == "1"
    if hot and REFUSAL:
        print("hot: skipped, the source refused in this run")
    elif hot:   # after the slot file; never changes the result
        try:
            run_hot(cfg, keys, isins, day, slot, recs, t0, tape, fallback)
        except Exception as e:
            print(f"::warning::hot loop failed: {type(e).__name__}")
    if mode == "close" and stored and os.environ.get("AF_DAILY", "0") == "1":   # after the close file; never changes the result
        try:
            run_daily(cfg, keys, isins, day, root, workers)
        except Exception as e:
            print(f"::warning::daily pass failed: {type(e).__name__}")
    if stale and stored:   # last, so a job killed while waiting has lost nothing
        last = final_investors(root, first, today, day, guard)
        stale = not_final(last, day)
        if last is not first and not store_final_investors(cfg, dict(last, nf=1) if stale else last, day):
            stale = stale or "final read not stored"
        if stale:
            print(f"::warning::investors of {day} are not final (page stamp {stale})")
            note = {"t": int(time.time()), "day": day, "slot": slot, "mode": mode, "refused": guard.stopped, "missed": missed, "not_final": stale}
            key_put = (ALERT_OBJECT, note)
        else:
            del meta["investors_not_final"]
            key_put = ("status/last.json", {**meta, **status})
        try:
            store_request(cfg, "PUT", key_put[0], json.dumps(key_put[1]).encode())
        except Exception as e:
            print(f"::warning::{key_put[0]} not saved: {type(e).__name__}")
    if REFUSAL:      # the close-only work (daily pages, late investors) can be refused too
        refusal_state(cfg, day, slot)
    if ok == 0:
        print(f"::error::ALL SOURCES DOWN slot={slot}: pages={len(recs)} ok=0 errors={errs}")
    return 0 if stored and ok >= 0.7 * len(recs) and not ((missed or stale) and mode == "close") else 1   # a close-only page missed at the close turns that run red


if __name__ == "__main__":
    sys.exit(main())
