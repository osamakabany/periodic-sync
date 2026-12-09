#!/usr/bin/env python3
"""Fetch a configured set of JSON endpoints and store the raw responses, gzipped, in an object store.

Standard library only. All endpoints, field names, key lists and credentials come from the environment.
Output is counts and timings only.

Per run: one list request (SPEC["list"]) maps each key to its id; then two requests per key
(SPEC["a"], SPEC["b"]; "{id}" and "{k}" are substituted). Raw response bodies are stored unmodified.
After the upload, objects under raw/<day>/ older than RETAIN_DAYS (default 7) are removed.

SRC_SPEC (JSON): {"list": url, "a": url-template, "b": url-template, "key": field, "id": field,
                  "suffix": optional key suffix to require and strip, "rank": optional numeric field (desc order)}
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
import xml.etree.ElementTree as ET

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
TABLE = re.compile(r"<table\b.*?</table>", re.I | re.S)   # kept for older callers; not used by the run
KEY_RE = re.compile(r"^[A-Za-z0-9_.-]{1,24}$")
CFG_OBJECT = "cfg/keys.json"
RETRY = {403, 429, 500, 502, 503, 504, 0}
PAUSE_ON = {403, 429}


# ---------- planning ----------
def slot_of(now):
    m = now.hour * 60 + now.minute
    m -= m % 5
    return f"{m // 60:02d}{m % 60:02d}"


def plan(keys, prio, slot, mode, rotate=True, full=False):
    """Ordered list of (kind, key). full (default for the run): both kinds for every key, priority keys first.
    Without full: priority keys both kinds every run; other keys with rotate on alternating slots (half per slot),
    without rotate kind a every run and kind b on alternating slots. Close mode: everything."""
    idx = (int(slot[:2]) * 60 + int(slot[2:])) // 5
    pr = set(prio)
    first = [k for k in keys if k in pr]
    rest = [k for k in keys if k not in pr]
    if mode == "close":
        return [("a", k) for k in keys] + [("b", k) for k in keys]
    jobs = [("a", k) for k in first] + [("b", k) for k in first]
    if full:
        return jobs + [(kind, k) for k in rest for kind in ("a", "b")]
    if rotate:
        turn = [k for i, k in enumerate(rest) if (i + idx) % 2 == 0]
        return jobs + [("a", k) for k in turn] + [("b", k) for k in turn]
    return jobs + [("a", k) for k in rest] + [("b", k) for k in turn_half(rest, idx)]


def turn_half(rest, idx):
    return [k for i, k in enumerate(rest) if (i + idx) % 2 == 0]


# ---------- http ----------
class Pause:
    """Shared pause: after `limit` consecutive 403/429 responses every worker waits `cool` seconds once."""

    def __init__(self, limit=5, cool=20.0):
        self.limit, self.cool, self.n, self.until, self.lock = limit, cool, 0, 0.0, threading.Lock()

    def wait(self):
        d = self.until - time.time()
        if d > 0:
            time.sleep(d)

    def hit(self, status):
        with self.lock:
            if status in PAUSE_ON:
                self.n += 1
                if self.n >= self.limit:
                    self.until, self.n = time.time() + self.cool, 0
            elif status == 200:
                self.n = 0


PAUSE = Pause()


def fetch(url, timeout=15, attempts=3):
    """GET with exponential backoff + jitter on 403/429/5xx/timeouts. Returns (status, text); 0 = no response."""
    last = 0
    for i in range(attempts):
        PAUSE.wait()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                PAUSE.hit(r.status)
                return r.status, r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e.code
        except Exception:
            last = 0
        PAUSE.hit(last)
        if last not in RETRY or i == attempts - 1:
            break
        time.sleep(min(8.0, 0.8 * 2 ** i) * (0.5 + random.random()))
    return last, ""


def tables_of(html):
    return "".join(TABLE.findall(html))


def fill(template, key, ident):
    q = lambda v: urllib.parse.quote(str(v), safe="")  # noqa: E731
    return template.replace("{id}", q(ident)).replace("{k}", q(key))


def fetch_one(job, spec, ids, jitter, deadline=None):
    kind, key = job
    if deadline is not None and time.time() > deadline:
        return {"p": kind, "k": key, "s": -1, "t": int(time.time()), "b": ""}
    time.sleep(random.random() * jitter)
    t = time.time()
    status, body = fetch(fill(spec[kind], key, ids[key]))
    if status == 200 and body.lstrip()[:1] not in ("{", "["):
        status = 422                                    # not JSON (error page with 200): counted as a failure
    return {"p": kind, "k": key, "s": status, "t": int(t), "b": body if status == 200 else ""}


def list_ids(spec, text):
    """{key: id} in rank order from the list response."""
    data = json.loads(text)
    if isinstance(data, dict):
        data = next((v for v in data.values() if isinstance(v, list)), [])
    suffix = (spec.get("suffix") or "").upper()
    rank = spec.get("rank")
    rows = []
    for x in data:
        if not isinstance(x, dict):
            continue
        k, ident = str(x.get(spec["key"]) or "").strip().upper(), x.get(spec["id"])
        if suffix:
            if not k.endswith(suffix):
                continue
            k = k[: -len(suffix)]
        if not k or not ident or not KEY_RE.match(k):
            continue
        try:
            r = float(x.get(rank) or 0) if rank else 0.0
        except (TypeError, ValueError):
            r = 0.0
        rows.append((k, str(ident), r))
    ids = {}
    for k, ident, _ in sorted(rows, key=lambda z: -z[2]):
        ids.setdefault(k, ident)
    return ids


def choose_keys(ids, data):
    """Keys to fetch: the owner-side list (data["syms"], priority data["prio_syms"]) intersected with ids,
    else every key from the list response (rank order). Returns (keys, prio, missing)."""
    data = data or {}
    want = [k.upper() for k in data.get("syms") or [] if isinstance(k, str) and KEY_RE.match(k)]
    prio = [k.upper() for k in data.get("prio_syms") or [] if isinstance(k, str) and KEY_RE.match(k)]
    if want:
        keys = [k for k in dict.fromkeys(prio + want) if k in ids]
        missing = sum(1 for k in set(want) if k not in ids)
    else:
        keys, missing = list(ids), 0
    return keys, [k for k in prio if k in ids], missing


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


def canon_query(params):
    return "&".join(f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(str(v), safe='-_.~')}"
                    for k, v in sorted(params.items()))


def store_request(cfg, method, key, body=b"", params=None):
    base = cfg["endpoint"].rstrip("/")
    host = urllib.parse.urlparse(base).netloc
    path = f"/{cfg['bucket']}/{key}" if key else f"/{cfg['bucket']}"
    query = canon_query(params) if params else ""
    amz = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    ph = hashlib.sha256(body).hexdigest()
    headers = {"host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    auth = sign(method, path, query, headers, ph, cfg["key_id"], cfg["secret"], amz)
    url = base + urllib.parse.quote(path, safe="/~") + (f"?{query}" if query else "")
    req = urllib.request.Request(url, data=body if method == "PUT" else None, method=method,
                                 headers={"x-amz-content-sha256": ph, "x-amz-date": amz, "Authorization": auth})
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.status, r.read()


def list_objects(cfg, prefix):
    out, cont = [], None
    for _ in range(50):
        params = {"list-type": "2", "prefix": prefix}
        if cont:
            params["continuation-token"] = cont
        _, raw = store_request(cfg, "GET", "", params=params)
        root = ET.fromstring(raw)
        ns = root.tag[: root.tag.index("}") + 1] if root.tag.startswith("{") else ""
        out += [c.findtext(f"{ns}Key") for c in root.findall(f"{ns}Contents")]
        if root.findtext(f"{ns}IsTruncated") != "true":
            break
        cont = root.findtext(f"{ns}NextContinuationToken")
    return [k for k in out if k]


def retention(cfg, day, days):
    """Remove raw/<d>/* for d older than `days` days before `day` (objects still there were never synced). Returns (n, days)."""
    if days <= 0:
        return 0, 0
    cutoff = (dt.date(int(day[:4]), int(day[4:6]), int(day[6:])) - dt.timedelta(days=days)).strftime("%Y%m%d")
    old = [k for k in list_objects(cfg, "raw/") if len(k.split("/")) == 3 and re.fullmatch(r"\d{8}", k.split("/")[1])
           and k.split("/")[1] < cutoff]
    n = 0
    for k in old:
        try:
            if store_request(cfg, "DELETE", k)[0] in (200, 204):
                n += 1
        except Exception:
            pass
    return n, len({k.split("/")[1] for k in old})


def load_keys(cfg):
    """Owner-side key list from the store object (refreshed by the owner side), else None."""
    try:
        st, raw = store_request(cfg, "GET", CFG_OBJECT)
        if st == 200:
            return json.loads(raw.decode("utf-8"))
    except Exception:
        pass
    return None


def load_spec():
    try:
        spec = json.loads(os.environ.get("SRC_SPEC", ""))
    except ValueError:
        return None
    if not isinstance(spec, dict) or not all(isinstance(spec.get(n), str) and spec[n] for n in ("list", "a", "b", "key", "id")):
        return None
    return spec


# ---------- run ----------
def main():
    t0 = time.time()
    dry = os.environ.get("DRY_RUN", "") == "1"
    need = [] if dry else ["S3_ENDPOINT", "S3_BUCKET", "S3_KEY_ID", "S3_SECRET"]
    spec = load_spec()
    if spec is None or any(not os.environ.get(n) for n in need):
        print("missing configuration")
        return 2
    cfg = {"endpoint": os.environ.get("S3_ENDPOINT", ""), "bucket": os.environ.get("S3_BUCKET", ""),
           "key_id": os.environ.get("S3_KEY_ID", ""), "secret": os.environ.get("S3_SECRET", "")}
    mode = "close" if os.environ.get("MODE") == "close" else "tick"
    now = dt.datetime.now(dt.timezone.utc)
    slot = os.environ.get("SLOT", "")
    if not re.fullmatch(r"\d{4}", slot):
        slot = slot_of(now)
    day = os.environ.get("DAY", "")
    if not re.fullmatch(r"\d{8}", day):
        day = f"{now:%Y%m%d}"

    lt = time.time()
    lst, ltext = fetch(spec["list"], timeout=30)
    ids = {}
    if lst == 200:
        try:
            ids = list_ids(spec, ltext)
        except (ValueError, KeyError, TypeError):
            lst = 422
    keys, prio, missing = choose_keys(ids, None if dry else load_keys(cfg))
    limit = int(os.environ.get("SYNC_LIMIT", "0") or 0)
    if limit > 0:
        keys = keys[:limit]
    jobs = plan(keys, prio, slot, mode, rotate=os.environ.get("SYNC_ROTATE", "1") != "0",
                full=os.environ.get("SYNC_FULL", "1") != "0")
    workers = max(1, min(10, int(os.environ.get("SYNC_WORKERS", "8"))))
    budget = float(os.environ.get("SYNC_BUDGET", "150"))
    deadline = time.time() + budget if mode != "close" else None
    with cf.ThreadPoolExecutor(workers) as ex:
        recs = list(ex.map(lambda j: fetch_one(j, spec, ids, 0.1, deadline), jobs))
    done = [r for r in recs if r["s"] != -1]
    skipped = len(recs) - len(done)
    recs = done
    ok = sum(1 for r in recs if r["s"] == 200)
    errs = {}
    for r in recs:
        if r["s"] != 200:
            errs[str(r["s"])] = errs.get(str(r["s"]), 0) + 1
    fetch_secs = round(time.time() - t0, 1)
    meta = {"v": 2, "slot": slot, "mode": mode, "t0": int(t0), "pages": len(recs), "ok": ok, "errs": errs, "skipped": skipped,
            "secs": fetch_secs, "list": lst, "keys": len(keys), "missing": missing}
    head = {"p": "l", "k": "", "s": lst, "t": int(lt), "b": ltext if lst == 200 else ""}
    lines = [json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in [meta, head] + recs]
    raw = gzip.compress("\n".join(lines).encode("utf-8"), 6, mtime=0)
    name = "close" if mode == "close" else slot
    key = f"raw/{day}/{name}.jsonl.gz"
    stored = False
    if dry:
        with open(os.environ.get("DRY_OUT") or f"{day}_{name}.jsonl.gz", "wb") as f:
            f.write(raw)
        stored = True
    else:
        for attempt in range(3):
            try:
                stored = store_request(cfg, "PUT", key, raw)[0] in (200, 201)
                if stored:
                    break
            except Exception:
                time.sleep(1 + attempt)
    removed = ""
    if not dry:
        try:
            n, nd = retention(cfg, day, int(os.environ.get("RETAIN_DAYS", "7")))
            if n:
                removed = f" retention_removed={n} retention_days={nd} (older than retention window, never synced)"
        except Exception:
            removed = " retention=error"
    print(f"list={lst} keys={len(keys)} missing={missing} pages={len(recs)} ok={ok} skipped={skipped} errors={errs} "
          f"bytes={len(raw)} fetch_s={fetch_secs} total_s={round(time.time() - t0, 1)} stored={stored}{removed}")
    return 0 if stored and recs and ok >= 0.7 * len(recs) else 1


if __name__ == "__main__":
    sys.exit(main())
