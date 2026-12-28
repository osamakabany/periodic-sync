"""Offline tests of the daily per-company pass in sync.py. A fake urlopen answers both the site and the object store."""
import datetime as dt
import gzip
import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

S3 = "https://store.test"
MW = [{"Reuters": f"{k}.CA", "SYMBOL_CODE": f"EGS{i}"} for i, k in enumerate(["COMI", "TALM", "ISPH"], 1)]
THU, WED = "20261217", "20261216"


class Resp:
    def __init__(self, status, body):
        self.status, self._b = status, body.encode("utf-8")

    def read(self):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def run(monkeypatch, daily, day=THU, site=None, extra_env=None):
    """Run sync.main() in close mode; site(url) -> (status, body) overrides the default answers. Returns (rc, puts, urls)."""
    puts, urls = {}, []

    def fake(req, timeout=None):
        url = req.full_url
        if url.startswith(S3):
            key = url.split("/bkt/", 1)[1]
            if req.get_method() == "PUT":
                puts[key] = req.data
                return Resp(200, "")
            if key == "cfg/keys.json":
                return Resp(200, json.dumps({"all": ["COMI", "TALM", "ISPH", "DEAD"], "prio": []}))
            raise urllib.error.HTTPError(url, 404, "", {}, None)
        urls.append(url)
        final = json.dumps({"Update_Date": f"{day[:4]}-{day[4:6]}-{day[6:]}T14:29:59+02:00", "Index": []})
        st, body = (site(url) if site else None) or (200, final if "getAllInvestors" in url else "[]")
        if url.endswith("/marketwatch"):
            st, body = 200, json.dumps(MW)
        if st != 200:
            raise urllib.error.HTTPError(url, st, "", {}, None)
        return Resp(200, body)

    monkeypatch.setattr(sync.urllib.request, "urlopen", fake)
    monkeypatch.setattr(sync.time, "sleep", lambda s: None)
    env = {"S3_ENDPOINT": S3, "S3_BUCKET": "bkt", "S3_KEY_ID": "k", "S3_SECRET": "s", "MODE": "close", "SLOT": "1245",
           "DAY": day, "SYNC_WORKERS": "1", "AF_DAILY": "1" if daily else "0"}
    env.update(extra_env or {})
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return sync.main(), puts, urls


def lines(blob):
    return [json.loads(x) for x in gzip.decompress(blob).decode("utf-8").split("\n")]


def test_switch_off_unchanged_on_adds_daily_after_close(monkeypatch):
    rc, puts, urls = run(monkeypatch, daily=False)
    assert rc == 0 and list(puts) == [f"raw/{THU}/close.jsonl.gz", "status/tape.json.gz", f"status/gaps_{THU}.json", "status/last.json"]
    assert not any("News/Company" in u for u in urls)
    rc, puts, urls = run(monkeypatch, daily=True)
    assert rc == 0 and list(puts) == [f"raw/{THU}/close.jsonl.gz", "status/tape.json.gz", f"status/gaps_{THU}.json",
                                        "status/last.json", f"raw/{THU}/daily.jsonl.gz"]
    meta, *recs = lines(puts[f"raw/{THU}/daily.jsonl.gz"])
    assert meta["thu"] and meta["pages"] == 27 and meta["dead"] == 1 and {r["p"] for r in recs} == {"d"}
    assert any("getSymbolStatistics?symbolCode=EGS1" in u for u in urls) and not any("DEAD" in u for u in urls)
    rc, puts, _ = run(monkeypatch, daily=True, day=WED)   # a weekday has only the 5 daily pages
    assert lines(puts[f"raw/{WED}/daily.jsonl.gz"])[0]["pages"] == 15


def test_trim_rules_window_bodies_and_first_run():
    day = dt.date(2026, 12, 17)
    ins = json.dumps([{"id": 1, "date": "08/12/2026"}, {"id": 2, "date": "01/09/2026"}, {"id": 3, "date": "??"}])
    kept = json.loads(sync.trim_body(ins, sync.DAILY_PAGES["insider"], day))
    assert [x["id"] for x in kept] == [1, 3]                       # older than 60 days dropped, unreadable date kept
    assert len(json.loads(sync.trim_body(ins, sync.DAILY_PAGES["insider"], day, full=True))) == 3
    dis = json.dumps({"General": [{"CODE": "a", "DATE_STAMP": "2026-12-01T10:00:00", "CONTENT": "<b>x</b>", "ARB_CONTENT": "y"},
                                  {"CODE": "b", "DATE_STAMP": "2026-10-01T10:00:00", "CONTENT": "z"}], "Trading Notices": []})
    out = json.loads(sync.trim_body(dis, sync.DAILY_PAGES["disclosures"], day))
    assert out == {"General": [{"CODE": "a", "DATE_STAMP": "2026-12-01T10:00:00"}], "Trading Notices": []}
    full = json.loads(sync.trim_body(dis, sync.DAILY_PAGES["disclosures"], day, full=True))
    assert [x["CODE"] for x in full["General"]] == ["a", "b"] and "CONTENT" not in full["General"][1]


def test_failing_page_is_recorded_and_close_file_unharmed(monkeypatch):
    rc, puts, _ = run(monkeypatch, daily=True, site=lambda u: (500, "") if "CompanyProfileDividend?companyreuter=TALM" in u else None)
    meta, *recs = lines(puts[f"raw/{THU}/daily.jsonl.gz"])
    bad = [r for r in recs if r["k"] == "dividend:TALM"][0]
    assert rc == 0 and bad["s"] == 500 and bad["b"] == "" and meta["errs"] == {"500": 1} and f"raw/{THU}/close.jsonl.gz" in puts


def test_stop_after_three_429_or_403(monkeypatch):
    def site(url):
        return (429, "") if "CompanyProfile" in url else None
    rc, puts, urls = run(monkeypatch, daily=True, site=site)
    meta, *recs = lines(puts[f"raw/{THU}/daily.jsonl.gz"])
    assert rc == 0 and meta["stopped"] and meta["pages"] == 3 and meta["skipped"] == 24 and meta["errs"] == {"429": 3}
    assert sum(1 for u in urls if "CompanyProfile" in u) == 3          # a 429 is not retried inside the daily pass
    assert f"raw/{THU}/close.jsonl.gz" in puts


def test_record_over_cap_is_stored_without_body(monkeypatch):
    big = json.dumps([{"id": 1, "pad": "x" * (sync.DAILY_CAP + 10)}])
    rc, puts, _ = run(monkeypatch, daily=True, day=WED, site=lambda u: (200, big) if "CompanyProfileTreasury?companyreuter=COMI" in u else None)
    rec = [r for r in lines(puts[f"raw/{WED}/daily.jsonl.gz"])[1:] if r["k"] == "treasury:COMI"][0]
    assert rc == 0 and rec["s"] == 413 and rec["b"] == ""
