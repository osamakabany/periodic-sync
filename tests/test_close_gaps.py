"""Offline tests (2026-12-23): the empty-disclosures retry with its run record, and the calendar window plus the close-only investors page.
Bodies are the shapes recorded in raw/20261222/daily.jsonl.gz (empty object, sections that are all empty) and the saved GetCalendarDaysCount answer of 2026-12-23."""
import datetime as dt
import gzip
import json
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

EMPTY_OBJECT = "{}"                                                     # recorded for 72 symbols on 12-22 (CIRA, ...)
EMPTY_SECTIONS = json.dumps({s: [] for s in ("Corporate Actions", "Financial Results", "Financial Statements", "General", "General Assemblies",
                                            "Listing Announcements", "Shareholding Structure", "Trading Notices")})   # recorded for ELAB on 12-22
WITH_ROWS = json.dumps({"General": [{"CODE": 297292, "SECTION": "General", "HEADING": "Release", "DATE_STAMP": "2026-12-22T10:00:00"}]})
DAYS_1226_12 = '[{"day":"17-12-2026","numOfNews":2},{"day":"19-12-2026","numOfNews":2},{"day":"20-12-2026","numOfNews":2},{"day":"27-12-2026","numOfNews":2}]'


def _run(monkeypatch, first_answers, keys=("AAA", "BBB", "CCC"), retry_cap=None):
    """run_daily on a Wednesday with a fake site. first_answers: key -> (first answer, answer of the repeat) for the disclosures page."""
    seen, stored = Counter(), {}
    monkeypatch.setattr(sync, "CAL_PAUSE", 0)
    if retry_cap is not None:
        monkeypatch.setattr(sync, "DISC_RETRY_CAP", retry_cap)

    def fake_fetch(url, timeout=25, no_retry=()):
        seen[url] += 1
        if "CompanyProfileDisclosures?companyreuter=" in url:
            first, again = first_answers[url.rsplit("=", 1)[1]]
            return 200, first if seen[url] == 1 else again
        return 200, "[]"

    monkeypatch.setattr(sync, "fetch", fake_fetch)
    monkeypatch.setattr(sync, "store_request", lambda cfg, method, key, raw: stored.update({key: raw}) or (200, b""))
    sync.run_daily({}, list(keys), {k.lower(): "EG" + k for k in keys}, "20261223", "https://x/api/", 2)
    lines = gzip.decompress(stored["raw/20261223/daily.jsonl.gz"]).decode("utf-8").splitlines()
    return seen, json.loads(lines[0]), [json.loads(x) for x in lines[1:]]


def _case_disclosures_retry(monkeypatch):
    answers = {"AAA": (WITH_ROWS, WITH_ROWS), "BBB": (EMPTY_OBJECT, WITH_ROWS), "CCC": (EMPTY_SECTIONS, EMPTY_OBJECT)}
    seen, meta, recs = _run(monkeypatch, answers)
    url = lambda k: f"https://x/api/News/CompanyProfileDisclosures?companyreuter={k}"  # noqa: E731
    assert (seen[url("AAA")], seen[url("BBB")], seen[url("CCC")]) == (1, 2, 2)               # only the empty ones are asked again, once
    assert sum(seen.values()) == 15 + 2 + 2 and all(n <= 2 for n in seen.values())           # 3 keys x 5 daily pages + 2 repeats + 2 calendar month calls (no day has events)
    disc = {r["k"]: r for r in recs if r["k"].startswith("disclosures:")}
    assert "297292" in disc["disclosures:BBB"]["b"]                                          # the repeat that returned rows replaced the empty answer
    assert sync.rows_in(json.loads(disc["disclosures:CCC"]["b"])) == 0                       # the one that stayed empty is stored as it came
    assert (meta["disc_empty"], meta["disc_retry"], meta["disc_filled"], meta["disc_still_empty"]) == (2, 2, 1, 1)
    assert meta["pages"] == 15 and meta["ok"] == 15 and meta["errs"] == {}                  # pages / ok / errs still count the company pages only
    assert meta["cal_calls"] == 2 and meta["cal_ok"] == 2                                   # the two months of the window (December, January), nothing more
    assert [r["k"] for r in recs if r["k"].startswith("calendar")] == ["calendar_days:2026-12", "calendar_days:2027-01"]
    # the cap: one repeat only, the first by key order; the other empty answer is counted as still empty and not asked
    seen, meta, _ = _run(monkeypatch, answers, retry_cap=1)
    assert (seen[url("BBB")], seen[url("CCC")]) == (2, 1)
    assert (meta["disc_empty"], meta["disc_retry"], meta["disc_filled"], meta["disc_still_empty"]) == (2, 1, 1, 1)
    # an answer that is empty only because the keep rule trimmed old rows is not a site error: no repeat
    old = json.dumps({"General": [{"CODE": 1, "DATE_STAMP": "2020-01-01T00:00:00"}]})
    seen, meta, _ = _run(monkeypatch, {"AAA": (old, old), "BBB": (old, old), "CCC": (old, old)})
    assert meta["disc_empty"] == 0 and sum(seen.values()) == 15 + 2


def _case_calendar_window_and_close_only_pages(monkeypatch):
    calls = []

    def fake_fetch(url, timeout=25, no_retry=()):
        calls.append(url.split("/api/")[1])
        if "GetCalendarDaysCount?year=2026&month=12" in url:
            return 200, DAYS_1226_12                                                    # the answer saved 2026-12-23
        if "GetCalendarDaysCount?year=2027&month=1" in url:
            return 200, '[{"day":"05-01-2027","numOfNews":1},{"day":"28-01-2027","numOfNews":3}]'    # 28 January is outside the window
        return 200, '[{"id":1,"title":"x","startDate":"2026-12-27T10:00:00"}]'

    monkeypatch.setattr(sync, "CAL_PAUSE", 0)
    monkeypatch.setattr(sync, "fetch", fake_fetch)
    ctx = {"guard": sync.Guard(3), "deadline": 9e12}
    recs, n = sync.calendar_records("https://x/api/", dt.date(2026, 12, 23), ctx)
    assert [r["k"] for r in recs] == ["calendar_days:2026-12", "calendar_days:2027-01", "calendar:2026-12-20", "calendar:2026-12-27", "calendar:2027-01-05"]
    assert n == 5 and calls[-1] == "News/GetCalendarByDate?date=2027-01-05" and all(r["p"] == "d" and r["s"] == 200 for r in recs)
    # window = 3 days back, 30 ahead: 12-17 and 12-19 are out, 20 December and 5 January are in
    assert "News/GetCalendarByDate?date=2026-12-17" not in calls and "News/GetCalendarByDate?date=2027-01-28" not in calls
    # the first 429 ends the pass: one record, no day calls, and the guard has counted it
    monkeypatch.setattr(sync, "fetch", lambda url, timeout=25, no_retry=(): (429, ""))
    ctx = {"guard": sync.Guard(3), "deadline": 9e12}
    recs, n = sync.calendar_records("https://x/api/", dt.date(2026, 12, 23), ctx)
    assert n == 1 and [(r["k"], r["s"], r["b"]) for r in recs] == [("calendar_days:2026-12", 429, "")] and ctx["guard"].hits == 1
    # the investors page is asked in the close run only (every = 0), 1 request a day; the extras of the slot files are otherwise as before
    assert sync.EXTRAS["investors"] == ("Feed/getAllInvestors", 0) and sync.EXTRAS["block_trades"] == ("Feed/getBlockTrades", 0)
    assert {"investors", "block_trades"} <= set(sync.extras_due("1445", "close"))
    assert not any({"investors", "block_trades"} & set(sync.extras_due(s, "tick")) for s in ("1000", "1030", "1005", "1445"))
    assert len(sync.EXTRAS) == 13 + 27 + 2        # the 13 older pages, the 27 news pages, investors and block trades


def test_the_daily_run_repeats_empty_disclosures_once_and_asks_the_calendar_window_and_the_close_run_asks_the_two_session_pages(monkeypatch):
    _case_disclosures_retry(monkeypatch)                  # the empty-200 answers, the cap, the run record
    _case_calendar_window_and_close_only_pages(monkeypatch)   # the window, the stop at the first refusal, investors and block trades in the close run only
