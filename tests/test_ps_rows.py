"""Offline: open defects 65, 66, 68 and 69 of the investors / block-trades / daily pulls."""
import json

from test_extras_pending import run, sync


def test_row65_a_refusal_on_investors_does_not_cost_the_block_trades(monkeypatch):
    def fake_fetch(url, timeout=25, no_retry=()):
        return (403, "") if "getAllInvestors" in url else (200, "[]")

    monkeypatch.setattr(sync, "fetch", fake_fetch)
    recs = sync.fetch_extras("https://x/api/", sync.extras_due("1445", "close"), "2026-12-23", workers=1)
    assert [(r["k"], r["s"]) for r in recs] == [("investors", 403), ("block_trades", 200)]     # and nothing after the refusal


def test_row66_an_older_session_at_the_close_is_not_taken_for_todays(monkeypatch, capsys):
    store = {}
    rc, _ = run(monkeypatch, store, "20261224", "close", update_date="2026-12-23T14:29:58+02:00")
    assert rc == 1 and "::warning::investors of 20261224 not read (the page still holds 20261223)" in capsys.readouterr().out
    assert json.loads(store[sync.PENDING_OBJECT]) == {"investors": "20261224"}
    run(monkeypatch, store, "20261227", "tick", update_date="2026-12-24T14:29:58+02:00")
    assert json.loads(store[sync.PENDING_OBJECT]) == {} and "are lost" not in capsys.readouterr().out


def test_row69_a_miss_on_the_eve_of_a_holiday_is_asked_once_more_and_read(monkeypatch, capsys):
    store = {sync.PENDING_OBJECT: json.dumps({"investors": "20261223"}).encode()}               # Thursday 24 a holiday: no run
    _, urls = run(monkeypatch, store, "20261227", "tick", slot="1005")
    assert sum("getAllInvestors" in u for u in urls) == 1
    assert json.loads(store[sync.PENDING_OBJECT]) == {} and "are lost" not in capsys.readouterr().out


def test_row68_calendar_and_disclosure_gaps_are_said(monkeypatch, capsys):
    def fake_fetch(url, timeout=25, no_retry=()):
        if "GetCalendarDaysCount" in url:
            return 500, ""
        if "CompanyProfileDisclosures" in url:
            return 502, ""
        return 200, "[]"

    monkeypatch.setattr(sync, "CAL_PAUSE", 0)
    monkeypatch.setattr(sync, "fetch", fake_fetch)
    monkeypatch.setattr(sync, "store_request", lambda cfg, method, key, raw: (200, b""))
    sync.run_daily({}, ["AAA"], {"aaa": "EG1"}, "20261223", "https://x/api/", 2)
    out = capsys.readouterr().out
    assert "::warning::calendar incomplete: failed=2 not_asked=0 over_cap=0" in out
    assert "::warning::disclosures incomplete: failed_or_not_asked=1 still_empty=0" in out


def test_row68_calendar_days_over_the_cap_or_not_asked_are_said(monkeypatch, capsys):
    days = json.dumps([{"day": f"{d}-12-2026", "numOfNews": 1} for d in (24, 27, 28)])
    monkeypatch.setattr(sync, "CAL_PAUSE", 0)
    monkeypatch.setattr(sync, "CAL_DAY_CAP", 2)
    monkeypatch.setattr(sync, "fetch", lambda url, timeout=25, no_retry=(): (200, days if "month=12" in url else "[]"))
    sync.calendar_records("https://x/api/", sync.dt.date(2026, 12, 23), {"guard": sync.Guard(3), "deadline": 9e12})
    assert "over_cap=1" in capsys.readouterr().out
    sync.calendar_records("https://x/api/", sync.dt.date(2026, 12, 23), {"guard": sync.Guard(3), "deadline": 0})
    assert "not_asked=2" in capsys.readouterr().out
