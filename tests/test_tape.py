"""Offline tests of the tape record (held trades, proven and suspected gaps), the missing instruments and the opening-minutes rule."""
import gzip
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

DAY = "20261227"
OPEN_UTC = 1798329600 + 8 * 3600      # 2026-12-27 10:00 Cairo


def trades(first, last, sec=None):
    """Tickets first..last-1, newest first; one trade a second from 10:00:00 unless `sec` puts them all in one second."""
    out = []
    for n in range(last - 1, first - 1, -1):
        s = n if sec is None else sec
        out.append({"TICKET_NUMBER": f"{DAY}-{n:012d}", "EXEC_TIME": f"2026-12-27T10:{s // 60:02d}:{s % 60:02d}"})
    return out


def mw(*rows):
    return json.dumps([{"Reuters": r, "SYMBOL_CODE": "EGS" + r, "TOTAL_TRADES": n, "LAST_TRADE_DATE": d} for r, n, d in rows])


def test_missing_keys_adds_the_five_and_any_traded_instrument():
    body = mw(("AAAA.CA", 5, ""), ("NEWX.CA", 3, ""), ("IDLE.CA", None, ""), ("GTWL_r1.CA", None, ""), ("RUBX_r2.CA", 115, ""))
    assert sync.missing_keys(["aaaa"], body) == ["NEWX", "GTWL_r1", "RUBX_r2"]
    assert sync.missing_keys(["AAAA"], "not json") == []


def test_overlap_gap_and_older_snapshot():
    tape = sync.tape_new(DAY)
    assert not sync.tape_add(tape, "AAAA", trades(0, 50), DAY, "1010")          # first pull: nothing to compare with
    assert not sync.tape_add(tape, "AAAA", trades(30, 80), DAY, "1015")         # overlaps
    assert sync.tape_add(tape, "AAAA", trades(200, 250), DAY, "1020")           # 80..199 passed unseen
    assert not sync.tape_add(tape, "AAAA", trades(100, 150), DAY, "1025")       # older snapshot, not a new gap
    assert tape["gaps"] == {"AAAA": ["1020"]} and sum(tape["k"]["AAAA"]["h"].values()) == 180
    assert not sync.tape_add(tape, "AAAA", trades(100, 150), DAY, "1030") and sum(tape["k"]["AAAA"]["h"].values()) == 180


def test_report_counts_only_trades_up_to_the_market_list_time():
    tape = sync.tape_new(DAY)
    sync.tape_add(tape, "AAAA", trades(0, 50), DAY, "1010")
    body = mw(("AAAA.CA", 40, "2026-12-27T10:00:29"), ("SLOW.CA", 10, "2026-12-27T10:00:05"), ("OLD.CA", 7, "2026-12-24T11:00:00"))
    cov, no_pull = sync.tape_report(tape, body, DAY, "1010", {"AAAA"})
    assert cov == 60.0 and no_pull == ["SLOW.CA"]                               # 30 of 40+10: trades after 10:00:29 do not count
    assert tape["short"] == {"AAAA": ["1010", 30, 40]}
    sync.tape_add(tape, "AAAA", trades(0, 50), DAY, "1015")
    sync.tape_report(tape, mw(("AAAA.CA", 50, "2026-12-27T10:00:49")), DAY, "1015", {"AAAA"})
    assert tape["short"] == {}


def test_opening_minutes_pull_a_key_that_has_no_rate():
    st = sync.HotKey("AAAA")
    st.last = OPEN_UTC + 600
    now = OPEN_UTC + 700                                                        # 10:11:40, published time 10:01:40
    assert sync.hot_due(st, now, {"AAAA"}) == st.last + 20
    assert sync.hot_due(st, now, {"BBBB"}) == st.last + 180
    assert sync.hot_due(st, now, set()) == st.last + 100
    assert sync.hot_due(st, OPEN_UTC + 600 + 900, {"AAAA"}) == float("inf")     # after the window: the rate rule only


def test_new_day_takes_the_busy_keys_from_the_day_before(monkeypatch):
    old = sync.tape_new("20261224")
    old["k"] = {"A": {"h": {"10:00:00": 3}}, "B": {"h": {"10:00:00": 9}}}
    monkeypatch.setattr(sync, "store_request", lambda *a, **k: (200, gzip.compress(json.dumps(old).encode())))
    assert sync.tape_load({}, DAY)["busy"] == ["B", "A"]
    monkeypatch.setattr(sync, "store_request", lambda *a, **k: (200, b"broken"))
    assert sync.tape_load({}, DAY) is None


def test_status_reports_coverage_gaps_and_no_pull(monkeypatch):
    import test_hot
    last = f"{test_hot.DAY[:4]}-{test_hot.DAY[4:6]}-{test_hot.DAY[6:]}T23:59:59"
    monkeypatch.setattr(test_hot, "MW", [dict(x, LAST_TRADE_DATE=last) for x in test_hot.MW])
    rc, puts, _ = test_hot.run(monkeypatch, "0")
    status = json.loads(puts["status/last.json"])
    assert rc == 0 and status["gap_shares"] == 0 and status["cov_pct"] == 0.0                              # 1 of 9010
    assert status["no_pull"] == 1 and status["no_pull_keys"] == ["AAAA.CA"]                                  # its trades turn is the next slot
    assert status["short_keys"] == ["SLOW"]
    assert json.loads(puts[f"status/gaps_{test_hot.DAY}.json"])["short"] == {"SLOW": ["1025", 1, 10]}
