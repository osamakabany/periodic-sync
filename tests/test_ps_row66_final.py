"""Offline: defect 66, the investor figures are read again until the page's own stamp says they are final (14:29 or later)."""
import gzip
import json

import watch
from test_extras_pending import run, sync

DAY = "20261224"


def stamps(monkeypatch, *values):
    """The investors page answers with these Update_Date values in turn (the last one repeats); returns the answers given."""
    given = []
    real = sync.fetch

    def fake(url, timeout=25, no_retry=()):
        if "getAllInvestors" not in url:
            return real(url, timeout=timeout, no_retry=no_retry)
        given.append(values[min(len(given), len(values) - 1)])
        return 200, json.dumps({"Update_Date": given[-1], "Index": []})

    monkeypatch.setattr(sync, "fetch", fake)
    return given


def stored(store, name="close"):
    lines = [json.loads(x) for x in gzip.decompress(store[f"raw/{DAY}/{name}.jsonl.gz"]).decode().split("\n")]
    return lines[0], next(r for r in lines if r.get("k") == "investors")


def test_read_again_until_the_stamp_is_final(monkeypatch):
    store, sleeps = {}, []
    given = stamps(monkeypatch, "2026-12-24T14:15:00+02:00", "2026-12-24T14:29:59+02:00")
    rc, _ = run(monkeypatch, store, DAY, "close", sleeps=sleeps)
    meta, rec = stored(store, sync.INVESTORS_OBJECT)
    assert rc == 0 and len(given) == 2 and sleeps.count(sync.INVESTORS_WAIT) == 1
    assert "14:29:59" in rec["b"] and "nf" not in rec and stored(store)[1]["nf"]
    assert "investors_not_final" not in json.loads(store["status/last.json"])
    assert "status/extras_alert.json" not in store


def test_never_final_is_marked_warned_and_alerted(monkeypatch, capsys):
    store, sleeps = {}, []
    given = stamps(monkeypatch, "2026-12-24T14:15:00+02:00")
    rc, _ = run(monkeypatch, store, DAY, "close", sleeps=sleeps)
    meta, rec = stored(store)
    assert rc == 1 and len(given) == 1 + sync.INVESTORS_READS and sleeps.count(sync.INVESTORS_WAIT) == sync.INVESTORS_READS
    assert rec["nf"] and meta["investors_not_final"] == "2026-12-24T14:15:00+02:00"
    assert f"::warning::investors of {DAY} are not final" in capsys.readouterr().out
    note = json.loads(store["status/extras_alert.json"])
    assert "not final" in watch.extras_text(note, None, note["t"])


def test_the_watcher_names_a_day_whose_close_run_never_came():
    ran = lambda mode, when: {"mode": mode, "t0": when.timestamp()}
    at = watch.dt.datetime(2026, 12, 24, 16, 0, tzinfo=watch.CAIRO)
    noon = at.replace(hour=12)
    assert "investors of 20261224" in watch.close_missing(at, ran("tick", noon))
    assert watch.close_missing(at, ran("close", at.replace(hour=14, minute=45))) is None
    assert watch.close_missing(at, ran("tick", noon.replace(day=23))) is None        # no run today: a holiday (an outage has its own alert)
    assert watch.close_missing(noon, ran("tick", noon)) is None                      # the session is still open


def test_the_close_file_is_stored_before_the_first_wait(monkeypatch):
    store, at_first_wait = {}, []
    stamps(monkeypatch, "2026-12-24T14:15:00+02:00")

    class Sleeps(list):
        def append(self, seconds):
            if seconds == sync.INVESTORS_WAIT and not at_first_wait:
                at_first_wait.append(set(store))

    run(monkeypatch, store, DAY, "close", sleeps=Sleeps())
    assert {f"raw/{DAY}/close.jsonl.gz", "status/last.json"} <= at_first_wait[0]


def test_no_false_alarm_while_the_close_run_is_still_to_come():
    at = watch.dt.datetime(2026, 12, 24, 14, 40, tzinfo=watch.CAIRO)
    tick = {"mode": "tick", "t0": at.replace(hour=14, minute=25).timestamp()}
    assert all(watch.close_missing(at.replace(hour=h, minute=m), tick) is None for h, m in ((14, 40), (14, 50), (15, 10)))
    assert watch.close_missing(at.replace(hour=15, minute=20), tick)
