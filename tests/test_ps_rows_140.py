"""Offline: open defects 140-143 of the extra pages (alert on a refusal or a close miss, bounded repeats, off switch)."""
import json

import watch
from test_extras_pending import run, sync


def note(store):
    return json.loads(store["status/extras_alert.json"])


def test_row140_a_refusal_in_a_tick_is_kept_for_the_watcher(monkeypatch):
    store = {}
    rc, _ = run(monkeypatch, store, "20261224", "tick", broken=("egxindicesdetails",), code=403)
    assert rc == 0 and note(store)["refused"] and note(store)["mode"] == "tick"     # the run stays green: the note carries it
    run(monkeypatch, store, "20261224", "tick", slot="1005")                          # a later clean slot does not erase it
    assert note(store)["slot"] == "1000"


def test_row142_the_watcher_sends_a_close_miss_once(monkeypatch):
    store, sent = {}, []
    run(monkeypatch, store, "20261223", "close", broken=("getAllInvestors",))
    monkeypatch.setattr(watch, "telegram", lambda text: sent.append(text) or True)
    later = note(store)["t"] + 300                                                    # after the session window
    watch.alert_extras({"endpoint": "https://store.test", "bucket": "bkt", "key_id": "k", "secret": "s"}, later, "")
    watch.alert_extras({"endpoint": "https://store.test", "bucket": "bkt", "key_id": "k", "secret": "s"}, later + 7200, "")
    assert len(sent) == 1 and "not read: investors" in sent[0]
    assert watch.extras_text(note(store), None, later + 97 * 3600) is None            # too old


def test_row141_a_failing_pending_page_is_bounded_and_says_so(monkeypatch, capsys):
    for code, tries in ((404, 1), (500, 2)):
        store = {}
        run(monkeypatch, store, "20261223", "close", broken=("getAllInvestors",), code=code)
        capsys.readouterr()
        for slot, asked in (("1000", tries), ("1005", 0), ("1030", tries)):
            rc, urls = run(monkeypatch, store, "20261224", "tick", broken=("getAllInvestors",), code=code, slot=slot)
            assert rc == 0 and sum("getAllInvestors" in u for u in urls) == asked
            assert ("::warning::investors of 20261223 not read" in capsys.readouterr().out) == bool(asked)


def test_row143_extra_pages_can_be_switched_off(monkeypatch, capsys):
    monkeypatch.setenv("EXTRAS_OFF", "news, investors,block_trades,nope")
    store = {}
    rc, urls = run(monkeypatch, store, "20261224", "close")
    assert rc == 0 and not any(x in u for u in urls for x in ("NewsByCategory", "latestNews", "RankedNews", "TrendingNews", "getAllInvestors", "getBlockTrades"))
    assert any("egxindicesdetails" in u for u in urls)
    out = capsys.readouterr().out
    assert "::warning::extra pages switched off" in out and "unknown page 'nope'" in out
    monkeypatch.delenv("EXTRAS_OFF")
    _, urls = run(monkeypatch, store, "20261224", "close")
    assert any("getAllInvestors" in u for u in urls) and any("NewsByCategory" in u for u in urls)
