"""Offline: a failed investors or block-trade pull is visible, repeated once, and asked again by the next run."""
import gzip
import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

S3 = "https://store.test"
MW = json.dumps([{"Reuters": "COMI.CA", "SYMBOL_CODE": "EGS1"}])


class Resp:
    def __init__(self, body):
        self.status, self._b = 200, body

    def read(self):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def run(monkeypatch, store, day, mode, broken=(), update_date="2026-12-23T14:29:58+02:00", code=500, slot=None, sleeps=None):
    urls = []

    def fake(req, timeout=None):
        url = req.full_url
        if url.startswith(S3):
            key = url.split("/bkt/", 1)[1]
            if req.get_method() == "PUT":
                store[key] = req.data
                return Resp(b"")
            if key in store:
                return Resp(store[key])
            raise urllib.error.HTTPError(url, 404, "", {}, None)
        urls.append(url)
        if any(b in url for b in broken):
            raise urllib.error.HTTPError(url, code, "", {}, None)
        if url.endswith("/marketwatch"):
            return Resp(MW.encode())
        if "getAllInvestors" in url:
            return Resp(json.dumps({"Update_Date": update_date, "Index": []}).encode())
        return Resp(b"[]")

    monkeypatch.setattr(sync.urllib.request, "urlopen", fake)
    monkeypatch.setattr(sync.time, "sleep", lambda s: None if sleeps is None else sleeps.append(s))
    for k, v in {"S3_ENDPOINT": S3, "S3_BUCKET": "bkt", "S3_KEY_ID": "k", "S3_SECRET": "s", "SRC_KEYS": "COMI",
                 "MODE": mode, "SLOT": slot or ("1000" if mode == "tick" else "1445"), "DAY": day}.items():
        monkeypatch.setenv(k, v)
    return sync.main(), urls


def test_failed_close_page_is_visible_repeated_and_asked_again(monkeypatch, capsys):
    store = {}
    rc, urls = run(monkeypatch, store, "20261223", "close", broken=("getAllInvestors",))
    assert rc == 1 and "::warning::investors of 20261223 not read" in capsys.readouterr().out
    assert sum("getAllInvestors" in u for u in urls) == 4          # fetch() tries twice, and the page is repeated once
    assert json.loads(store[sync.PENDING_OBJECT]) == {"investors": "20261223"}
    assert json.loads(store["status/last.json"])["extras_failed"] == ["investors"]
    rc, urls = run(monkeypatch, store, "20261224", "tick")          # the next run reads it, outside the close run
    assert rc == 0 and sum("getAllInvestors" in u for u in urls) == 1 and not any("getBlockTrades" in u for u in urls)
    assert json.loads(store[sync.PENDING_OBJECT]) == {} and "are lost" not in capsys.readouterr().out
    recs = [json.loads(x) for x in gzip.decompress(store["raw/20261224/1000.jsonl.gz"]).decode().split("\n")]
    assert [r["s"] for r in recs if r.get("k") == "investors"] == [200]


def test_what_cannot_be_read_back_is_said(monkeypatch, capsys):
    store = {sync.PENDING_OBJECT: json.dumps({"investors": "20261223", "block_trades": "20261223"}).encode()}
    rc, urls = run(monkeypatch, store, "20261224", "tick", update_date="2026-12-24T10:00:00+02:00")
    out = capsys.readouterr().out
    assert "block_trades of 20261223 are lost" in out and "investors of 20261223 are lost" in out
    assert not any("getBlockTrades" in u for u in urls) and json.loads(store[sync.PENDING_OBJECT]) == {}


def test_a_page_that_stays_refused_expires_after_the_next_session_and_is_reported_once(monkeypatch, capsys):
    store, bad, lost = {}, ("getAllInvestors",), "investors of 20261223 are lost"
    rc, _ = run(monkeypatch, store, "20261223", "close", broken=bad, code=403)                 # Wednesday: missed
    assert rc == 1 and lost not in capsys.readouterr().out
    for slot, asked in (("1000", 1), ("1005", 0), ("1030", 1)):                                # Thursday: every 30 min only
        sleeps = []
        rc, urls = run(monkeypatch, store, "20261224", "tick", broken=bad, code=403, slot=slot, sleeps=sleeps)
        assert rc == 0 and sum("getAllInvestors" in u for u in urls) == asked and sync.EXTRA_RETRY_WAIT not in sleeps
        if asked:                                                                              # asked last: nothing else is starved
            assert "getAllInvestors" in urls[-1] and any("egxindicesdetails" in u for u in urls)
        assert lost not in capsys.readouterr().out
    _, urls = run(monkeypatch, store, "20261227", "tick", broken=bad, code=403)                # Sunday: asked one last time, then given up
    assert lost in capsys.readouterr().out and sum("getAllInvestors" in u for u in urls) == 1
    assert json.loads(store[sync.PENDING_OBJECT]) == {}
    run(monkeypatch, store, "20261228", "tick", broken=bad, code=403)
    assert lost not in capsys.readouterr().out


def test_a_stale_block_trades_entry_is_removed_and_reported_once(monkeypatch, capsys):
    store = {sync.PENDING_OBJECT: json.dumps({"block_trades": "20261223"}).encode()}
    run(monkeypatch, store, "20261224", "tick")
    assert "block_trades of 20261223 are lost" in capsys.readouterr().out and json.loads(store[sync.PENDING_OBJECT]) == {}
    run(monkeypatch, store, "20261227", "tick")
    assert "are lost" not in capsys.readouterr().out


def test_a_second_failed_close_keeps_the_newer_session(monkeypatch, capsys):
    store, bad = {}, ("getAllInvestors",)
    run(monkeypatch, store, "20261223", "close", broken=bad)
    run(monkeypatch, store, "20261224", "close", broken=bad)
    assert "investors of 20261223 are lost" in capsys.readouterr().out
    assert json.loads(store[sync.PENDING_OBJECT]) == {"investors": "20261224"}
    _, urls = run(monkeypatch, store, "20261227", "tick", update_date="2026-12-24T14:29:58+02:00")    # Sunday: the 24th is still asked
    assert any("getAllInvestors" in u for u in urls) and json.loads(store[sync.PENDING_OBJECT]) == {}
    assert "are lost" not in capsys.readouterr().out
