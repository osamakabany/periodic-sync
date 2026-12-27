"""Offline tests of the fall back after a refusal: a faked 429, then the next run of the same day, then the next day."""
import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync   # noqa: E402
import watch  # noqa: E402
import test_hot  # noqa: E402

DAY, OBJ = test_hot.DAY, "status/refused.json"


def run(monkeypatch, store, day=DAY, refuse=None):
    """One tick with HOT_TRADES=1 over a store that lasts between runs. refuse(url, after_slot_file) -> status or None.
    Returns (puts, urls asked, the fallback argument the hot loop got: None = the loop did not start)."""
    puts, urls, got = {}, [], []
    real_hot = sync.run_hot

    def spy(*a):
        got.append(a[-1])
        return real_hot(*a)

    with monkeypatch.context() as m:
        m.setattr(sync, "run_hot", spy)
        clock = [test_hot.T0]

        def fake(req, timeout=None):
            url = req.full_url
            clock[0] += 0.01
            if url.startswith(test_hot.S3):
                key = url.split("/bkt/", 1)[1]
                if req.get_method() == "PUT":
                    puts[key] = store[key] = req.data
                    return test_hot.Resp(200, "")
                if key == "cfg/keys.json":
                    return test_hot.Resp(200, json.dumps({"all": ["AAAA", "SLOW"], "prio": []}))
                if key in store:
                    r = test_hot.Resp(200, "")
                    r._b = store[key]
                    return r
                raise urllib.error.HTTPError(url, 404, "", {}, None)
            urls.append(url)
            status = refuse(url, any(k.startswith("raw/") for k in puts)) if refuse else None
            if status:
                raise urllib.error.HTTPError(url, status, "", {}, None)
            if url.endswith("/marketwatch"):
                return test_hot.Resp(200, json.dumps(test_hot.MW))
            if "symboltrades" in url:
                return test_hot.Resp(200, json.dumps(test_hot.tape(clock[0], url.split("symbolCode=")[1])))
            return test_hot.Resp(200, "[]")

        m.setattr(sync.urllib.request, "urlopen", fake)
        m.setattr(sync.random, "random", lambda: 0.5)
        m.setattr(sync.time, "time", lambda: clock[0])
        m.setattr(sync.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
        for k, v in {"S3_ENDPOINT": test_hot.S3, "S3_BUCKET": "bkt", "S3_KEY_ID": "k", "S3_SECRET": "s", "MODE": "tick",
                     "SLOT": "1025", "DAY": day, "SYNC_WORKERS": "1", "HOT_WORKERS": "1", "HOT_TRADES": "1"}.items():
            m.setenv(k, v)
        sync.main()
    return puts, urls, got[0] if got else None


def trades_429_after_slot_file(url, after):
    return 429 if after and "symboltrades" in url else None


def test_429_is_recorded_and_later_runs_of_the_day_use_the_old_rules(monkeypatch):
    store = {}
    puts, urls, got = run(monkeypatch, store, refuse=trades_429_after_slot_file)
    rec = json.loads(puts[OBJ])
    assert got is False and (rec["day"], rec["code"], rec["page"]) == (DAY, 429, "Feed/symboltrades")
    assert sum("symboltrades" in u for u in urls) == 2        # AAAA in the slot pass (SLOW is off turn), then one refused hot pull and no more
    puts, urls, got = run(monkeypatch, store)                 # the next run, nothing refused
    assert got is True and OBJ not in puts                    # the first record of the day is kept
    assert json.loads(puts["status/last.json"])["refused"] == rec
    puts, _, got = run(monkeypatch, store, day="20261220")    # another day: the normal rules again
    assert got is False and "refused" not in json.loads(puts["status/last.json"])


def test_a_refusal_in_the_slot_pass_is_asked_once_and_starts_no_hot_loop(monkeypatch):
    for status in (429, 403, 401):
        puts, urls, got = run(monkeypatch, {}, refuse=lambda u, after: status if "symboltrades" in u and "EGS2" in u else None)
        assert got is None and json.loads(puts[OBJ])["code"] == status
        assert sum("EGS2" in u and "symboltrades" in u for u in urls) == 1
        assert json.loads(puts["status/last.json"])["refused"]["code"] == status
    puts, _, got = run(monkeypatch, {}, refuse=lambda u, after: 403 if u.endswith("/marketwatch") else None)
    assert got is None and json.loads(puts[OBJ])["page"] == "Feed/marketwatch"


def test_fall_back_drops_the_opening_minutes_rule(monkeypatch):
    seen = []
    monkeypatch.setattr(sync, "hot_due", lambda *a: seen.append(1) or float("inf"))
    store = {OBJ: json.dumps({"day": DAY, "code": 429}).encode()}
    run(monkeypatch, store)
    assert not seen
    run(monkeypatch, {})
    assert seen


def test_watch_sends_the_refusal_once(monkeypatch):
    store = {OBJ: json.dumps({"day": DAY, "slot": "1010", "t": 1000, "code": 429, "page": "Feed/symboltrades"}).encode()}
    sent = []

    def req(cfg, method, key, body=b"", query=""):
        if method == "PUT":
            store[key] = body
            return 200, b""
        return 200, store[key]

    monkeypatch.setattr(sync, "store_request", req)
    monkeypatch.setattr(watch, "telegram", lambda text: sent.append(text) or True)
    watch.alert_refused({}, 1100, "")
    watch.alert_refused({}, 5000, "")
    assert len(sent) == 1 and "http=429" in sent[0]
