"""Offline tests of the hot trades loop in sync.py. A fake clock and a fake urlopen answer the site and the object store."""
import gzip
import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

S3 = "https://store.test"
DAY, T0 = "20261217", 1797506700.0   # 2026-12-17, a session morning (UTC seconds)
MW = [{"Reuters": "AAAA.CA", "SYMBOL_CODE": "EGS1", "TOTAL_TRADES": 9000}, {"Reuters": "SLOW.CA", "SYMBOL_CODE": "EGS2", "TOTAL_TRADES": 10}]


class Resp:
    def __init__(self, status, body):
        self.status, self._b = status, body.encode("utf-8")

    def read(self):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def tape(now, isin):
    """The last 50 trades of a key at `now`: one trade a second for EGS1, a single old one for the slow key."""
    last = int(now - T0) + 1000
    nums = range(last, last - 50, -1) if isin == "EGS1" else [1]
    return [{"TICKET_NUMBER": f"{DAY}-{n:012d}", "EXEC_TIME": f"2026-12-17T{10 + n // 3600:02d}:{n // 60 % 60:02d}:{n % 60:02d}",
             "VOLUME_TRADED": 1, "TRADE_PRICE": 2.5, "BUY_ORDER_NUMBER": "7", "SELL_ORDER_NUMBER": "8"} for n in nums]


def run(monkeypatch, hot, status=200, mode="tick"):
    """sync.main() with a fake clock. Returns (rc, puts, trade urls pulled after the slot file was stored)."""
    clock, puts, late = [T0], {}, []

    def fake(req, timeout=None):
        url = req.full_url
        clock[0] += 0.01
        if url.startswith(S3):
            key = url.split("/bkt/", 1)[1]
            if req.get_method() == "PUT":
                puts[key] = req.data
                return Resp(200, "")
            if key == "cfg/keys.json":
                return Resp(200, json.dumps({"all": ["AAAA", "SLOW"], "prio": []}))
            raise urllib.error.HTTPError(url, 404, "", {}, None)
        if url.endswith("/marketwatch"):
            return Resp(200, json.dumps(MW))
        if "symboltrades" in url:
            if puts:
                late.append(url)
                if status != 200:
                    raise urllib.error.HTTPError(url, status, "", {}, None)
            return Resp(200, json.dumps(tape(clock[0], url.split("symbolCode=")[1])))
        if "getAllInvestors" in url:       # a close run waits for the day's final stamp
            return Resp(200, json.dumps({"Update_Date": f"{DAY[:4]}-{DAY[4:6]}-{DAY[6:]}T14:29:59+02:00", "Index": []}))
        return Resp(200, "[]")

    monkeypatch.setattr(sync.urllib.request, "urlopen", fake)
    monkeypatch.setattr(sync.random, "random", lambda: 0.5)   # the jitter moves the fake clock: the same in every run
    monkeypatch.setattr(sync.time, "time", lambda: clock[0])
    monkeypatch.setattr(sync.time, "sleep", lambda s: clock.__setitem__(0, clock[0] + s))
    for k, v in {"S3_ENDPOINT": S3, "S3_BUCKET": "bkt", "S3_KEY_ID": "k", "S3_SECRET": "s", "MODE": mode, "SLOT": "1025",
                 "DAY": DAY, "SYNC_WORKERS": "1", "HOT_WORKERS": "1", "HOT_TRADES": hot}.items():
        monkeypatch.setenv(k, v)
    return sync.main(), puts, late


def lines(blob):
    return [json.loads(x) for x in gzip.decompress(blob).decode("utf-8").split("\n")]


def test_switch_leaves_slot_file_identical_and_adds_new_tickets_once(monkeypatch):
    rc_off, off, urls_off = run(monkeypatch, "0")
    rc_on, on, urls_on = run(monkeypatch, "1")
    slot, hot = f"raw/{DAY}/1025.jsonl.gz", f"raw/{DAY}/h1025.jsonl.gz"
    assert rc_off == rc_on == 0 and not urls_off and on[slot] == off[slot] and on["status/last.json"] == off["status/last.json"]
    record = ["status/tape.json.gz", f"status/gaps_{DAY}.json"]
    assert list(off) == [slot, *record, "status/last.json"] and list(on) == [slot, *record, "status/last.json", hot]
    meta, rec = lines(on[hot])
    got = [x["TICKET_NUMBER"] for x in json.loads(rec["b"])]
    normal = {x["TICKET_NUMBER"] for r in lines(on[slot])[1:] if r["p"] == "b" for x in json.loads(r["b"])}
    assert meta["mode"] == "hot" and rec["k"] == "AAAA" and len(got) == len(set(got)) and not set(got) & normal
    assert len(got) > 200 and all("EGS2" not in u for u in urls_on)           # ~1 trade/s for 285 s; the slow key is left alone
    assert set(json.loads(rec["b"])[0]) == set(tape(T0, "EGS1")[0])           # original fields, unchanged
    assert 8 <= len(urls_on) <= 15                                            # one pull per ~20 s, not as fast as the cap


def test_429_stops_the_loop_and_keeps_the_exit_code(monkeypatch, capsys):
    rc, puts, urls = run(monkeypatch, "1", status=429)
    assert rc == 0 and len(urls) == 1 and f"raw/{DAY}/h1025.jsonl.gz" not in puts
    assert "::warning::hot loop stopped after 1" in capsys.readouterr().out


def test_close_mode_has_no_hot_loop(monkeypatch):
    rc, puts, _ = run(monkeypatch, "1", mode="close")
    assert rc == 0 and list(puts) == [f"raw/{DAY}/close.jsonl.gz", "status/tape.json.gz", f"status/gaps_{DAY}.json", "status/last.json"]
