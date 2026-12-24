"""Offline test of the news pages in EXTRAS (2026-12-23): which pages, how often, the exact paths the site's own pages use."""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import sync  # noqa: E402

CATEGORIES = (1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12)
NEW = (["latest_en", "ranked_ar", "ranked_en", "trending_ar", "trending_en"]
       + [f"newscat_{c}_{lang}" for lang in ("ar", "en") for c in CATEGORIES])


def test_news_pages_are_pulled_every_30_minutes_and_the_old_rows_are_unchanged():
    assert len(NEW) == 27 and all(n in sync.EXTRAS and sync.EXTRAS[n][1] == 6 for n in NEW)
    # the paths the site's own pages send: boolean language, 12 articles on page 1 of a category
    assert sync.EXTRAS["latest_en"][0] == "Home/latestNews?lang=false&num=10"
    assert sync.EXTRAS["ranked_en"][0] == "Home/RankedNews?isarabic=false&num=10"
    assert sync.EXTRAS["trending_ar"][0] == "Home/TrendingNews?lang=true&take=10"
    assert sync.EXTRAS["newscat_12_ar"][0] == "Home/NewsByCategory?lang=true&categoryId=12&page=1&take=12"
    assert sync.EXTRAS["newscat_2_en"][0] == "Home/NewsByCategory?lang=false&categoryId=2&page=1&take=12"
    assert "newscat_10_ar" not in sync.EXTRAS     # the site has no category 10
    # due at :00 and :30 of a tick, never between, always in close mode
    assert set(NEW) <= set(sync.extras_due("1000", "tick")) and set(NEW) <= set(sync.extras_due("1430", "tick"))
    assert not set(NEW) & set(sync.extras_due("1005", "tick")) and not set(NEW) & set(sync.extras_due("1035", "tick"))
    assert set(NEW) <= set(sync.extras_due("1445", "close"))
    # extra requests a day: ticks 10:00-14:45 plus the close run
    slots = [f"{m // 60:02d}{m % 60:02d}" for m in range(10 * 60, 14 * 60 + 46, 5)]
    per_day = sum(len(set(NEW) & set(sync.extras_due(s, "tick"))) for s in slots) + len(NEW)
    assert per_day == 27 * 11
    # the 13 rows that ran before keep their names, paths and order (the new ones come after them)
    names = list(sync.EXTRAS)
    assert names[:13] == ["egx_indices", "world_indices", "metal_energy", "gold", "commodities", "fx_usd", "fx_egp", "policy_rate",
                          "news_ar", "news_en", "sectors", "companies", "calendar_today"]
    assert sync.EXTRAS["news_en"][0] == "Home/latestNews?lang=en" and sync.EXTRAS["policy_rate"] == ("Home/GetInterestrate", 6)


def test_due_extras_are_asked_four_at_a_time_in_the_same_order_and_a_failed_page_stays_502(monkeypatch):
    names = sync.extras_due("1000", "tick")                      # a :00 slot: the 13 older pages that are due plus the 27 news pages
    assert len(names) >= 27 + 8 and len(set(names)) == len(names)
    live, peak, lock = [0], [0], threading.Lock()

    def fake_fetch(url, timeout=25, no_retry=()):
        with lock:
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        time.sleep(0.01)
        with lock:
            live[0] -= 1
        if "Home/RankedNews?isarabic=true" in url:
            raise OSError("boom")                                # a request that dies
        if "Home/TrendingNews?lang=true" in url:
            return 200, "not json"                               # an answer that is not JSON
        if "Home/TrendingNews?lang=false" in url:
            return 500, ""                                       # a server error keeps its own status
        return 200, "[1]"
    monkeypatch.setattr(sync, "fetch", fake_fetch)
    recs = sync.fetch_extras("https://x/api/", names, "2026-12-23")
    assert [r["k"] for r in recs] == names and all(r["p"] == "x" for r in recs)          # the order of the slot file is unchanged
    assert 1 < peak[0] <= 4 and sync.EXTRA_WORKERS == 4                                    # in parallel, never more than 4 at once
    by = {r["k"]: r for r in recs}
    assert [(by[n]["s"], by[n]["b"]) for n in ("ranked_ar", "trending_ar")] == [(502, ""), (502, "")] and (by["trending_en"]["s"], by["trending_en"]["b"]) == (500, "")
    assert all(r["s"] == 200 and r["b"] == "[1]" for n, r in by.items() if n not in ("ranked_ar", "trending_ar", "trending_en"))
    assert sync.fetch_extras("https://x/api/", [], "2026-12-23") == []


def test_the_first_refusal_stops_the_extra_pages(monkeypatch):
    for code in (401, 403, 429):
        asked = []

        def fake_fetch(url, timeout=25, no_retry=(), code=code):
            assert code in no_retry                              # a refusal is never retried
            asked.append(url)
            return code, ""
        monkeypatch.setattr(sync, "fetch", fake_fetch)
        names = sync.extras_due("1445", "close")
        recs = sync.fetch_extras("https://x/api/", names, "2026-12-23", workers=1)
        assert len(asked) == 1 and [(r["k"], r["s"]) for r in recs] == [("block_trades", code)]
