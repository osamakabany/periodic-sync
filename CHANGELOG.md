# Changelog

> Format: [Keep a Changelog](https://keepachangelog.com/). Rules: `docs/DOCS_RULES.md` section 2.
> One line per change: `- [<component-id>] <added|changed|fixed|removed|deprecated|security>: <what> — <why> (YYYY-MM-DD)`.
> Only the lines a commit adds are checked; older lines are history.

## [Unreleased]
- [periodic-sync] changed: the due extra pages of a slot are asked 4 at a time, in the same order in the slot file — the 27 news pages one by one would have delayed the slot file and the hot loop (HOT_TRADES) at :00 and :30 (2026-12-23)
- [periodic-sync] added: `Feed/getAllInvestors` and `Feed/getBlockTrades` once each in the close run (two requests a day, EXTRAS entries with every = 0) — both pages serve the last session only, so a day we miss is lost; the PC importer stores them (2026-12-23)
- [periodic-sync] added: the daily run also asks the calendar window (3 days back to 30 ahead: one days-count call per month, then the days with events, at most 45 day calls, 1 s apart, stops at the first 403/429) and puts the answers in daily.jsonl.gz as `calendar_days:<YYYY-MM>` and `calendar:<YYYY-MM-DD>` — the laptop skips its own calendar pull whenever a daily file exists, so no day was stored from 2026-12-17 (2026-12-23)
- [periodic-sync] added: at the end of the daily run each disclosures answer that came back 200 and empty is asked once more (one pass, at most 150 requests, same stop and time budget) and the run record counts `disc_empty`, `disc_retry`, `disc_filled`, `disc_still_empty` — the site answered empty for 50, 54 and 73 symbols on 2026-12-20, 21 and 22 although 49 of the 73 had rows earlier (2026-12-23)
- [periodic-sync] added: 27 news pages of the Arab Finance site every 30 minutes (English latest feed, ranked and trending in both languages, page 1 of each of the 11 categories in both languages), about 297 extra requests a day — the owner wants everything the site offers; news_en keeps `lang=en`, which the site answers with the Arabic stream, so the English feed is the new latest_en (2026-12-23)
- [periodic-sync] changed: the order book of every key is pulled at every 5-minute slot (SYNC_ROTATE=0); trades of the quiet keys keep alternating — the owner asked for every stock every 5 minutes; about 49 stocks had 22-27 books of 54 (2026-12-22)
- [periodic-sync] added: after a tick, keep pulling the trades of the busy keys until the next slot and store the trades the slot file lacks in raw/<day>/h<slot>.jsonl.gz, behind HOT_TRADES (default 0), cap HOT_RPS (3/s), stop after 3 answers 429/403 — the endpoint returns the last 50 trades only, so one pull per slot loses trades (2026-12-22)
- [periodic-sync] added: daily per-company pages file raw/<day>/daily.jsonl.gz after the close file, behind AF_DAILY (default 0), with a stop after 3 answers 429/403 — the cloud pulls Arab Finance per-company pages so the PC no longer must (2026-12-18)
