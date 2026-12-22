# Changelog

> Format: [Keep a Changelog](https://keepachangelog.com/). Rules: `docs/DOCS_RULES.md` section 2.
> One line per change: `- [<component-id>] <added|changed|fixed|removed|deprecated|security>: <what> — <why> (YYYY-MM-DD)`.
> Only the lines a commit adds are checked; older lines are history.

## [Unreleased]
- [periodic-sync] changed: the order book of every key is pulled at every 5-minute slot (SYNC_ROTATE=0); trades of the quiet keys keep alternating — the owner asked for every stock every 5 minutes; about 49 stocks had 22-27 books of 54 (2026-12-22)
- [periodic-sync] added: after a tick, keep pulling the trades of the busy keys until the next slot and store the trades the slot file lacks in raw/<day>/h<slot>.jsonl.gz, behind HOT_TRADES (default 0), cap HOT_RPS (3/s), stop after 3 answers 429/403 — the endpoint returns the last 50 trades only, so one pull per slot loses trades (2026-12-22)
- [periodic-sync] added: daily per-company pages file raw/<day>/daily.jsonl.gz after the close file, behind AF_DAILY (default 0), with a stop after 3 answers 429/403 — the cloud pulls Arab Finance per-company pages so the PC no longer must (2026-12-18)
