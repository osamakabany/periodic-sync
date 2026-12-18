# Changelog

> Format: [Keep a Changelog](https://keepachangelog.com/). Rules: `docs/DOCS_RULES.md` section 2.
> One line per change: `- [<component-id>] <added|changed|fixed|removed|deprecated|security>: <what> — <why> (YYYY-MM-DD)`.
> Only the lines a commit adds are checked; older lines are history.

## [Unreleased]
- [periodic-sync] added: daily per-company pages file raw/<day>/daily.jsonl.gz after the close file, behind AF_DAILY (default 0), with a stop after 3 answers 429/403 — the cloud pulls Arab Finance per-company pages so the PC no longer must (2026-12-18)
