# Agent notes index

Keep agent implementation memory and work records in this directory, not in the
human-facing root README.

Project skill: [`frontend-design`](skills/frontend-design/SKILL.md), installed from `anthropics/skills` (`skills/frontend-design`) with its bundled Apache-2.0 license. Use Pi `/reload` after installation, then `/skill:frontend-design` to invoke explicitly. Studio remains the user-selected visual direction; adding this skill does not change the application. Repository-wide behavior rules remain in `AGENTS.md`.

Project skill: [`simple-english`](skills/simple-english/SKILL.md), v3.0.1 from `AminBlg/SimpleEnglish` (`skills/simple-english`, commit 734fff7, MIT license bundled as LICENSE.txt). It writes plain English in the spirit of ASD-STE100 for docs and replies. The default "lite" level needs no scripts or network. Its "full" level runs `scripts/samples.py`, which downloads public sample text from the Internet Archive and GitHub. The repo's session hook and output style were not installed. Use Pi `/reload`, then `/skill:simple-english`.

- [System implementation notes](system-notes.md): material/production planning,
  MRP/MES ownership, source presence, history/schema, normalization, PDF item
  ordering, POD site snapshots, and shipping expansion notes moved from README.
- [Change notes](change-notes.md): recent decisions, changes, validation, and known
  limitations. Add future work records here or create a focused note and index it.

- [SO Planning KPI](planning-kpi.md): calendar-day definitions, legacy coverage,
  creation-date retention, read-only dashboard, navigation, and validation.

- [Purchase orders and receiving](purchase-receiving.md): POD search/detail,
  append-only receiving, workbook/manual validation, locking, and tests.

- [Item price history](pod-price-history.md): `public.item_cost` table (user-approved), loader from daily POD_*.CSV snapshots, coverage limits, initial load.

- [Quotation ledger presentation](quotation-ledger.md): orange minimum Projected_OnHand within confirmed dates, pending-date exclusion, and regression coverage.

- [Workspace sub pages in Cobalt](workspace-cobalt.md): sub pages and /planning in Cobalt; shared cobalt.css tokens, workspace_nav brand header, workspace.css rewrite, quote-ledger nowrap, reloader/CRLF/cache gotchas.

- [Homepage Snoopy companion](home-companion.md): scoped live-homepage reactions, optional break interaction, reduced motion, timer lifecycle and validation.

- [Studio homepage demo](studio-home-demo.md): standalone Studio opening-screen preview, real module/search links, validation, and integration limitations; live homepage unchanged.

- [Studio KPI UI pilot](studio-kpi-ui.md): user-selected Hallmark Studio direction, page-scoped restyle, browser checks, and known test/lint limitations.

- [Safety-stock continuous improvement](safety-stock-improvement.md): Markdown-only roadmap and project memory, SO Planning KPI outcome measurement, proposed milestones, and open decisions. Do not connect to Notion for this project.

Read the relevant notes before making related changes, then verify current code.
Historical schema commands are not authorization to create database tables.
Never put credentials, secret configuration values, or private business exports
in this directory.
