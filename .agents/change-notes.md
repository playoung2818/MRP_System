# Change notes

Record agent decisions, implementation context, validation, and unresolved work
here (or in focused notes linked from INDEX.md), not in the human-facing README.
Do not treat test results below as a current production audit.

## Woodstock moved beside Snoopy

- User asked for Woodstock in the right corner, blended in like Snoopy. `#home-daily` and the dialog moved to the
  topbar (`.home-figures`, home.css v46): no frame at rest, Snoopy's wash on hover. Also shown on order views now.
- Woodstock is 28px tall (home.css v47): user wants him about 40% of Snoopy by head width, as in the comics.
- Do not put a transform or opacity on `.home-daily`: it isolates the multiply blend and the white box returns.
- At 599px and below the greeting takes its own line and Snoopy's balloon uses px offsets from the topbar.

## Daily Update as a small homepage window

- User asked for no sidebar and a small window on the homepage. Woodstock now opens a `<dialog>` holding
  `/daily-update` in an iframe (`static/home-daily.js`, home.css v45). The same page still works on its own.
- `html.in-window` hides the page title. The frame posts its height, Escape, and "imported" to the homepage;
  closing after an import reloads the homepage so its data is current.
- One column: four file rows, one result sentence, new shortages; everything else is folded.
  This replaces the four-slot, full-page layout described below.
- Checked end to end in Chrome with a fake ETL. Full-page version: `.agents/backups/*.full-page-2026-12-29`.

## Homepage Daily Update button

- User asked for `static/Woodstock.webp` as a homepage button to `/daily-update`. Added `.home-daily` beside
  Open planning in `INDEX_TPL` (home.css v44), not in the sidebar: tests require exactly three modules there.
- The image has an opaque white background; `mix-blend-mode: multiply` on a near-white key hides it.
- The live site runs under gunicorn, which caches templates and ui.py: send HUP to the master to show changes.
- Previous files: `.agents/backups/ui.2026-12-29.py`, `.agents/backups/home.2026-12-29.css`.

## Daily Update page redesign (frontend only)

- User scoped this to frontend design. No change to `daily_update.py`, the ETL, matching or the database.
- `templates/daily_update.html` rewritten in Cobalt (`body.planning-page.daily-page`), with new
  `static/daily-update.css` and `static/daily-update.js`. Previous template:
  `.agents/backups/daily_update.2026-12-29.html` (the repo root is not a git repository).
- Four file slots show the date in each filename. A second file of the same kind replaces the first; unknown
  files are left out with a message. Different QuickBooks dates give a warning, not a block.
- The JS reads the shortage tables back out of the ETL's printed log. If the headings or columns printed by
  `cli/etl.py` change, update `summarize()`; if the overview table is missing, the full log opens instead.
- User decisions: keep one-by-one review, manual blocker entry and the two planning steps.
- Open, not implemented: HQ inbound parts come from schedule descriptions, and 30 of 358 POD+item pairs did not
  match QuickBooks on the 12-23 files. Proposal: QuickBooks POD for item/qty, HQ schedule for dates only.

## Daily Update web import (replaces running the ETL CLI by hand)

- Planning sidebars (`lt_planning.html`, `planning_kpi.html`) now have a Data
  section linking to `/daily-update` (it was only reachable by URL / its own page).
- New page `/daily-update` (`Webpage/daily_update.py`, `templates/daily_update.html`).
  Users drop, paste or choose `Open Sales Order_*.CSV`, `WH01S_*.CSV`, `POD_*.CSV`
  and optionally `NTA_Shipping schedule_*.xlsx`. The last shipping schedule is kept
  in `data/daily_update/shipping/` and reused. One run at a time, in a background
  thread; the page polls `/daily-update/status/<id>` and shows CLI prints and logs.
  Runs (inputs, `output.txt`, `status.json`) are kept in `data/daily_update/runs/`
  (90 newest). On success the site reloads its cached tables. No new DB tables.
- `etl.main(files=None)` and `extract_inputs(files=None)` accept explicit paths; the
  CLI still uses `runtime/paths.py`. The six table replacements now run in ONE
  transaction (`write_to_db(..., conn=)` with savepoints). Verified on PostgreSQL
  that pandas `to_sql` inside the caller's transaction rolls back.
- `configure_cli_logging()` moved under `__main__` so importing ETL in the web app
  does not touch root logging. `REPORT_DIR` is absolute (package `reports/`).
- `_refresh_pdf_orders` reads `FILE_WATCHER_SCRIPT` (default: old Windows path) and
  skips with a warning when the script is missing (Linux until File_Watcher moves).
- Not linked from the homepage sidebar: tests require exactly three modules there.
- Validation: `tests/test_daily_update_web.py` (fake ETL, 7 passed),
  `tests/test_etl_pdf_refresh.py` updated (3 passed). Full suite: 7 failures + 1
  collection error, all pre-existing. No real ETL run yet: no CSV inputs on the server.

## Production planning creation-date sort

- Needs Production Planning now sorts by displayed SO Created Date ascending
  (oldest first), with missing/placeholder dates last and SO number breaking ties.
  Applies to search results while that tab is active; Material Review retains
  its ship-date ordering. No database writes or schema changes.
- Validation: `python -m pytest tests/test_lt_planning.py -q` from
  `MRP_System 3.0`: 56 passed, including creation-date ordering, ties, unknown
  dates, search, and preservation of Material Review ordering.

## Homepage appearance refinement

- Scope is presentation only. The white sidebar, Snoopy search, existing module
  links, Planning action, alert labels, and stock calculations remain unchanged.
- Consolidated homepage CSS removes obsolete glass/gradient overrides. Increased
  text sizes, aligned spacing, and added consistent outline SVG navigation icons.
- Alert links now occupy the whole row. Repeated System labels are removed.
  Snoopy has a visible search hint, but the search form stays hidden until clicked.
- Mobile navigation uses three visible module cells. Tablet header height no
  longer stretches to fill unused screen space. Fixed mobile horizontal overflow.
- Added a keyboard skip link, English document language, explicit image size,
  larger close control, focus styling, and reduced-motion support.
- Validation: 16 focused UI/stock-coverage tests and 14 subtests passed. Chromium
  fixture checks covered widths 320, 390, 820, 1440, and 1920, plus 200% text.
  Checked search focus/suggestions/GET submission and Escape, close, and outside
  click; empty, long-label, customer, and SO states had no page overflow or JS errors.
  Primary text/control contrast pairs exceed 4.5:1. Design scan reported no findings.
- Browser previews used synthetic fixtures and never imported the DB-backed
  server. No database access, ETL execution, deployment, or remote push occurred.

## Assigned SOs with placeholder ship dates

- Added live homepage alert and `/dashboard/assigned_unknown_ship_dates` detail
  for distinct SOs with any imported wo_structured Ship Date in calendar year
  2099 and a current nonnull production_overrides.production_date. Uses current
  overrides rather than historical planning assignments; no schema/data writes.
- Pure comparison in `Webpage/assigned_ship_dates.py`; detail shows customer,
  assigned production date, and distinct placeholder ship dates. SO links open
  homepage lookup. Removed four-alert truncation so additional metrics stay visible.
- Validation: 8 focused comparison/negative-inventory/coverage tests passed;
  live detail renders and homepage currently shows 5 qualifying SOs.

## Inventory summary rows excluded at ETL entry

- Inventory extraction previously allowed report labels such as `Total CPU`
  into inventory_status. Added shared `exclude_inventory_summary_rows` at CSV
  ingestion and as a defensive guard in transform_inventory before normalization.
- Filters case-insensitive leading Total, Subtotal/Sub Total, and Grand Total
  labels on Part_Number or raw Unnamed: 0. Preserves part names containing
  `total` elsewhere and words such as TOTALIZER. Does not alter source files.
- Validation: 21 focused summary-filter, execution-metric, and extraction tests
  passed. Broader run: 44 passed, 2 unrelated failures (hardcoded old inventory
  filename assertion and mixed-site drop-ship SO expectation). Initial root-level
  test attempt failed package imports; rerun from MRP_System 3.0.
- No ETL execution or database mutation performed. Existing stored summary rows
  remain until an authorized normal ETL refresh; this code change alone does
  not remove them from the loaded web snapshot.

## Homepage stock coverage alert

- Added read-only item-level coverage exceptions from `INVENTORY_STATUS`, not
  repeated SO lines. Uses Available + On PO strictly below Sales/Week or above
  4 × Sales/Week. Only Sales/Week >= 0.2 is considered (inclusive minimum).
  Coverage boundary equality and missing/nonfinite inputs are excluded.
  No database changes.
- Homepage alert links to `/dashboard/stock_coverage`, showing quantities,
  thresholds, status, and existing global-search item links. Pure helper lives
  in `Webpage/stock_coverage.py`; duplicates are counted once by Part_Number.
- Validation: 15 focused read-only tests passed; live homepage/detail render.
  Asset regression now limits the Snoopy image check to image extensions so
  the standalone pet-demo HTML is not mistaken for an extra figure asset.

## Snoopy search and sidebar refinement

- Live homepage sidebar is now solid white; earlier light-blue/glass treatments
  remain only in preview assets or overridden CSS.
- Removed the live homepage top header and greeting subtitle. Search is hidden
  initially and opens in a speech bubble when Snoopy is clicked. Existing GET
  search route and autocomplete IDs are retained; this is not an AI chat API.
- `home-search.js` handles focus, expanded state, close button, Escape,
  outside click, and focus leaving the control. Responsive bubble styling is
  in `home.css`; greeting and Snoopy remain visible.
- Validation: 10 database-independent UI tests passed; live `/` HTML includes
  hidden Snoopy search and no top header. Browser visual checks not performed.

## Default homepage operations design

- Promoted the operations-dashboard concept to the existing `/` INDEX_TPL;
  no redirect to the sample demo and no new database objects or writes.
- Added `Webpage/static/home.css`: liquid-glass sidebar with opaque fallback,
  top-right global search (existing autocomplete IDs retained), larger Snoopy
  and existing time-based greeting, Planning button in main content only.
- No Overview navigation or Quick Access section. Uses existing live alerts
  and loaded timestamp, not the standalone demo's illustrative KPI counts.
  Existing SO/customer results and item-detail functionality remain in place.
- Standalone preview remains at `/static/operations-dashboard-demo.html`.
- Validation: 10 database-independent web UI asset tests passed; live GET `/`
  at 192.168.60.215:5002 serves the new stylesheet and Planning button without
  Overview labels. No browser visual or end-to-end workflow check performed.

## Blocking-item quantity display

- Planning and Planning KPI format saved blocker uncovered/required quantities
  as integers (`8 / 10`, not `8.0 / 10.0`). Display-only template change; saved
  reviews and calculation values are unchanged.
- Validation: all 9 web UI asset tests passed, including float-to-integer display
  coverage for both templates.

## Operational table names standardized

- User authorized five in-place renames: Item Info → item_info, NT Shipping
  Schedule → hq_shipping_schedule, Open_Purchase_Orders → open_purchase_orders,
  WO Details → wo_details, combined_wo_outgoing_form_filing → outgoing_records.
  The user's copied list included so_material_readiness, but prior retirement was
  preserved; it was not recreated.
- Added preview/apply CLI `mrp_system.cli.rename_operational_tables`. Checks all
  pairs for collisions/missing tables before DDL; apply uses one transaction,
  bounded lock/statement timeouts, locks tables, and verifies OIDs/row counts.
  Applied successfully; all five kept their identities and counts. No copying,
  new tables, column renames, or business-row changes.
- Updated MRP ETL config/contracts, Planning/review/staging/WO queries, purchase
  lookup/receiving queries, item-info source label and relevant tests. Updated
  external MES model/startup/migration SQL and tests/docs. Receiving Log WO and
  outgoing queries also updated; its unrelated pre-existing changes preserved.
  File_Watcher retirement messages/docs aligned with wo_details.
- No stored routines or pgAgent job bodies matched the old names. A Desktop
  source search found no additional executable references; migration mapping
  intentionally retains legacy names. Updated a stale notebook comment.
- Validation: 177 focused MRP tests and 9 File_Watcher tests passed. Live MRP
  home/Planning/purchase/item-info pages returned 200. All MES model SELECTs
  succeed against live schema; MES home/planning/generated routes return 200
  using a read-only DB-backed Flask client without startup DDL. Receiving WO
  lookups/model queries and outgoing_records SELECT succeed read-only. Syntax
  checks passed for MES and Receiving. Full ETL and table-creating tests not run.
- Live service caveat: MRP debug reload has picked up changes. MES port 5001 was
  unavailable. Receiving runs without a reloader and needs restarting; Process
  Compose control API was not reachable at the required LAN address/port 8080,
  so supervisor/service state was not altered.

## so_material_readiness retired

- User authorized retirement. Removed the ETL refresh import/call and deleted
  `mrp_system/ledger/material_readiness.py` plus its SQL query. Deleted external
  `MES/app/material_readiness.py` (unused read helper).
- Dropped `public.so_material_readiness` with RESTRICT and bounded lock/statement
  timeouts. Verified `to_regclass` returns NULL afterward. No replacement or
  backup tables created; manual review history and workflow data untouched.
- No remaining references in application Python/SQL/HTML across MRP and MES.
  Added regression tests preventing ETL reintroduction of the retired producer.
- Validation: 16 focused tests passed (retirement, UI, PDF scan, quotation
  blockers); all 20 remaining MES app Python files parse. No full ETL execution,
  database-creating test suites, service restart, or end-to-end UI run performed.
- Deploy/restart or reload long-running processes as needed: an ETL process that
  imported the old producer before removal can still hold that code in memory.

## so_material_readiness retirement impact audit

- Read-only MRP/MES source and live catalog audit: ETL calls
  `refresh_material_readiness()` after ledger writes/SO staging. Refresher has
  CREATE TABLE IF NOT EXISTS and repopulates the table, so dropping it alone
  normally causes recreation on the next successful refresh. Refresh failures
  are caught/logged by ETL after core outputs have already been saved.
- Planning material suggestions use `lt_materials.material_context`; blockers
  use `mrp_review_history`; KPI uses the linked review; quotation uses latest
  review blockers. None require this calculated snapshot.
- MES has `app/material_readiness.py::load_material_readiness` but no source
  callers/imports found. Helper handles a missing table with an unavailable
  result. No matching ORM model or active scheduling/release dependency found.
- Live catalog: no incoming/outgoing FKs, dependent views/materialized views,
  custom triggers, routine bodies mentioning the table, or pgAgent step bodies
  mentioning table/refresher. Catalog dependencies were internal objects only.
  This does not prove absence of external ad hoc reports or indirect scripts.
- No database/schema/business-data changes made. Recommended retirement order:
  disable ETL producer, remove unused MES helper, verify external consumers,
  explicitly authorize/drop table without CASCADE, validate next ETL and UIs.

## File_Watcher empty-PDF retry fix

- Updated external `File_Watcher/file_watcher.py` and
  `functions/Data_Loader.py`: completion requires usable product items, not merely
  nonempty JSON. Empty extractions retry and can be replaced; valid existing
  sequences are preserved. No schema changes.
- Parser examines all tables and finds required columns by normalized header
  names, tolerating extra columns, header spacing/case, and title rows. Warehouse
  filtering trims whitespace and normalizes case. Empty extraction paths emit
  diagnostics for missing tables, missing warehouse rows, or missing products.
- External regression tests cover parser order/repeated rows, exclusions, empty
  diagnostics, successful retry persistence, preservation of valid data, and scan
  retry/skip decisions. All 9 watcher tests passed from its project directory.
- Did not run the live watcher/ETL or change business rows; the investigated PDF's
  UNC path remains inaccessible from this session. Next ETL scan retries empties;
  actual document extraction success remains to be verified.

## PDF item ordering investigation — empty extracted items

- Read-only investigation found a non-null PDF extraction payload with an empty
  items array. `fetch_pdf_orders_df_from_DB()` emits a blank product reference;
  `reorder_so_items()` ignores the blank key and preserves source ordering.
- External File_Watcher `manual_scan_all_files()` skips any truthy extracted_data
  payload, even when items is empty. `load_pdf_file()` likewise only replaces a
  falsey payload. Re-running the new ETL scan does not repair these records.
- External PDF parser accepts a narrow table-header shape and filters Site to WH;
  these are possible empty-extraction causes, not confirmed for the investigated
  document. Opening its stored UNC path failed with OSError (invalid argument),
  so the actual PDF layout could not be verified.
- No business data or external watcher code changed. A repair needs successful
  extraction first, then a guarded refresh of empty payloads before ETL restaging.

## Quotation lookup — Planning blockers as Waiting_Item

- `Webpage/quotation_blockers.py` reads the latest saved `mrp_review_history`
  blockers per QB Num using the same assessed_at/id ordering as `/planning`.
  `Waiting_Item` now lists these distinct sorted item names, not inventory
  Component_Status Waiting/Shortage rows. No schema changes or writes.
- Read blocker data on every quotation request, including cached ledger views;
  copy rows so review values never become stale ledger-cache content.
- Explicit empty review displays `{}`; a nonempty QB Num without a review shows
  `Not reviewed`; blank QB Num displays `{}`. IN rows always show a blank
  Waiting_Item and their QB numbers are excluded from blocker lookups.
  Database errors return 503 rather
  than falsely showing no blockers or falling back to inventory statuses.
- Validation: 2 blocker unit tests, 8 UI tests, and the cached-ATP pytest passed.
  Tests use mocked database reads; no live database validation performed.

## Quotation lookup — ledger columns

- Removed `NAV_before` and `NAV_after` from the quotation timeline display in
  `Webpage/server.py`; underlying ledger data and Projected_OnHand are unchanged.

## Quotation lookup — pending-date zone

- `Webpage/ui.py`: distinguish timeline dates at or after `2099-12-31`
  with an `Unconfirmed dates` divider, gray row backgrounds, and a gray left
  border (updated per user preference). Original
  dates, quantities, chronological order, and projected-minimum cells remain.
- Classification uses the timeline's existing ISO-formatted date strings;
  dates earlier in 2099 are not classified as pending. Legacy `Lead Time Pending`
  display text is also recognized.
- Validation: `python -m unittest discover -s 'MRP_System 3.0/tests' -p test_web_ui_assets.py`
  passed (7 tests), including cutoff, later dates, pending-only and empty results.

## 2026-10-22 — Documentation policy

- User requested that accumulated implementation notes be removed from README.
- Moved the sections from `Manual LT planning workspace` through `Remark`,
  including normalization, PDF-only ordering, and POD site snapshots, into
  `system-notes.md`. Existing descriptions were retained, not freshly audited.
- Root `AGENTS.md` now directs agent memory/work records to `.agents/` and keeps
  README reserved for human-facing usage/setup documentation.
- Known historical wording in the moved snapshot: the sidebar description and
  manual blocker-reason input description are stale. Current Planning sidebar
  does not link directly to stages; manual blocking-reason inputs were removed.
  Verify code before relying on other UI descriptions or schema commands.

## 2026-10-22 — Local service endpoints

- Use `192.168.60.215`, not loopback names/addresses, for local service URLs and
  connectivity checks; preserve the intended ports and paths.
- MRP MES quantity API default:
  `http://192.168.60.215:5001/api/wo-quantities`.
  `MES_WO_QUANTITIES_URL` still supports an explicit endpoint override.
- Local MRP database host was aligned to the same IP, preserving port 5432 and
  existing credentials. No secret configuration values are recorded here.
- MRP web port is 5002. Preserve `0.0.0.0` as the server bind address so the LAN
  address remains reachable; it is not a client URL.
- MES must be running before ETL. Do not assume zero WO/WIP quantities when its
  API cannot be reached. Earlier connection checks found port 5001 unavailable;
  that was a point-in-time observation, not a permanent service status.

## 2026-10-22 — Shared CLI report presentation

- `mrp_system/runtime/cli_reports.py::format_cli_table(report, columns=None)`
  provides the shared left-aligned ASCII-bordered DataFrame formatter.
- Preserves row order and values; no DataFrame index or row truncation. Optional
  columns select/order displayed fields. Missing values are blank, and embedded
  tabs/newlines are sanitized. No extra formatting dependency was introduced.
- Used for partial-shipment SO/customer lists, violation overview/change counts,
  new/resolved/changed violation details, and loaded-database-table row counts.
- Removed the dedicated `format_partial_shipment_report` function. Reconciliation
  still happens at item/site level internally; display is unique QB Num/Customer
  rows, not all partially shipped SOs regardless of reconciliation.
- `runtime/console_logging.py` supplies aligned timestamp/severity/message output:
  bold cyan INFO, yellow WARNING, red ERROR, secondary timestamps. Supports
  Windows ANSI console enabling; redirected output stays plain. `NO_COLOR`
  disables color. Tracebacks are retained.

## 2026-10-22 — Violation output and pandas warning cleanup

- Overview is now a Metric/Value table; last-run comparison is a
  Current/Previous/New/Resolved/Changed table using the shared formatter.
- Sort both comparison MultiIndexes before tuple lookups. Duplicate-key handling
  retains the existing first-row comparison rule. Baseline snapshots and
  new/resolved/changed detection behavior remain unchanged.
- `ledger/events.py` excludes empty frames and all-null columns from concat dtype
  inference, then restores the full event schema. Movement rows are not removed.
  Metadata columns remain object-typed to prevent numeric PO identifiers becoming
  strings such as `123.0` and breaking POD-site exclusion matching.
- Warnings were addressed at their causes, not globally suppressed.
- Validation: 63 targeted tests passed; one preexisting mixed-site Drop Ship test
  was deselected because it expects obsolete whole-SO exclusion. Desired policy
  excludes only Drop Ship lines and retains warehouse lines on mixed SOs.
- Tests cover warnings-as-errors for concat and unsorted duplicate-key lookups,
  numeric PO exclusion, report formatting, snapshot behavior, ledger ordering,
  console contrast, and shipment reconciliation. No full ETL was executed and no
  live database writes or schema changes were performed for this cleanup.

## 2026-10-26 — Immediate production assignment after no-blocker review

- On an initial material-review form, checking the existing no-material-blockers
  checkbox reveals a required production date and changes the submit button to
  `Save Review & Assign Production Date`. Unchecking hides/disables that field
  and restores the normal review action. No extra confirmation/operator input.
- One review POST can save SO content, append material review, assign production,
  append planning history linked to that exact new review, and publish to MES in
  the same locked transaction. Both history rows use the submission UUID in their
  separate tables, allowing retry protection through the existing review ID.
- Combined submission requires explicit no-blockers approval and an empty blocker
  list. Date validation is unchanged: today/future weekday, no later than a known
  imported ship date. Validate before saving review rows. Failures roll back the
  transaction; publication failure never reaches schedule/history assignment.
- The material-review handoff timestamp is populated for this immediate release.
  Standard blocked reviews still proceed to Needs Production Planning. A legacy
  review-only API request without a date remains supported and does not release.
- Returned-from-MES reviews do not show a date field and reject an attempted
  combined reschedule; revision approval retains existing schedules/FG/WOs.
- Current workflow code uses `public.sales_order_workflow`; older notes mentioning
  `approved_work_orders` are historical names, not a reason to recreate tables.
- Updated JS cache version to v5. Validation: 84 targeted tests passed, including
  checkbox/payload behavior via Node, date/owner/stale-review checks, duplicate
  submission and rollback-context tests. Live read-only review GET returned 200
  and contained the new controls/script version. No live POST/database writes or
  schema changes were performed. README and unrelated runtime path edits retained.

## Planning sidebar search

- Moved the existing SO/customer GET search from the main results card into the
  Planning sidebar below the brand. Search submits natively on Enter; there are
  no Search/Clear buttons. Empty the field and press Enter to reset. Current query,
  current stage, and cross-stage current-MRP search behavior are preserved.
- Added compact sidebar form styling and vertical sidebar overflow; mobile
  sidebar layout is retained.
- Validation: 49 Planning/UI/JS tests passed, including search location and
  stage/query preservation. No backend/database changes.

## Shared Planning table layout

- Production Planning uses the same `.table-wrap` layout as Material Review.
  Both use a CSS height variable measured from actual available browser space,
  with a 60vh no-JS fallback and a 240px minimum. Scrolling and sticky headers
  remain. A prior hard-coded 300px header allowance was removed because it could
  not reliably align the card bottom across browser sizes and header reflows.
  Tables explicitly use full width without relying on CDN CSS.
  Removed the production-only 65vh minimum/75vh maximum override.
- Blocker details and inline date/notes assignment controls remain unchanged.
- CSS cache version is v10; JS cache version is v6. Validation: 51 Planning/UI/JS
  tests passed, including
  identical wrapper styling and retention of production assignment controls.
  No backend/database changes; README is unchanged.

## Live-browser verification and compact production rows

- Checked the actual 192.168.60.215:5002 Planning pages in headless Edge at
  1440x1000, with DOM measurements and screenshots (temporary files outside Git).
- Both stages already had 700px table viewports. The real density difference was
  the stacked assignment form: production rows were about 164px, versus 50px in
  material review; only four production rows were fully visible.
- Production assignment date, Notes, and Assign button now share a horizontal
  flex row. Notes retains its accessible label, saved multiline contents, and
  vertical resizing, but starts at one visible line. No extra submission controls
  or changes to date/material/ownership validation.
- Verified the updated live page again: same 700px viewport, production rows
  about 54–89px for the sampled rows, and eleven fully visible rows. Material
  Review remained unchanged at thirteen visible rows. Counts are measurements
  for the tested viewport/current dataset, not fixed UI guarantees.
- CSS cache version v9. All browser checks were GET/read-only; no assignment was
  submitted. Screenshots contain operational data and must not be committed.

## Viewport bottom alignment and invisible-label overflow

- `lt-planning.js` sizes the primary `.planning-orders-card .table-wrap` from its
  document-space top, actual footer height, main bottom padding, and card border/
  margin. Recalculate on window resize/load and ResizeObserver updates for the
  header, summaries, error area, and footer. Scroll position does not change the
  allocation. The card has no trailing margin, but a selected review keeps its
  normal gap beneath the primary card.
- Actual Edge inspection found a second root cause: absolutely positioned
  `.visually-hidden` labels in unpositioned assignment forms caused document
  overflow outside the scrollable table. At a 1000px viewport, Production Planning
  had a 2109px document despite the card itself being near the viewport bottom.
  `position:relative` on `.inline-plan-form` contains those labels correctly.
- Rechecked both live stages at 1440x1000, 1920x1080, and 1920x1440. Card bottoms
  were consistently about 21px above the viewport bottom (normal 20px padding
  plus rounding), and document height equaled viewport height in all six checks.
- Dedicated Node regression covers measured heights, resize, header/footer reflow,
  scroll independence, and the small-screen minimum. No live POST/DB writes.

## Education Discount is nonproduction

- Added exact, trimmed, case-insensitive `Education Discount` exclusion to the
  shared MRP production policy and MES execution policy, alongside charges/services.
  CLI import/staging, material requirements, order signatures and publication use
  this classification; similarly named real products are not excluded by prefix.
- Combined review's `warehouse_source` now filters all nonproduction lines as well
  as Drop Ship lines. This handles existing cached snapshots immediately without
  rewriting source snapshots, saved history, schedules, or WOs in the database.
- Keep the MRP policy import inside `warehouse_source`, not at module scope:
  `server.py` imports web review helpers before adding the pipeline directory to
  sys.path. Added a subprocess regression test for that startup order. A reload
  startup failure was corrected and the MRP web process restored.
- SO-20261613 live GET returned 200 with 14 production items and no Education
  Discount; ownership remained Needs Material Review. No stored approval
  signatures contained the discount at the time of the read-only check.
- Validation: 108 targeted MRP tests passed (one existing obsolete whole-SO Drop
  Ship test deselected), plus four pure MES scope tests. The MES tests perform no
  app startup, database/table creation, or live writes. No full CLI or live POST
  was executed. Raw imported rows are filtered on the next normal CLI run;
  original snapshots/history are not manually deleted.

## Sidebar footer removal

- Removed the three-line Planning sidebar instruction footer at the user's
  request. Navigation/search and the table's loaded-data/source footer remain.
- Validation: 53 Planning/UI/JS tests passed, including absence of the sidebar
  text and retention of loaded-data information. No workflow/database changes.

## MES API connection-refused recovery

- A CLI failure against 192.168.60.215:5001 was caused by MES being stopped;
  no Python MES web process was running. MRP on port 5002 remained available.
- Read-only schema preflight confirmed all four MES model tables and their columns
  already existed, the multiple-WO migration was applied, and the startup legacy
  seed had zero candidates. No table creation was needed or authorized.
- Started the existing MES run.py web process with its existing protected settings,
  ensuring the database connection host was 192.168.60.215. Startup log is outside
  the repository in the user's temporary directory; no credentials recorded here.
- Verified API HTTP 200/schema v2, then ran only MRP's real fetch_mes_quantities
  against the current imported SO identifiers: 158 identifiers, 283 quantity rows
  at that check. These counts are point-in-time verification, not fixed totals.
- Did not rerun ETL, replace imported/ledger tables, or bypass MES with zero WIP.

## WIP lookup diagnostic: intentionally excluded saved SO references

- The user clarified that a trailing apostrophe in a saved MES WO's `sales_order`
  intentionally excludes returned-to-warehouse stock while retaining the WO.
  Do not "repair" these references or normalize them back into active WIP.
- Exact raw-reference filtering happens before downstream normalization. A
  canonical request excludes the suffixed record. The disputed item total was
  correct; the apparent discrepancy came from comparing outstanding demand to
  actual MES WIP on a partially picked order, not from the returned WO.
- Operational IDs/quantities are omitted from this note. No WO records were
  changed during the investigation.

## MRP execution metrics aligned with MES

- `match_mes_quantities` keeps original Ordered Qty separate from source
  outstanding/inferred Shipped Qty and MES physical shipments. WIP is saved
  unshipped release quantity, without a source-outstanding cap. Awaiting pick is
  original ordered minus saved unshipped and physically shipped quantities.
- Over-execution is flagged for review, not silently truncated or auto-corrected.
  Source shipment reconciliation remains compatible; the existing source
  `Shipped Qty` field is not relabelled or treated as physical MES shipment.
- Shared `execution_metrics` yields one SO/item/site summary. Structured output
  retains both per-SO `SO WIP Qty` and item-wide `WIP_Qty`; legacy `Picked_Qty`
  now denotes per-SO active WIP. On Hand minus WIP uses the item-wide total and
  does not silently clamp negative stock. New numeric columns have output types.
- MES-derived inventory WIP replaces stale input WIP, including zero/empty
  lookup results. Both DB-read and downstream adapters preserve exact raw SO
  exclusions before normalization, including intentional apostrophes.
- Item-detail, SO drilldown, and inventory lookup tables display Ordered,
  Picked (WIP), Awaiting Pick, Physically Shipped, and Source Outstanding
  separately. They read existing MES WO facts on lookup (no HTTP dependency,
  writes, schema changes, or new tables); repeated source lines are grouped once.
  Full source site membership is consulted before inferring legacy missing WO
  sites, rather than guessing from the WH01S-only structured view.
  Full structured metrics will also persist on the next ordinary CLI run.
- Actual headless Edge verification confirmed the displayed partial-pick split,
  zero WIP for the intentionally excluded WO, and correct summed item WIP. The
  execution table uses horizontal scrolling to avoid deeply wrapped item names.
  Screenshots remain in the user's temporary directory, outside Git.
- Validation: 230 tests passed; four unrelated existing cases deselected
  (mixed-site Drop Ship, runtime path, shipping spelling, source-rename target).
  One legacy test module was ignored because its rename-sales-order-workflow
  module is absent. Existing shipping concat warnings remain unrelated.
  Read-only full-snapshot transformations and output contract validation passed;
  no current item WIP totals changed under the new uncapped calculation and no
  execution groups exceeded ordered quantities at that check. No full ETL,
  migration, live assignment, business-record update, or table creation ran.

## Production Planning full-page table toggle

- Added an Expand table button to the top-right of Needs Production Planning's
  card only. It fills the browser viewport; Exit full page or Escape restores
  the normal layout. This is an in-page expansion, not browser fullscreen.
- No form replacement or navigation occurs: unsaved dates/notes and table scroll
  stay intact. Background controls become inert and their prior states are
  restored on exit; save errors remain visible over the expanded card.
- CSS v11 / JS v7. Validation: 56 Planning/UI/JS tests passed. Actual headless
  Edge at 1440x1000 measured the expanded card at x=0,y=0,width=1440,height=1000.
  Escape restored the original card dimensions and background focus access;
  unsaved inputs retained the same nodes and values. Browser-only test values
  were restored; no forms submitted or business/database records changed.
- Preserved preexisting edits to Webpage/lt_planning.py and its tests.
- Follow-up: replaced visible button text with the user's supplied expand icon,
  saved as static/planning-expand.jpg. Retained hidden accessible text and dynamic
  action labels/tooltips without replacing the image on toggle. CSS v12 / JS v8;
  56 tests and actual Edge expand/Escape/input-retention checks passed again.
- Superseded the JPEG with the user's supplied inline Tabler arrows-maximize SVG.
  Removed the newly added unused JPEG asset. Accessible labels and toggle behavior
  remain unchanged; 56 Planning/UI/JS tests passed.
- Icon size subsequently reduced to 18px at the user's request.

## Production Planning single Save: notes-only or assignment

- Replaced the inline assignment button with Save and made its date optional.
  A blank date posts notes-only; an entered date uses the existing validated,
  transactional production assignment/MES handoff. Initial combined review and
  returned-revision behavior remain unchanged.
- `/lt_planning/notes` uses CSRF, shared advisory/row locks, ownership/source and
  exact review/signature/version checks. It does not load/reassess material data,
  publish to MES, change blockers, update schedules/FG/WOs, or alter review rows.
- Draft notes and an append-only note-event journal live inside the existing
  workflow metadata_fields (`planning_note`, `planning_note_history`). Events
  carry submission UUID, assessment link, versions and UTC timestamp. No new
  table/schema required. Empty notes can explicitly clear the current draft.
- Retries with an identical submission are idempotent; altered UUID reuse and
  stale notes versions are rejected. Assignment also checks the draft version
  and carries saved notes when omitted from an API request. Note versions do not
  reset content/source revision, ownership, assessment timestamps, or history.
- Lists render the current assessment-scoped draft. Notes-only success stays on
  the same page, updates the form's version/submission context, and shows
  "Notes saved · date not assigned". Edits typed during a request are retained
  and flagged unsaved. Full-page mode and other unsaved rows are retained.
- CSS v14 / JS v9. Validation: 62 targeted Planning/UI/JS tests and 239 broader
  tests passed, with the same four unrelated legacy cases deselected and one
  missing-module legacy test file ignored. Existing shipping concat warnings
  remain unrelated. Actual Edge verified native blank-date submission and inline
  confirmation using a mocked fetch response, followed by expand/Escape/input
  retention checks. Live GET verified the controls; no real POST, business-data
  update, ETL, migration, or database-table creation was performed.
- Follow-up: removed the persistent Date optional hint. Clicking Save with a
  blank date now asks for confirmation that only notes will save, with no date
  assignment or MES handoff. Cancel sends no request and retains typed notes;
  dated saves do not prompt. JS v10; 62 targeted Planning/UI/JS tests passed.

## Canonical Planning item display

- User requested canonical inventory spelling, not all-uppercase formatting.
  Planning renders saved blockers, allocation labels, readiness suggestions and
  existing review item labels using alias resolution plus case-insensitive lookup
  of the exact inventory_status.Part_Number spelling. Unknown items retain their
  existing spelling. No blockers, quantities, reasons, assessments, or history
  are rewritten or recalculated to resolve display names.
- The inventory-name lookup is read-only and cached for 60 seconds; explicit
  Reload invalidates it. New blocker option labels are canonical but their raw
  submitted values remain unchanged. Review inputs retain original values in
  data attributes so canonical display alone cannot amend source/manual item
  identifiers; explicit manual edits still submit the entered value.
- This is a user-authorized display-only exception to the earlier instruction
  to show saved blocker text verbatim; the saved assessments remain authoritative.
- Planning JS v11 / review JS v8. Validation: 77 targeted Planning/review/UI/JS
  tests passed, including exact casing, aliases, unknown items, cached refresh,
  unchanged saved blocker records, and original review payload preservation.
  Live GET verified the two CPU blocker labels use the inventory's lowercase i.
  No live POST, data correction, migration, or table creation was performed.
