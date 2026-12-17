# Workspace sub pages: Cobalt alignment with the homepage

User asked to make the three sub pages (Quotation Lookup, Item Information, Purchase Orders) match the Cobalt homepage. The POD detail/receiving page shares the same stylesheet and nav, so it was changed too.

## Structure

- `Webpage/static/cobalt.css` (new) holds the Cobalt `@font-face` rules, the `--cb-*` tokens scoped to `.home-page, .workspace-page`, and the doodle fill colours. Both `home.css` and `workspace.css` depend on it, so every page links `cobalt.css` first. Change tokens here and nowhere else.
- `Webpage/static/workspace.css` (v3) was rewritten in Cobalt. Its existing selectors and layout were kept. Buttons are keycaps (`.btn-primary` is cobalt; outline variants keep their meaning only through the label colour). Fields are paper-2 with hairlines. Panels have cut corners and paper-2 title bars with a ▸ glyph. Breadcrumbs, loaded times and table notes use mono. Semantic row and cell colours stay in each template.
- `MRP_System 3.0/mrp_system/workspace_nav.py` (new): `workspace_nav(current)` returns the top bar: the NTA MRP brand plus the same three destinations and doodles as the homepage sidebar, with `aria-current` on the current page. It returns plain HTML and is concatenated into the template strings in `ui.py` (ITEM_INFO_TPL, QUOTE_TPL), `purchase_order_lookup.py` and `purchase_receiving.py`. The old NEOUSYS brand bar is gone.
- `ui.py` now adds `MRP_System 3.0` to `sys.path` itself, because `server.py` imports ui before it inserts that path, and tests load ui via `runpy`.
- The sub pages deliberately use a top bar rather than a sidebar so the wide tables keep their width.
- The PO page's inline filter-menu colours now use the `--cb-*` tokens.
- Quote ledger: IBM Plex is wider than Segoe UI, so dates and SO numbers wrapped at hyphens. QUOTE_TPL's inline style now keeps every ledger cell on one line except the last (`Waiting_Item`, min-width 280px). The fix is CSS only, because the tests pin the exact `<td class="...">value</td>` markup.

## Gotchas

- The live dev server on 5002 (`debug=True` stat reloader) sometimes misses a `ui.py` edit made within a few seconds of a restart. `touch Webpage/ui.py` triggers a reload.
- `git stash` and `pop` rewrite tracked files with CRLF (autocrlf). Python edits that anchor on `\n` then silently fail to match.
- Headless Edge caches pages. Use a fresh `--user-data-dir` or a cache-busting query when re-screenshotting.

## Validation

- Live read-only GETs plus headless Edge screenshots at 1440px for the homepage, the three sub pages, a quote search, an item search and a POD detail page, and at 520px for Purchase Orders. Screenshots contained business data and were deleted.
- Targeted suites (quotation ledger, PO export/filters/receiving, web UI assets, home companion, studio home demo): 78 passed, 2 failed. Both failures are pre-existing: the obsolete main-class literal and production_planning.
- Full suite: the same 5 failures and 7 errors (permission and environment problems) occur before and after this change.

## Follow-up: top bar removed (workspace.css v4)

- User asked to drop the top bar and keep only the logo and title. `workspace_nav()` now returns only a `<header>` with the robot logo, "NTA MRP" and "Operations workspace", linking home. The destination links, doodles and the "Home" link are gone. It keeps the `current` argument so existing call sites still work, but ignores it.
- In `workspace.css`, the header has no background and no bottom border. Its padding is 20px 28px 0 (16px 14px 0 on mobile). The nav-link, doodle and 1100px-breakpoint rules were removed. Doodle fill colours stay in `cobalt.css` because the homepage sidebar uses them.
- Targeted tests: 78 passed, 2 pre-existing failures. Checked live at 1440px (Item Info) and 520px (Purchase Orders).

## Planning workspace (/planning) in Cobalt

- User asked to change the planning module page too. Added `Webpage/static/planning.css` (v2), linked only from `templates/lt_planning.html` after `so-review.css`, plus `cobalt.css`. Rules are scoped to `body.planning-page`, so the SO Planning KPI page (Studio pilot, shares `lt-planning.css`) is unchanged.
- `lt-planning.css?v=14` and the planning markup were left unchanged on purpose: `test_lt_planning.py` pins that version, the CSS strings, `<aside class="app-sidebar">` and `<main id="workspace">`. The only markup change is the body class. The robot logo is drawn by CSS (`.sidebar-brand::before`).
- Kept the semantic colours: SO age warning/danger rows win over hover and selected (`:not(.so-age-*)`), and blocked cells keep their colour.
- Mistake caught: `cobalt.css` tokens were scoped to `.home-page, .workspace-page`. Without `.planning-page`, every `var(--cb-*)` was invalid and the page rendered as unstyled serif. Fixed by adding `.planning-page` to the scope; cobalt.css is now v2 on every page that uses it. Any new page that uses Cobalt needs its body class added there.
- Also: summary cards are `<a>` elements, so they need an explicit ink colour or `.planning-page a` turns the counts blue.
- Checked with headless Edge (use `--virtual-time-budget`) at 1440px for both stages and at 520px. The material-review detail sits below the viewport-height table and could not be captured; it uses the same card, table, field and button classes. KPI page HTML confirmed free of the new stylesheets. Tests: 161 passed, 2 pre-existing failures.

## SSD & Memory Status removed

- User asked to delete the SSD & Memory Status module: no calculation and no display. Removed the `/quotation_lookup/peripheral_status` route, its workbook loader, cache and Excel fill-colour helpers, and the now-unused `openpyxl.load_workbook` import from `Webpage/server.py`. Also removed `PERIPHERAL_STATUS_TPL` and the quotation header button from `Webpage/ui.py`, and `PERIPHERAL_STATUS_FILE` from `mrp_system/runtime/paths.py`. That last one was a `max(glob)` that raised at import when no `Peripheral Status Update_*.xlsx` existed.
- `tests/test_web_ui_assets.py` now expects 7 templates and asserts that `PERIPHERAL_STATUS_TPL` is absent.
- The `Peripheral Status Update_*.xlsx` workbook files and the `PERIPHERAL_STATUS_WORKBOOK` env var are simply no longer read. No files were deleted.
- Live: the route returns 404 and the quotation page returns 200 without the button. The remaining test failures (runtime_paths, mes_wip, shipping NRU-161, two web_ui_assets) are the same with or without this change.
