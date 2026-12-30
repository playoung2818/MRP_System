# Live homepage Snoopy companion

## Scope

A scoped playful enhancement to the existing homepage, not a redesign. Preserve the white sidebar, matte canvas, frosted cards, navigation, live alert loop, search action/autocomplete, price history and planning destination. No backend changes or new dependencies/assets.

- `Webpage/ui.py`: opt the existing Snoopy search into `data-companion`; add a decorative stage, status and progressively revealed Take five button. Cache versions: home.css v24, home-search.js v2.
- `Webpage/static/home-search.js`: retain search focus, Escape, close, outside-click and focus-out behavior. Optional companion state machine adds finite hover/focus greeting, listening tilt, user-triggered hop and static sleepy pose after 45 seconds without companion interaction. No continuous animation or sound. Repeated break clicks do not stack. Search interrupts the break immediately.
- `Webpage/static/home.css`: finite transform keyframes, static sleep letters/shadow, warm break-button feedback. Fixed companion width/status height prevents greeting movement between states. Reduced motion removes all character movement but retains text/color feedback.
- Timers stop when document is hidden or companion is outside the viewport. Pagehide clears timers; pageshow restores them. Studio preview shares the search script but does not opt into companion behavior.

## Verification

- Three new tests in `MRP_System 3.0/tests/test_home_companion.py`: template/data/search invariants, bounded/reduced motion CSS, Node DOM smoke test for states, timer cleanup, visibility, interruption, keyboard focus and shared preview compatibility.
- Targeted suite (companion + Studio + web UI assets): 17 passed, 2 failed, 14 subtests passed. Both failures reproduced before editing: `test_production_planning_removed` asserts no `production_overrides` in server.py; `test_home_preserves_white_sidebar_snoopy_search_and_live_alerts` expects the obsolete literal unconditioned main class. Left unrelated assertions/code untouched.
- Installed Chrome via temporary Playwright tooling: inspected desktop 1440px, mobile 375px and small 320px, default/search/nap states. No horizontal overflow or JavaScript exceptions. Verified search focus, Escape restoration, reachable popover, break/nap transitions and reduced-motion computed styles.
- Node syntax check and git diff --check pass. Impeccable mechanical detector returned `[]`.
- Production server was not started: local environment lacks the operational database configuration. Temporary Flask renderer at `http://127.0.0.1:5057/` uses the real INDEX_TPL and static files, with clearly labelled disconnected preview alerts. It cannot validate real search API responses or business data. Temporary renderer/browser tooling/screenshots are outside Git under `/tmp/mrp-home*`; no credentials or operational exports copied.

## Sunday-strip theme (home.css v25)

User asked for a Snoopy theme, built directly (code-led, no comp). Appended a homepage-only theme block at the end of `Webpage/static/home.css`: cream newsprint with faint halftone, ink-outlined panels with slightly irregular radii, red primary action (Open planning), yellow caption bars on cards, speech-balloon Snoopy status and search popover. Glass/backdrop-filter is overridden off. Sidebar stays opaque white (test requirement), now with a 2px ink divider; the detector reports that divider as a side-tab, but it's a false positive for the page divider.

- Display font: Patrick Hand (SIL OFL), self-hosted at `Webpage/static/fonts/PatrickHand-Regular.woff2` with `PatrickHand-OFL.txt`. Used for greeting, captions, balloons, and the CTA only; body/data text stays the system sans for readability.
- Character art: only the existing `snoopy-figure-transparent.png`. No characters, doghouse, or other Peanuts artwork are drawn in CSS/SVG; keep it that way.
- Verified at 1440/375/320: no overflow, no JS errors, and the companion states still work. Targeted tests still show only the same 2 pre-existing failures.

## v26: greeting panel removed, doodle buttons

- User asked for the greeting to go back to how it was before (no panel). The topbar is plain on the paper again, above a 1.5px rule.
- User asked for Snoopy-cartoon figures on Open planning and the three sidebar links. Peanuts characters can't be drawn, so these are original inline-SVG ink doodles (`.home-doodle`, 48×48 viewBox): a quote sheet with a magnifier, a taped box, a clipboard, and a calendar with a check. Fills come from the strip palette. Hovering tilts the doodle; reduced motion keeps it still. The only Snoopy art is still the existing PNG.
- v27: removed the halftone dots at user request; the page is plain cream paper (#fbf5e6).
- v28: removed Take five at user request (button, break state, hop keyframes, related tests). Snoopy keeps the hover hello, listening, and sleepy states.

## v29: editorial "ledger" theme (pepy.tech-inspired), replaces Sunday-strip

The user asked to copy the design of pepy.tech (project stats page). I reimplemented its visual language from computed styles and screenshots. No pepy code, logo, copy, or assets were copied.
- Tokens: paper #f1ebe0, deep paper #e8dfcd, ink #14110d, muted #665f53 (darkened from pepy's #7a7468 to pass AA), rule #c9bfa8, green #1f5c3a for focus/hover/selection, orange #c0602a for the chart line.
- Type: Fraunces 400/600/italic for display and body; JetBrains Mono 400 for uppercase labels, buttons, nav, and axes. Both are self-hosted in `Webpage/static/fonts/` with their OFL licenses. Patrick Hand was removed. The detector flags Fraunces as an overused font; it is kept on purpose because the user asked to match pepy.
- Layout: huge serif greeting; square black mono-caps Open planning button; unboxed sections (serif h2 over an ink rule, hairline rows); price summary as big serif numbers with mono labels and vertical rules; colophon-style mono status line. All corners are square and there are no shadows except under the search popover.
- Snoopy: same PNG and behavior; status and hint are quiet mono labels, and the search popover is a square panel. The doodles are now ink-only line icons (fills off).
- The sidebar now uses the paper color (`--home-sidebar-paper: #f1ebe0`). I updated that assertion in `test_web_ui_assets.py`; the old white-sidebar preference is superseded by this request.
- Verified at 1440/375/320 with a sample price chart from mock routes in the temp preview server only. No overflow and no JS errors. Tests: 17 pass; the same 2 pre-existing failures remain.

## v30: reverted to v28 at user request
The pepy-style ledger theme (v29) was rolled back: Sunday-strip CSS rebuilt, Patrick Hand restored, Fraunces/JetBrains Mono removed, sidebar back to #ffffff, and the test assertion restored. Treat the v29 notes above as historical.

## v31: manga theme (replaces Sunday-strip v30)

User asked for the page to feel more like a manga. The theme block at the end of `home.css` was replaced:
- Black ink on white paper (#fdfdfb), with red (#d1271e) as the only accent: arrows, focus rings, hover on buttons.
- Heavy square panel borders (3px), black chapter-title bars with white display lettering, and 1.5px ink row rules.
- Screentone dots appear only on hover (nav, alert rows, close button); the page background stays plain per the earlier "no dots" request.
- The greeting stays unboxed above a 3px rule, per the earlier "no section around the greeting" request.
- Snoopy (existing PNG only): CSS focus lines (`repeating-conic-gradient` + radial mask) behind him get stronger on hello/listening and disappear while he's sleepy. His status sits in an oval balloon. A decorative `ワクワク` sound effect (aria-hidden, added in `ui.py`) hides when he's asleep.
- Open planning is a slanted black parallelogram (4-point clip-path) that turns red on hover. The clip-path is removed on focus-visible so the focus ring isn't clipped.
- Doodles are ink with grey "screentone" fills plus red details.
- Display font: Dela Gothic One (OFL), self-hosted as an 8.9KB subset (`fonts/DelaGothicOne-subset.woff2`, ASCII + ワク’…) with its OFL license. If new display text needs other glyphs, the subset must be regenerated. Patrick Hand was removed. Body text stays in the system sans.
- Verified at 1440/375/320: no overflow, no JS errors. The detector only flags the sidebar's 3px divider as a "side-tab" (false positive). Tests: 17 pass; the same 2 pre-existing failures remain.

## v32: a little more colorful (palette from the user's reference image)

The user supplied an official Peanuts illustration as a color reference. Only its colors were sampled; the artwork was not added to the repo or drawn. Tokens: paper #f2ede9, ink #292825, yellow #fccc00, petal pink #f8d0d8 / mid #f2a7b9, tan #e0ce93, deep pink #c2416b (text/icons, AA on white). Changes: Open planning is yellow and turns pink on hover; title bars are ink with yellow lettering; hover screentone is pink dots on pale pink; the sound effect is deep pink; chart dots are yellow; doodles use yellow, tan and pink. Search/Show-prices buttons stay ink and turn deep pink on hover. Verified at 1440/375/320; tests unchanged (17 pass, the same 2 pre-existing failures).
- v33 sidebar: petal-pink paper (`--home-sidebar-paper: #fbe3e8`; I updated the test assertion that previously required #ffffff, since the user asked for this), existing robot logo on a white ink-bordered badge, "WORKSPACE" as an ink caption tag with yellow lettering, and nav links as white ink-framed panels that turn yellow on hover and mid pink when pressed. The mobile horizontal sidebar uses the same panels. Verified at 1440/375/320; tests unchanged (17 pass, the same 2 pre-existing failures).
- v34: sidebar change (v33) reverted at user request; back to the v32 sidebar (white, 3px ink divider, hover screentone). Test assertion restored to #ffffff.
- v35: per user request, Snoopy's balloon always reads "Ask me anything" (static; aria-hidden because the button's aria-label already names the search action). Removed the "Search with Snoopy" label and icon, the "z z Z" letters, the ワクワク sound effect, and their CSS. The JS no longer changes the balloon text; states only change his pose and the focus lines. Clicking Snoopy still opens the existing search popover. A test asserts the static text and the removed elements. Verified at 1440/375/320; tests unchanged (17 pass, the same 2 pre-existing failures).
- v36: per user request, removed the focus lines (the halo) behind Snoopy. The "Ask me anything" balloon is now absolutely positioned at Snoopy's upper left: an ellipse rotated -5deg, with a curved inline-SVG tail (`.snoopy-tail`, white fill covering the balloon border, two ink curves) pointing at his head. `.snoopy-search` has 48px top padding to make room. On mobile (≤599px) the balloon sits closer (right: 30%) and the greeting aligns to the bottom so they don't collide (checked at 375 and 320). Tests/overflow unchanged (17 pass, the same 2 pre-existing failures).

## v40: yellow accents to blue

- User asked to replace the homepage yellow with blue. `--mg-yellow` (#fccc00) became `--mg-blue` (#4da3ff), `--mg-tan` became `--mg-blue-pale` (#a9cff5), and the Snoopy button active fill changed from #fff8d6 to #e3f0ff. This affects card title text, selection, chart dots, and doodle fills. Pink and red accents are unchanged.

## v41: Cobalt theme (replaces Manga block)

- User asked to try Hallmark Cobalt (https://www.usehallmark.com/themes/cobalt/). The Manga block at the end of `Webpage/static/home.css` was replaced with a Cobalt block (`--cb-*` tokens copied from the theme tokens.css): cool paper, graphite ink, one cobalt accent, hairline rules, keycap buttons with a bottom edge (Open planning and Search are primary/cobalt), cut corners with `corner-shape: bevel` and a rounded fallback, a mono glyph before card titles, and doodles recoloured into the cobalt glyph ramp. The v40 yellow-to-blue tokens are gone with the Manga block.
- Fonts are self-hosted, not Google-linked: `FamiljenGrotesk-latin.woff2` and `IBMPlexSans-latin.woff2` (variable, latin subset) with OFL texts, plus the existing JetBrains Mono Medium. The Dela Gothic font that Manga referenced was never present in `static/fonts`.
- The sidebar stays opaque white (test requirement). Colours use oklch, so very old browsers lose them.
- Checked with headless Edge at 1440 and 520 px using a temporary Flask renderer with preview alerts. Desktop and narrow layouts are fine. Headless Edge cannot go below about 500 px, so 375 px was not checked.
- Targeted tests (home companion, web UI assets, forge demo): 17 passed, 3 failed. The same 3 fail without this change: forge JetBrains OFL file missing, production_planning, and the obsolete main-class literal.

## v42: FORGE demo deleted

- User asked to delete the FORGE theme. Removed `Webpage/static/forge-demo.{html,css,js}`, `tests/test_forge_demo.py`, `.agents/forge-demo.md` and its index entry, the homepage "FORGE view" link in `INDEX_TPL`, and its `.home-view-*` CSS.
- `JetBrainsMono-Regular.woff2` was only used by FORGE and is removed. `JetBrainsMono-Medium.woff2` stays because the Cobalt homepage uses it, and its OFL text (`JetBrainsMono-OFL.txt`, previously missing) has been added.
