"""Check the consolidated UI without importing the database-backed server."""
import ast
from pathlib import Path
import re
import runpy
import unittest

from jinja2 import Environment


WEB_ROOT = Path(__file__).resolve().parents[2] / "Webpage"


class WebUIAssetsTests(unittest.TestCase):
    def test_all_templates_parse_and_have_existing_static_assets(self):
        templates = {
            name: value
            for name, value in runpy.run_path(str(WEB_ROOT / "ui.py")).items()
            if name.endswith("_TPL")
        }
        self.assertEqual(len(templates), 7)
        self.assertNotIn('PERIPHERAL_STATUS_TPL', templates)
        self.assertNotIn('INVENTORY_TPL', templates)
        for name, template in templates.items():
            with self.subTest(template=name):
                Environment().parse(template)
                assets = re.findall(r'/static/([^\s"\'?<>]+)', template)
                assets += re.findall(r"filename=['\"]([^'\"]+)['\"]", template)
                for asset in assets:
                    self.assertTrue((WEB_ROOT / "static" / asset).is_file(), asset)

    def test_server_uses_one_ui_module(self):
        server = ast.parse((WEB_ROOT / "server.py").read_text(encoding="utf-8"))
        imports = [node for node in ast.walk(server) if isinstance(node, ast.ImportFrom)]
        self.assertFalse(any(node.module in {"quote_ui", "peripheral_status_ui"} for node in imports))
        imported = {alias.name for node in imports if node.module == "ui" for alias in node.names}
        self.assertIn("QUOTE_TPL", imported)
        self.assertNotIn("PERIPHERAL_STATUS_TPL", imported)
        self.assertFalse((WEB_ROOT / "quote_ui.py").exists())
        self.assertFalse((WEB_ROOT / "peripheral_status_ui.py").exists())

    def test_production_planning_removed(self):
        server = (WEB_ROOT / "server.py").read_text(encoding="utf-8")
        ui = (WEB_ROOT / "ui.py").read_text(encoding="utf-8")
        self.assertNotIn('@app.route("/production_planning")', server)
        self.assertNotIn('href="/production_planning"', ui)
        self.assertNotIn("PRODUCTION_TPL", ui)
        self.assertNotIn("production_overrides", server)
        self.assertNotIn("FINAL_SO", server)
        self.assertIn('href="/planning"', ui)
        self.assertNotIn('Review Sales Orders', ui)

    def test_home_sidebar_has_three_main_modules(self):
        ui = runpy.run_path(str(WEB_ROOT / 'ui.py'))['INDEX_TPL']
        sidebar = ui.split('<aside class="sidebar">', 1)[1].split('</aside>', 1)[0]
        workspace = sidebar.split('aria-label="Workspace">', 1)[1].split('</nav>', 1)[0]
        links = re.findall(r'<a class="nav-link[^\"]*" href="([^\"]+)"', workspace)
        self.assertEqual(links, [
            '/quotation_lookup', '/item_info', '/purchase_orders',
        ])
        all_links = re.findall(r'<a class="nav-link[^\"]*" href="([^\"]+)"', sidebar)
        self.assertEqual(all_links, links)

    def test_home_preserves_white_sidebar_snoopy_search_and_live_alerts(self):
        ui = runpy.run_path(str(WEB_ROOT / 'ui.py'))['INDEX_TPL']
        self.assertIn('/static/home.css', ui)
        self.assertIn('id="time-greeting"', ui)
        self.assertIn('snoopy-figure-transparent.png', ui)
        self.assertNotIn('<header class="home-topbar">', ui)
        self.assertIn('id="snoopy-search-toggle"', ui)
        self.assertIn('aria-expanded="false"', ui)
        self.assertIn('aria-controls="snoopy-search-bubble"', ui)
        self.assertIn('aria-label="Search with Snoopy" hidden', ui)
        bubble = ui.split('id="snoopy-search-bubble"', 1)[1].split('</section>', 1)[0]
        self.assertIn('id="global-search-input"', bubble)
        self.assertIn('action="/global_search"', bubble)
        script = (WEB_ROOT / 'static' / 'home-search.js').read_text(encoding='utf-8')
        self.assertIn("event.key === 'Escape'", script)
        self.assertIn('input.focus()', script)
        self.assertEqual(ui.count('id="global-search-input"'), 1)
        self.assertIn('class="home-planning" href="/planning"', ui)
        self.assertIn('{% for item in alerts %}', ui)
        self.assertNotIn('Overview', ui)
        self.assertNotIn('Quick access', ui)
        self.assertNotIn('Sample data', ui)
        css = (WEB_ROOT / 'static' / 'home.css').read_text(encoding='utf-8')
        # Matte/frosted content area is user-requested; the sidebar must stay opaque white.
        self.assertIn('--home-sidebar-paper: #ffffff;', css)
        sidebar = css.split('.home-page .sidebar {', 1)[1].split('}', 1)[0]
        self.assertIn('background: var(--home-sidebar-paper);', sidebar)
        self.assertNotIn('backdrop-filter', sidebar)
        self.assertIn('@supports not ((backdrop-filter', css)
        self.assertIn('prefers-reduced-motion', css)
        self.assertIn('Search with Snoopy', ui)
        self.assertIn('class="home-skip" href="#home-content"', ui)
        self.assertIn('id="home-content" class="main" tabindex="-1"', ui)
        self.assertIn('<nav class="nav-group" aria-label="Workspace">', ui)
        self.assertNotIn('<div class="panel-kicker">System</div>', ui)

    def test_home_alerts_preserve_labels_destinations_and_escaping(self):
        from flask import Flask, render_template_string
        app = Flask(__name__)
        template = runpy.run_path(str(WEB_ROOT / 'ui.py'))['INDEX_TPL']
        with app.test_request_context('/'):
            html = render_template_string(
                template, alerts=[
                    {'label': '<part> will go negative', 'href': '/dashboard/negative_inventory'},
                    {'label': '3 PODs are missing ship dates.', 'href': ''},
                ], loaded_at='2026-11-08 09:42:18',
                so_num='', customer_val='', customer_query=None,
            )
        self.assertIn('&lt;part&gt; will go negative', html)
        self.assertIn('href="/dashboard/negative_inventory"', html)
        self.assertIn('<div class="home-alert"><span class="home-alert-copy">3 PODs are missing ship dates.</span></div>', html)
        self.assertIn('Data loaded <span class="home-timestamp">2026-11-08 09:42:18</span>', html)
        self.assertIn('class="home-refresh" href="/?reload=1"', html)
        self.assertNotIn('href=""', html)
        self.assertEqual(html.count('id="global-search-input"'), 1)

    def test_home_empty_state_keeps_planning_and_search(self):
        from flask import Flask, render_template_string
        app = Flask(__name__)
        template = runpy.run_path(str(WEB_ROOT / 'ui.py'))['INDEX_TPL']
        with app.test_request_context('/'):
            html = render_template_string(template, alerts=[], loaded_at='test',
                                          so_num='', customer_val='', customer_query=None)
        self.assertIn('No updates to review.', html)
        self.assertIn('class="home-planning" href="/planning"', html)
        self.assertIn('id="global-search-form"', html)
        self.assertIn('aria-label="Search with Snoopy" hidden', html)

    def test_planning_sidebar_has_only_two_active_stages(self):
        from flask import Flask, render_template
        app = Flask(__name__, template_folder=str(WEB_ROOT / 'templates'))
        app.add_url_rule('/planning', endpoint='lt_planning.workspace', view_func=lambda: '')
        app.jinja_env.filters['canonical_item'] = lambda value: value
        with app.test_request_context('/planning'):
            html = render_template('lt_planning.html', db_error='test', status='needs_material_review')
        sidebar = html.split('<nav class="sidebar-nav"', 1)[1].split('</nav>', 1)[0]
        links = re.findall(r'href="([^"]+)"', sidebar)
        self.assertEqual(links, [
            '/planning?status=needs_material_review',
            '/planning?status=needs_production_planning',
        ])

    def test_blocking_item_quantities_display_as_integers(self):
        for name in ('lt_planning.html', 'planning_kpi.html'):
            with self.subTest(template=name):
                source = (WEB_ROOT / 'templates' / name).read_text(encoding='utf-8')
                quantity = re.search(
                    r'{{ b\.uncovered_qty[^}]*}} / {{ b\.required_qty[^}]*}}', source)
                self.assertIsNotNone(quantity)
                rendered = Environment().from_string(quantity.group()).render(
                    b={'uncovered_qty': 8.0, 'required_qty': 10.0})
                self.assertEqual(rendered, '8 / 10')

    def test_quotation_ledger_omits_nav_before_and_after(self):
        server = ast.parse((WEB_ROOT / 'server.py').read_text(encoding='utf-8'))
        lookup = next(node for node in server.body
                      if isinstance(node, ast.FunctionDef) and node.name == 'quotation_lookup')
        strings = {node.value for node in ast.walk(lookup)
                   if isinstance(node, ast.Constant) and isinstance(node.value, str)}
        self.assertNotIn('NAV_before', strings)
        self.assertNotIn('NAV_after', strings)
        self.assertIn('Projected_NAV', strings)

    def test_quotation_pending_date_zone(self):
        from flask import Flask, render_template_string
        template = runpy.run_path(str(WEB_ROOT / 'ui.py'))['QUOTE_TPL']
        app = Flask(__name__, static_folder=str(WEB_ROOT / 'static'))
        for dates, expected_pending in [
            (['2099-01-01', '2099-12-30'], 0),
            (['2099-12-30', '2099-12-31', '2100-01-01'], 2),
            (['2099-12-31'], 1),
            ([], 0),
        ]:
            with self.subTest(dates=dates), app.test_request_context('/quotation_lookup'):
                html = render_template_string(
                    template, ledger_columns=['Date', 'Projected_Qty'],
                    ledger_rows=[{'Date': day, 'Projected_Qty': '12', '_is_min_nav': True}
                                 for day in dates],
                )
                self.assertEqual(html.count('<tr class="quote-pending-row">'), expected_pending)
                self.assertEqual(html.count('<tr class="quote-pending-divider">'),
                                 int(expected_pending > 0))
                for day in dates:
                    self.assertIn('>' + day + '</td>', html)
                if expected_pending:
                    self.assertIn('>Unconfirmed dates</th>', html)
                    self.assertIn('colspan="2" scope="rowgroup"', html)

    def test_one_transparent_asset_per_snoopy_figure(self):
        assets = sorted(path.name for path in (WEB_ROOT / "static").glob("snoopy*")
                        if path.suffix.lower() in {'.png', '.jpg', '.jpeg', '.webp', '.gif', '.svg'})
        self.assertEqual(assets, ["snoopy-figure-transparent.png"])
        for name in assets:
            header = (WEB_ROOT / "static" / name).read_bytes()[:26]
            self.assertEqual(header[:8], b"\x89PNG\r\n\x1a\n")
            self.assertIn(header[25], (4, 6), "PNG must have an alpha channel")


if __name__ == "__main__":
    unittest.main()
