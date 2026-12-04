"""FORGE terminal dashboard demo: real destinations, read-only data, accessible states."""
from html.parser import HTMLParser
from pathlib import Path

STATIC = Path(__file__).resolve().parents[2] / 'Webpage' / 'static'
HTML = (STATIC / 'forge-demo.html').read_text(encoding='utf-8')
JS = (STATIC / 'forge-demo.js').read_text(encoding='utf-8')
CSS = (STATIC / 'forge-demo.css').read_text(encoding='utf-8')


class Elements(HTMLParser):
    def __init__(self):
        super().__init__()
        self.elements = []

    def handle_starttag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))


def _elements():
    parser = Elements()
    parser.feed(HTML)
    return parser.elements


def test_real_destinations_and_search_form():
    elements = _elements()
    links = [a.get('href') for tag, a in elements if tag == 'a']
    for route in ['/', '/planning', '/quotation_lookup', '/item_info', '/purchase_orders', '/?reload=1']:
        assert route in links
    assert '#' not in links
    keys = [a['data-key'] for tag, a in elements if tag == 'a' and 'data-key' in a]
    assert keys == ['1', '2', '3', '4']
    search = [a for tag, a in elements if tag == 'form' and a.get('action') == '/global_search']
    assert len(search) == 1 and search[0]['method'] == 'get'
    query = next(a for tag, a in elements if tag == 'input' and a.get('id') == 'cmd-input')
    assert query['name'] == 'q' and 'aria-label' in query


def test_read_only_data_sources_and_safe_rendering():
    assert "fetch('/'," in JS
    assert 'home-alerts-title' in JS
    assert "/api/item_cost?item=" in JS and "/api/item_cost/suggest?q=" in JS
    assert 'innerHTML' not in JS
    for method in ("method: 'POST'", "method: 'PUT'", "method: 'DELETE'"):
        assert method not in JS
    assert 'Alerts could not be loaded.' in JS
    assert "setAttribute('aria-busy', 'false')" in JS
    assert 'url.origin !== window.location.origin' in JS


def test_accessibility_and_motion_states():
    assert '<noscript>' in HTML
    assert 'class="skip" href="#console"' in HTML
    assert HTML.count('aria-live="polite"') >= 3
    assert ':focus-visible' in CSS
    assert 'prefers-reduced-motion' in CSS
    assert 'is-paused' in CSS and 'visibilitychange' in JS
    assert '@supports not ((backdrop-filter' in CSS
    # Keyboard shortcuts must not hijack typing.
    assert "tag === 'input'" in JS


def test_self_hosted_font_has_license():
    assert 'fonts.googleapis.com' not in HTML + CSS
    assert (STATIC / 'fonts' / 'JetBrainsMono-Regular.woff2').is_file()
    assert (STATIC / 'fonts' / 'JetBrainsMono-OFL.txt').is_file()


def test_live_homepage_offers_forge_view():
    import runpy
    template = runpy.run_path(str(STATIC.parent / 'ui.py'))['INDEX_TPL']
    main = template.split('<main id="home-content"', 1)[1]
    # The FORGE option is the first thing in the main area (top-right corner), not in the sidebar.
    assert main.index('class="home-view-link" href="/static/forge-demo.html"') < main.index('class="topbar"')
    assert 'forge-demo.html' not in template.split('<aside class="sidebar">', 1)[1].split('</aside>', 1)[0]
    css = (STATIC / 'home.css').read_text(encoding='utf-8')
    assert '.home-page .home-view-switch { display: flex; justify-content: flex-end;' in css
    assert 'class="bar-exit" href="/"' in HTML
