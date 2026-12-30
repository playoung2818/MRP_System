"""Homepage companion regressions; no database or browser installation needed."""
from pathlib import Path
import runpy
import shutil
import subprocess

import pytest
from flask import Flask, render_template_string

WEB = Path(__file__).resolve().parents[2] / 'Webpage'


def test_companion_keeps_real_search_and_operational_content():
    template = runpy.run_path(str(WEB / 'ui.py'))['INDEX_TPL']
    app = Flask(__name__)
    with app.test_request_context('/'):
        html = render_template_string(
            template, alerts=[{'label': '<part> needs review', 'href': '/review'}],
            loaded_at='test', so_num='', customer_val='', customer_query=None,
        )
    assert 'data-companion data-state="idle"' in html
    assert 'snoopy-break' not in html
    assert 'Take five' not in html
    assert 'aria-hidden="true">Ask me anything<svg class="snoopy-tail"' in html
    assert 'snoopy-hint' not in html and 'z z Z' not in html and 'snoopy-sfx' not in html
    assert 'action="/global_search"' in html
    assert 'name="q"' in html
    assert 'href="/planning"' in html
    assert 'href="/review"' in html
    assert '&lt;part&gt; needs review' in html
    assert html.count('id="global-search-input"') == 1


def test_companion_motion_is_bounded_and_has_a_still_alternative():
    css = (WEB / 'static/home.css').read_text()
    companion_css = css.split('/* A quiet desk companion:', 1)[1].split('.snoopy-hint {', 1)[0]
    assert 'infinite' not in companion_css
    assert '@media (prefers-reduced-motion: reduce)' in companion_css
    assert 'animation: none !important; transform: none !important;' in companion_css
    assert '.snoopy-search[data-suspended]' in companion_css


@pytest.mark.skipif(shutil.which('node') is None, reason='Node required for DOM smoke test')
def test_companion_states_focus_timers_and_shared_preview_search():
    harness = r'''
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = require('node:fs').readFileSync(process.argv[1], 'utf8');
function setup(withCompanion = true) {
  let focused, nextTimer = 0, intersection;
  const timers = new Map();
  function node() {
    return {hidden: false, dataset: {}, style: {}, attrs: {}, handlers: {},
      addEventListener(name, fn) { (this.handlers[name] ||= []).push(fn); },
      emit(name, event = {}) { for (const fn of this.handlers[name] || []) fn(event); },
      setAttribute(name, value) { this.attrs[name] = value; },
      toggleAttribute(name, enabled) { this.attrs[name] = enabled; },
      contains(target) { return target === this; }, focus() { focused = this; this.emit('focus'); }};
  }
  const companion = node();
  const ids = Object.fromEntries(['snoopy-search-toggle', 'snoopy-search-bubble',
    'snoopy-search-close', 'global-search-input', 'global-search-suggest',
    'snoopy-status'].map(id => [id, node()]));
  const toggle = ids['snoopy-search-toggle'], bubble = ids['snoopy-search-bubble'];
  bubble.hidden = true;
  toggle.closest = () => withCompanion ? companion : null;
  const document = Object.assign(node(), {hidden: false, getElementById: id => ids[id]});
  const window = Object.assign(node(), {
    setTimeout(fn, ms) { const id = ++nextTimer; timers.set(id, {fn, ms}); return id; },
    clearTimeout(id) { timers.delete(id); },
    IntersectionObserver: true,
  });
  vm.runInNewContext(source, {document, window,
    IntersectionObserver: class { constructor(fn) { intersection = fn; } observe() {} }});
  return {ids, document, window, companion, toggle, bubble, timers,
    focus: () => focused,
    visible(value) { intersection([{isIntersecting: value}]); },
    run(ms) { const entry = [...timers].find(([, t]) => t.ms === ms); assert.ok(entry, `timer ${ms}`);
      timers.delete(entry[0]); entry[1].fn(); }};
}
const p = setup(), state = () => p.companion.dataset.state;
assert.equal(state(), 'idle');
p.toggle.emit('pointerenter'); assert.equal(state(), 'hello');
p.run(900); assert.equal(state(), 'idle');
p.run(45000); assert.equal(state(), 'sleepy');
p.toggle.emit('click'); assert.equal(state(), 'listening');
assert.equal(p.bubble.hidden, false);
assert.equal(p.toggle.attrs['aria-expanded'], 'true');
assert.equal(p.focus(), p.ids['global-search-input']);
assert.equal(p.timers.size, 0); // Never nap while searching.
let prevented = false;
p.document.emit('keydown', {key:'Escape', preventDefault() {prevented = true;}});
assert.equal(prevented, true);
assert.equal(p.focus(), p.toggle);
assert.equal(p.bubble.hidden, true);
assert.equal(p.toggle.attrs['aria-expanded'], 'false');
p.visible(false); assert.equal(p.timers.size, 0);
assert.equal(p.companion.attrs['data-suspended'], true);
p.visible(true); assert.equal(state(), 'idle');
p.document.hidden = true; p.document.emit('visibilitychange');
assert.equal(p.timers.size, 0);
p.document.hidden = false; p.document.emit('visibilitychange');
p.toggle.emit('click'); p.document.emit('click', {target: {}});
assert.equal(p.bubble.hidden, true);
p.toggle.emit('click'); p.document.emit('focusin', {target: {}});
assert.equal(p.bubble.hidden, true);
p.window.emit('pagehide'); assert.equal(p.timers.size, 0);
p.window.emit('pageshow'); assert.equal(state(), 'idle');
// Shared Studio search works without any companion UI or timers.
const demo = setup(false);
demo.toggle.emit('click'); assert.equal(demo.bubble.hidden, false);
demo.ids['snoopy-search-close'].emit('click'); assert.equal(demo.bubble.hidden, true);
assert.equal(demo.timers.size, 0);
// Partial/missing markup remains a no-op.
vm.runInNewContext(source, {document: {getElementById() {return null;}}});
'''
    result = subprocess.run(
        [shutil.which('node'), '-e', harness, str(WEB / 'static/home-search.js')],
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr
