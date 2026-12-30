"""Daily Update page with a fake ETL: no database, no real inputs."""
import importlib
import io
import logging
import sys
import time
import types
from pathlib import Path

import pytest
from flask import Flask

WEB_ROOT = Path(__file__).resolve().parents[2] / 'Webpage'
CSVS = {'Open Sales Order_12_21_2026.CSV': b'a\n1\n', 'WH01S_12_21_2026.CSV': b'a\n1\n',
        'POD_12_21_2026.CSV': b'a\n1\n'}
SHIPPING = {'NTA_Shipping schedule_1221.xlsx': b'xlsx'}


@pytest.fixture()
def env(tmp_path, monkeypatch):
    monkeypatch.setenv('ERP_DAILY_UPDATE_DIR', str(tmp_path / 'daily'))
    monkeypatch.syspath_prepend(str(WEB_ROOT))
    sys.modules.pop('daily_update', None)
    module = importlib.import_module('daily_update')
    calls = {'files': None, 'reloaded': 0, 'fail': False}

    def main(files):
        calls['files'] = files
        print('PARTIALLY SHIPPED SOs:\n| SO | Qty |')
        logging.info('Prepared open_purchase_orders: 449 rows.')
        if calls['fail']:
            raise ValueError('POD table missing required column')

    fake = types.ModuleType('mrp_system.cli.etl')
    fake.main = main
    monkeypatch.setitem(sys.modules, 'mrp_system.cli.etl', fake)
    import mrp_system.cli
    monkeypatch.setattr(mrp_system.cli, 'etl', fake, raising=False)

    def reload():
        calls['reloaded'] += 1

    app = Flask(__name__, template_folder=str(WEB_ROOT / 'templates'))
    app.secret_key = 'test'
    app.register_blueprint(module.create_daily_update(reload))
    client = app.test_client()
    client.get('/daily-update')
    with client.session_transaction() as s:
        token = s['daily_update_csrf']
    yield module, client, token, calls, tmp_path / 'daily'
    module._job = None


def post(client, token, files):
    data = {'csrf_token': token, 'files': [(io.BytesIO(body), name) for name, body in files.items()]}
    return client.post('/daily-update', data=data, content_type='multipart/form-data')


def wait(module):
    for _ in range(100):
        if module._job and module._job['state'] != 'running':
            return module._job
        time.sleep(0.05)
    raise AssertionError('run did not finish')


def test_import_runs_etl_and_shows_output(env):
    module, client, token, calls, root = env
    response = post(client, token, {**CSVS, **SHIPPING})
    assert response.status_code == 303
    job = wait(module)
    assert job['state'] == 'success'
    assert calls['reloaded'] == 1
    assert {k: Path(v).name for k, v in calls['files'].items()} == {
        'sales_order': 'Open Sales Order_12_21_2026.CSV', 'inventory': 'WH01S_12_21_2026.CSV',
        'pod': 'POD_12_21_2026.CSV', 'shipping': 'NTA_Shipping schedule_1221.xlsx'}
    page = client.get(response.headers['Location']).get_data(as_text=True)
    assert 'PARTIALLY SHIPPED SOs' in page and 'Prepared open_purchase_orders: 449 rows.' in page
    saved = root / 'runs' / job['id']
    assert (saved / 'output.txt').read_text().count('PARTIALLY SHIPPED') == 1
    assert (root / 'shipping' / 'NTA_Shipping schedule_1221.xlsx').exists()


def test_print_from_other_threads_is_not_captured(env, capsys):
    module, client, token, calls, root = env
    post(client, token, {**CSVS, **SHIPPING})
    print('unrelated request output')
    job = wait(module)
    assert 'unrelated request output' not in job['output'].getvalue()


def test_shipping_schedule_reused_on_next_run(env):
    module, client, token, calls, root = env
    post(client, token, {**CSVS, **SHIPPING})
    wait(module)
    time.sleep(1.1)  # run ids have one-second resolution
    assert post(client, token, CSVS).status_code == 303
    wait(module)
    assert Path(calls['files']['shipping']).name == 'NTA_Shipping schedule_1221.xlsx'


def test_missing_and_unknown_files_are_rejected_without_running(env):
    module, client, token, calls, root = env
    response = post(client, token, {'Open Sales Order_1.CSV': b'x', 'POD_1.CSV': b'x'})
    assert response.status_code == 400
    assert 'Missing: Inventory CSV (WH01S)' in response.get_data(as_text=True)
    response = post(client, token, {**CSVS, 'notes.txt': b'x'})
    assert response.status_code == 400 and 'not a Daily Update file' in response.get_data(as_text=True)
    response = post(client, token, CSVS)  # first run needs a shipping schedule
    assert response.status_code == 400 and 'No HQ shipping schedule' in response.get_data(as_text=True)
    assert calls['files'] is None and module._job is None


def test_failed_etl_is_reported_and_site_not_reloaded(env):
    module, client, token, calls, root = env
    calls['fail'] = True
    post(client, token, {**CSVS, **SHIPPING})
    job = wait(module)
    assert job['state'] == 'failed' and calls['reloaded'] == 0
    assert 'IMPORT FAILED' in job['output'].getvalue()
    assert 'POD table missing required column' in job['output'].getvalue()


def test_bad_csrf_is_rejected(env):
    module, client, token, calls, root = env
    assert post(client, 'wrong', {**CSVS, **SHIPPING}).status_code == 400
    assert module._job is None


def test_interrupted_run_is_shown_as_interrupted(env):
    module, client, token, calls, root = env
    run = root / 'runs' / '20261221-080000'
    run.mkdir(parents=True)
    (run / 'status.json').write_text('{"id": "20261221-080000", "state": "running", "started": "x", '
                                     '"finished": null, "files": {}}')
    (run / 'output.txt').write_text('partial')
    assert module.load_run('20261221-080000')['state'] == 'interrupted'
    assert module.load_run('../etc') is None
