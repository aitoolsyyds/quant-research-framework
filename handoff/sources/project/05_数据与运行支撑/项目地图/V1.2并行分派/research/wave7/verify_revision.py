"""Exercise both clocks through the unmodified native Portal, before and after restart."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import select
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode

from append_revision import HERE, KEY, PORTAL, PRIOR_ID, PROJECT, store

API = '/api/opportunities'
PAGE = '/apps/web/opportunities'
OLD = '2024-12-11T11:56:00Z'
STATE_DB = 'opportunities.sqlite3'


def preceding(instant):
    return store.iso((datetime.fromisoformat(instant) - timedelta(microseconds=1))
                     .isoformat().replace('+00:00', 'Z'))


class Verification:
    def __init__(self, run):
        self.run = run
        self.state = run / 'state'
        self.calls = []
        self.commands = []
        self.checks = []

    def check(self, condition, name):
        store.require(condition, name)
        self.checks.append(name)

    @contextmanager
    def server(self, label):
        command = [sys.executable, '-B', str(PORTAL / 'serve.py'), '--port', '0',
                   '--state-dir', str(self.state)]
        with (self.run / f'{label}.stderr').open('wb') as logs:
            with subprocess.Popen(command, cwd=PROJECT, stdout=subprocess.PIPE, stderr=logs) as proc:
                try:
                    ready, _, _ = select.select([proc.stdout], [], [], 12)
                    self.check(bool(ready), f'{label} listens within timeout')
                    announcement = proc.stdout.readline().decode().strip()
                    match = re.fullmatch(r'Investment OS: http://127\.0\.0\.1:(\d+)/apps/web/', announcement)
                    self.check(match is not None, f'{label} actual canonical server ready on loopback')
                    self.port = int(match.group(1))
                    yield
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                    self.commands.append({'command': command, 'process_exit': proc.wait(timeout=12),
                                          'purpose': label, 'log': f'{label}.stderr'})

    def request(self, path, *, scope='historical', as_of=None, known_as_of=None, status=200):
        params = dict(scope=scope, as_of=as_of, known_as_of=known_as_of)
        route = path + '?' + urlencode({k: v for k, v in params.items() if v is not None})
        connection = HTTPConnection('127.0.0.1', self.port, timeout=10)
        try:
            connection.request('GET', route)
            response = connection.getresponse()
            content = response.read().decode()
            self.calls.append(dict(route=route, status=response.status,
                                   sha256=sha256(content.encode()).hexdigest()))
            self.check(response.status == status, 'HTTP expected status ' + route)
            return json.loads(content) if path.startswith(API) else content
        finally:
            connection.close()

    def append(self, name):
        command = [sys.executable, '-B', str(HERE / 'append_revision.py'), str(self.state)]
        receipt = subprocess.run(command, cwd=PROJECT, capture_output=True, text=True, timeout=40)
        (self.run / (name + '.stderr')).write_text(receipt.stderr)
        self.commands.append({'command': command, 'process_exit': receipt.returncode, 'purpose': name})
        self.check(receipt.returncode == 0, name + ' CLI successful')
        (self.run / (name + '.json')).write_text(receipt.stdout)
        return json.loads(receipt.stdout)

    def item(self, key=KEY, **params):
        item, = self.request(API + '/' + key, **params)['items']
        return item

    def persisted(self):
        with sqlite3.connect((self.state / STATE_DB).as_uri() + '?mode=ro', uri=True) as db:
            self.check(db.execute('PRAGMA integrity_check').fetchone() == ('ok',), 'SQLite integrity_check')
            return db.execute('SELECT * FROM opportunity_version ORDER BY card_id').fetchall()

    def verify(self):
        with self.server('first'):
            before = self.persisted()
            baseline = self.item(as_of=OLD)
            value_before = self.item('macys-value')
            self.check(len(before) == 8 and len(baseline['timeline']) == 2 and
                       baseline['card']['card_id'] == PRIOR_ID, 'native seed has both old short versions')
            new = self.append('append')
            duplicate = self.append('duplicate')
            record = new['record']
            card = record['card']
            effective, imported = card['decision_at'], new['portal_imported_at']
            self.check(new['inserted'] == 1 and duplicate['inserted'] == 0 and
                       duplicate['record'] == record and duplicate['portal_imported_at'] == imported,
                       'one row and same id/time on repeated append')
            self.check(store.iso(OLD) < effective <= imported <= new['transaction_finished_at'],
                       'new decision and effective local import belong to the actual current transaction')
            self.check(card['snapshot_sha256'] == new['snapshot']['snapshot_sha256'] and
                       store.digest({k:v for k,v in card.items() if k != 'card_id'}) == card['card_id'] and
                       store.digest({k:v for k,v in new['snapshot'].items() if k != 'snapshot_sha256'}) ==
                       card['snapshot_sha256'], 'card and evidence digests recompute')
            self.check(record['change']['action'] == 'revise' and record['change']['supersedes'] == PRIOR_ID
                       and record['change']['replacement'] == card['card_id'] and
                       record['change']['effective_at'] == effective, 'lineage points to old final card')
            after = self.persisted()
            self.check(len(after) == new['total_versions'] == 9 and set(before) < set(after),
                       'all eight original rows preserved byte for byte')
            self.check(self.item(as_of=effective, known_as_of=preceding(imported)) == baseline,
                       'one microsecond before Portal import still returns original')
            self.check(self.item(as_of=preceding(effective), known_as_of=imported) == baseline,
                       'one microsecond before research revision still returns original')
            self.check(self.item(as_of=effective, known_as_of=imported)['card'] == card,
                       'both clocks inclusive at actual registration boundaries')
            latest = self.item()
            self.check(latest['card'] == card and latest['portal_imported_at'] == imported and
                       len(latest['timeline']) == 3 and latest['can_create_execution_target'] is False and
                       card['execution_eligible'] is False and card['decision'] == 'insufficient_evidence' and
                       all(card[key] is None for key in ('case_buy_price_cap','buy_price_cap','executable_quote_usd',
                                                        'valid_until','case_next_session_open')),
                       'newest version is research evidence without candidate or execution fields')
            eps = card['eps_comparison']
            self.check((eps['preview']['eps_usd'], eps['issuer_adjusted_diluted_eps_usd'],
                        eps['difference_usd']) == ('0.03','0.04','0.01') and
                       eps['historical_price_reference']['daily_open_usd'] == '14.90' and
                       eps['historical_price_reference']['actual_opening_trade_timestamp_utc'] is None,
                       'source-specific EPS and retrospective-only price read back over API')
            self.check(self.item('macys-value') == value_before and value_before['last_withdrawal'] is not None,
                       'value version chain and actual withdrawal unchanged')
            response = self.request(API, scope='synthetic')
            self.check(sum(len(i['timeline']) for i in response['items']) == 3,
                       'three synthetic rows still isolated')
            self.request(API + '/' + KEY, as_of=OLD, known_as_of=OLD, status=404)
        dbsha = sha256((self.state / STATE_DB).read_bytes()).hexdigest()
        with self.server('reopened'):
            new_api = self.item(as_of=effective, known_as_of=imported)
            old_api = self.item(as_of=OLD, known_as_of=imported)
            self.check(new_api == latest and old_api == baseline, 'old and new card identical after server restart')
            self.check(self.item('macys-value') == value_before,
                       'existing withdrawn value read back identically after restart')
            old_page = self.request(PAGE + '/' + KEY, as_of=OLD, known_as_of=imported)
            new_page = self.request(PAGE + '/' + KEY, as_of=effective, known_as_of=imported)
            listing = self.request(PAGE, as_of=effective, known_as_of=imported)
            self.check('0.03 美元季度预期' not in old_page and '事后日线开盘观察' not in old_page
                       and '缺公告前已冻结' in old_page, 'original HTML has zero comparative-evidence leakage')
            self.check(all(value in new_page for value in (
                '0.03 美元季度预期','0.04 美元','+0.01 美元','14.90 美元','本版未设买入条件',
                '缺当时可用的可执行报价','06:22','06:55', eps['preview']['url'],
                '发行人下调全年每股收益指引', '可见版本', card['card_id'])),
                'unaltered native template renders comparison, sources, risk and decision gate')
            self.check('原候选已撤回' in listing and 'Macy’s · 短期' in listing,
                       'native list renders both current short and withdrawn value')
            (self.run / 'historical_detail.html').write_text(old_page)
            (self.run / 'revised_detail.html').write_text(new_page)
            (self.run / 'current_list.html').write_text(listing)
            for file, data in [('historical_api.json', old_api), ('revised_api.json', new_api)]:
                (self.run / file).write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n')
        self.check(self.persisted() == after and sha256((self.state / STATE_DB).read_bytes()).hexdigest() == dbsha,
                   'native restart and readback leave the complete store unchanged')
        return dict(status='PASS_ISOLATED_REVISION', scopes={'historical_versions':6,'synthetic_versions':3},
                    prior_card_id=PRIOR_ID, revised_card_id=card['card_id'],
                    decision_at_utc=effective, imported_at_utc=imported,
                    old_evidence_cutoff_utc=OLD, checks_passed=len(self.checks), checks=self.checks,
                    http_calls=self.calls, command_runs=self.commands, db_sha256=dbsha,
                    actual_browser_validation=False, canonical_state_modified=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_name')
    name = parser.parse_args().run_name
    if Path(name).name != name or name in {'.','..'}:
        parser.error('Use a new directory name within wave7')
    directory = HERE / name
    directory.mkdir()
    proof = Verification(directory).verify()
    (directory/'verification.json').write_text(json.dumps(proof, ensure_ascii=False, indent=2) + '\n')
    print(proof['status'], proof['checks_passed'], len(proof['http_calls']))


if __name__ == '__main__':
    main()
