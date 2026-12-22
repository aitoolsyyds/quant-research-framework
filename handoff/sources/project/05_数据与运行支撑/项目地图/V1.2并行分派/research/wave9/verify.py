"""Verify real Portal list/detail behavior, historical clocks, and reopen persistence."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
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

from serve_candidate import HERE, PORTAL, PROJECT

API = '/api/opportunities'
PAGE = '/apps/web/opportunities'
KEY = 'nvda-short_term'
HISTORICAL = '2026-11-17T21:21:00.000000Z'
MACYS_OLD = '2024-12-11T11:56:00Z'
DB = 'opportunities.sqlite3'


def instant(value):
    return value.isoformat(timespec='microseconds').replace('+00:00','Z')


def earlier(value):
    return instant(datetime.fromisoformat(value) - timedelta(microseconds=1))


class Checks:
    def __init__(self, run):
        self.run = run
        self.state = run/'state'
        self.checks = []
        self.calls = []
        self.processes = []

    def check(self, good, label):
        if not good:
            raise ValueError(label)
        self.checks.append(label)

    def save(self, name, value):
        (self.run/name).write_text(value if isinstance(value,str) else json.dumps(value,ensure_ascii=False,indent=2)+'\n')

    @contextmanager
    def server(self, label, source, state=None):
        command = [sys.executable,'-B',str(source),'--port','0','--state-dir',str(state or self.state)]
        with (self.run/f'{label}.stderr').open('wb') as err:
            with subprocess.Popen(command,cwd=PROJECT,stdout=subprocess.PIPE,stderr=err) as running:
                try:
                    ready,_,_ = select.select([running.stdout],[],[],15)
                    self.check(bool(ready),f'{label} native readiness within timeout')
                    line = running.stdout.readline().decode().strip()
                    match = re.fullmatch(r'Investment OS: http://127\.0\.0\.1:(\d+)/apps/web/',line)
                    self.check(match is not None,f'{label} native Portal actual loopback startup')
                    self.port = int(match.group(1))
                    yield
                finally:
                    if running.poll() is None:
                        running.terminate()
                    self.processes.append(dict(name=label,args=command,exit=running.wait(timeout=15),
                                               log=f'{label}.stderr'))

    def get(self, path, status=200, **params):
        route = path + ('?' + urlencode(params) if params else '')
        connection = HTTPConnection('127.0.0.1',self.port,timeout=12)
        try:
            connection.request('GET',route)
            response = connection.getresponse()
            raw = response.read()
            self.calls.append(dict(path=route,status=response.status,body_sha256=sha256(raw).hexdigest()))
            self.check(response.status == status,f'HTTP {status} {route}')
            return json.loads(raw) if path.startswith(API) else raw.decode()
        finally:
            connection.close()

    def item(self, key, **params):
        row, = self.get(API+'/'+key,**params)['items']
        return row

    def rows(self, state=None):
        with closing(sqlite3.connect(((state or self.state)/DB).as_uri()+'?mode=ro',uri=True)) as db:
            self.check(db.execute('PRAGMA integrity_check').fetchone()==('ok',),'SQLite store integrity')
            return db.execute('SELECT * FROM opportunity_version ORDER BY scope,key,decision_time').fetchall()

    def verify(self):
        source = HERE/'serve_candidate.py'
        with self.server('canonical_before',PORTAL/'serve.py'):
            baseline = self.rows()
            value = self.item('macys-value')
            old = self.item('macys-short_term',as_of=MACYS_OLD)
            new = self.item('macys-short_term')
            synthetic = self.get(API,scope='synthetic')['items']
            self.get(API+'/'+KEY,status=404)
            self.check(len(baseline)==9 and value['last_withdrawal'] and
                       len(new['timeline'])==3 and 'eps_comparison' not in old['card']
                       and new['card']['eps_comparison']['difference_usd']=='0.01',
                       'known real store includes all Macy’s versions and withdrawal')
        started = instant(datetime.now(timezone.utc))
        with self.server('candidate_upgrade',source):
            ready = instant(datetime.now(timezone.utc))
            persisted = self.rows()
            self.check(len(persisted)==11 and set(baseline)<set(persisted), 'two rows added and nine originals byte-identical')
            nvda_rows = [row for row in persisted if row[2]==KEY]
            self.check(len(nvda_rows)==2 and nvda_rows[0][3]==HISTORICAL and
                       len({row[4] for row in nvda_rows})==1 and started<=nvda_rows[0][4]<=ready,
                       'audit captures actual startup wall-clock registration of both versions')
            imported = nvda_rows[0][4]
            self.get(API+'/'+KEY,status=404,as_of=earlier(HISTORICAL),known_as_of=imported)
            self.get(API+'/'+KEY,status=404,as_of=HISTORICAL,known_as_of=earlier(imported))
            self.get(API+'/'+KEY,status=404,as_of=HISTORICAL,known_as_of=HISTORICAL)
            self.get(PAGE+'/'+KEY,status=404,as_of=HISTORICAL,known_as_of=earlier(imported))
            historic = self.item(KEY,as_of=HISTORICAL,known_as_of=imported)
            historical_after_close = self.item(KEY,as_of='2026-11-18T21:00:00Z',known_as_of=imported)
            just_before_archive = self.item(KEY,as_of=earlier(imported),known_as_of=imported)
            archive = self.item(KEY,as_of=imported,known_as_of=imported)
            self.check(historic==historical_after_close==just_before_archive and len(historic['timeline'])==1 and
                       len(historic['evidence'])==4 and 'price_review' not in historic and
                       not any(r['id']=='NVDA-PRICE_REVIEW' for r in historic['evidence']),
                       'historical requests cannot read later price review even with current archive knowledge')
            self.check(archive['change']['supersedes']==historic['card']['card_id'] and
                       archive['change']['effective_at']==imported and len(archive['timeline'])==2 and
                       archive['card']['research_window_status_at_intake']=='expired' and
                       archive['source_card_id']==historic['source_card_id']==
                       '65043be8f34040557d284c9504fbd3b53b2dc02d444fa36605031ee416b0997d',
                       'actual archive version follows historic card and preserves original source ID')
            for item in (historic,archive):
                self.check(item['portal_imported_at']==imported and item['source_capture_at']<imported and
                           item['display_status']=='insufficient_evidence' and not item['can_create_execution_target'] and
                           not item['card']['execution_eligible'] and all(item['card'][key] is None for key in
                           ('case_buy_price_cap','buy_price_cap','executable_quote_usd','valid_until','order_target')),
                           'source and actual archive clocks preserve insufficient-evidence and no execution')
                self.check(item['card']['source_specific_surprise_usd']=='0.21','public EPS comparison visible')
            ref = archive['price_review']
            self.check(ref['reported_cross']['reported_opening_price_usd']=='159.23' and
                       ref['reported_cross']['reported_opening_volume_shares']==4576207 and
                       ref['yahoo_first_minute_open_usd']=='159.19' and ref['permitted_use']=='retrospective_reference_only' and
                       ref['reported_cross']['historical_event_timestamp_utc'] is None and
                       ref['reported_cross']['native_itch_message'] is None,'two price types stay distinct and neither serves as an executable print')
            self.check(self.item('macys-value')==value and self.item('macys-short_term',as_of=MACYS_OLD)==old and
                       self.item('macys-short_term')==new and self.get(API,scope='synthetic')['items']==synthetic,
                       'all preexisting native API outcomes preserved')
            self.get(API+'/'+KEY,status=404,scope='synthetic')
            old_html = self.get(PAGE+'/'+KEY,as_of=HISTORICAL,known_as_of=imported)
            current_html = self.get(PAGE+'/'+KEY,as_of=imported,known_as_of=imported)
            listing = self.get(PAGE,as_of=imported,known_as_of=imported)
            self.check('2.47 美元' in old_html and '2.68 美元' in old_html and '159.23 美元' not in old_html and
                       '159.19 美元' not in old_html and '观察窗已关闭' not in old_html,
                       'native historical HTML contains EPS and omits later price review')
            self.check(all(t in current_html for t in ('159.23 美元','159.19 美元','第三方竞价索引','缺当时可用的可执行报价',
                                                       '本版未设买入条件','观察窗已关闭','证据不足')) and
                       'NVIDIA · 短期' in listing and '原候选已撤回' in listing,
                       'native current HTML displays provenance, price limits, and legacy opportunity list')
            self.save('historical.json',historic)
            self.save('archive.json',archive)
            self.save('historical.html',old_html)
            self.save('archive.html',current_html)
            self.save('list.html',listing)
        unchanged = sha256((self.state/DB).read_bytes()).hexdigest()
        with self.server('candidate_reopen',source):
            self.check(self.rows()==persisted and sha256((self.state/DB).read_bytes()).hexdigest()==unchanged,
                       'restart idempotent with zero new rows and identical SQLite bytes')
            self.check(self.item(KEY,as_of=HISTORICAL,known_as_of=imported)==historic and
                       self.item(KEY,as_of=imported,known_as_of=imported)==archive,
                       'both native query clocks reproduce identical records after reopen')
        with self.server('candidate_fresh',source,self.run/'fresh_state'):
            fresh = self.item(KEY)
            self.check(len(self.rows(self.run/'fresh_state'))==11 and fresh['portal_imported_at']>imported and
                       len(fresh['timeline'])==2,'fresh canonical startup path publishes once with its own clock')
        return dict(status='PASS_ISOLATED_NATIVE_PORTAL',historical_decision_at=HISTORICAL,
                    source_intake_at=historic['source_capture_at'],actual_portal_imported_at=imported,
                    native_database_sha256=unchanged,added_rows=2,preserved_rows=9,checks_passed=len(self.checks),
                    checks=self.checks,http_calls=self.calls,processes=self.processes,
                    browser_visual_validation=False,canonical_changes=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_name')
    name = parser.parse_args().run_name
    if Path(name).name!=name or name in {'.','..'}:
        parser.error('Use an unused subdirectory name within wave9')
    run=HERE/name
    run.mkdir()
    checks=Checks(run)
    result=checks.verify()
    checks.save('verification.json',result)
    print(result['status'],result['checks_passed'],len(result['http_calls']))


if __name__ == '__main__':
    main()
