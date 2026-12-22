from calendar import monthrange
from collections import Counter
from datetime import date, timedelta
import gzip
import json
import os
import tempfile
from pathlib import Path
import launch

engine, hist, cards, flows, schedule, plan = launch.public_plan()
pivot = ['201004', '201005']
mods = hist.modules()
p, t, _, _, _, _ = mods
checks = []


def check(label, cond):
    assert cond, label
    checks.append(label)


def rejects(label, periods, completed=()):
    try:
        launch.validate_months(plan, periods, completed)
    except ValueError:
        checks.append(label)
    else:
        raise AssertionError(label)


check('plan_readback', json.loads((launch.HERE/'remaining_plan.json').read_bytes()) == plan)
check('188_new_months_548208_keys', plan['remaining_months'] == 188 and plan['remaining_keys'] == 548208)
check('2010_9_and_2020_11_other_years_12', all(len(y['periods']) ==
      {'2010':9, '2020':11}.get(year,12) for year,y in plan['years'].items()))
check('four_reused_months_legacy_five_groups', set(plan['reused'])==launch.RESERVED and
      [g['keys'] for g in plan['reused']['202012']['groups']]==[504,144,846,1350,72] and
      all(g['prespecification'] for g in plan['reused']['202012']['groups']))
check('c117_charge_includes_bytes_and_ready', plan['cumulative_initial_charge_bytes'] == 3467334)
check('c106_required_on_reuse', plan['reused']['202012']['required_metadata_overlay']['sha256'] ==
      hist.PUBLIC_PINS[hist.OVERLAY])
check('full_year_release_scope', len(launch.validate_months(plan, plan['years']['2011']['periods'])['periods']) == 12)
for period in sorted(launch.RESERVED):
    rejects(f'reserves_{period}', [period])
rejects('wrong_month', ['201013'])
rejects('duplicate_month', ['201004','201004'])
rejects('cross_year', ['201012','201101'])
rejects('reverse_months', ['201005','201004'])
rejects('cannot_overwrite_successful_month', pivot, ('201004',))

scopes = engine.month_specs(schedule, cards, pivot)
shared = set(scopes[pivot[0]]['natives']) & set(scopes[pivot[1]]['natives'])
sid = sorted(shared)[0]
native = int(sid.split(':')[1])
scores = {s['cutoff'][:10]:s['cutoff'].split('T')[1][:2] for s in scopes.values()}
start = date(1997,1,1)
days = (start+timedelta(days=i) for i in range(5300))
calendar = [(str(d),str(d)+f'T{scores.get(str(d),"21")}:00:00+00:00') for d in days if d.weekday()<5]
reference = dict(calendar=calendar, notices=[])
fixture = hist.H / 'artificial_test.py'
text = engine.read(fixture, '617062cba484db2b3308e8d95b3bd3762d3ca6bbbce046af4c796d5d242264ad').decode()
body = text[text.index('def report('):text.index('\npast=[]')].replace('native_security_id=910001', f'native_security_id={native}')
ns = dict(P=p,T=t,sid=sid,ref=t.Reference(reference),date=date,monthrange=monthrange,timedelta=timedelta)
exec(body, ns)
make = ns['report']
rows = [make(i+1, dim, year, month) for i,(dim,year,month) in enumerate(
    (dim,y,m) for y in range(1998,2010) for dim,m in
    [('ARY',12),('ARQ',3),('ARQ',6),('ARQ',9),('ARQ',12)])]
rows += [make(801,'ARQ',2009,9,date(2010,5,12),sales=9000),
         make(802,'ARQ',2009,9,date(2010,7,19),sales=99000)]


class Fixture:
    def __init__(self):
        self.calls = Counter()
        self.reference = reference

    def records(self, native):
        self.calls[native] += 1
        return rows if native==sid else ()


source = Fixture()
out = launch.HERE/'artificial_run_v1'
report = engine.calculate(out, source, scopes, hist, cards, mods, flows, 'ARTIFICIAL', dict(fixture='generated'))
check('all_native_loads_once', set(source.calls.values())=={1} and len(source.calls)==
      len(set.union(*(set(s['natives']) for s in scopes.values()))))
check('all_5832_keys_in_two_new_months', sum(x['keys'] for x in report['months'].values())==5832)
early, late = (report['months'][m]['asof_candidate_counts'][sid] for m in pivot)
check('between_scores_late_revision_becomes_visible', early['visible_count']+1==late['visible_count']
      and early['later_version_count']-1==late['later_version_count'] and late['later_version_count']>0)
for m in pivot:
    with gzip.open(out/f'{m}.ndjson.gz','rt') as handle:
        body = [json.loads(x) for x in handle]
    check('key_uniqueness_and_digest_'+m, len(body) == 2916 and report['months'][m]['expected_key_sha256']
          == plan['years']['2010']['months'][m]['expected_key_sha256'] and len({
          tuple(r[k] for k in ('security_id','source_id','period_id','component_id')) for r in body})==2916)
    check('no_fake_numeric_for_empty_natives_'+m, sum(r['security_id']!=sid and r['raw_exact'] is None and
          r['state'] in ('HELD','SOURCE_NULL') for r in body)==2754)
    check('all_162_populated_native_routes_'+m, len({r['source_id'] for r in body if r['security_id']==sid})==162)

with tempfile.TemporaryDirectory() as tdir:
    run = Path(tdir)/'finished'
    run.mkdir()
    ready = dict(report, origin='REAL')  # Test metadata only; not promoted to an actual readiness.
    ready_bytes = json.dumps(ready).encode()
    (run/'READY.json').write_bytes(ready_bytes)
    failed = Path(tdir)/'failed'
    failed.mkdir()
    (failed/'orphan.partial.ndjson.gz').write_bytes(b'partial')
    done, used = launch.existing_runs(Path(tdir))
    check('existing_ready_census_and_failed_bytes', done==set(pivot) and used==len(ready_bytes)+7)
    rejects('prior_result_cannot_be_overwritten', [pivot[1]], done)

result = dict(status='C118_ARTIFICIAL_PASS', checks=checks, artificial_keys=5832, pid=os.getpid(),
              peak_rss=p.rss(), real_carrier_body_reads=0, old_expected_body_reads=0, effects=False)
with (launch.HERE/'artificial_result.json').open('x') as f:
    json.dump(result,f,ensure_ascii=False,indent=2); f.write('\n')
print(f'C118_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} keys=5832',flush=True)
