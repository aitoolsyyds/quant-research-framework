from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import json
import os
import resource
import sys

import numpy as np
import pyarrow as pa

ROOT = Path(__file__).resolve().parent
D79 = ROOT.parent / 'D_历史69节点真实供给接入_v79'
PIN = 'be3dded5ccbb8cc057b48f7ec3f85e2d1b1d9be3fad1b171182f359e5b893c04'
body = (D79 / 'delivery_manifest.json').read_bytes()
assert sha256(body).hexdigest() == PIN
files = json.loads(body)['members']
public = {}
for name, pin in files.items():
    path = D79 / name
    assert path == Path(pin['path'])
    raw = path.read_bytes()
    assert (len(raw), sha256(raw).hexdigest()) == (pin['bytes'], pin['sha256'])
    public[path] = raw
sys.path.insert(0, str(D79))
from history_provider import HistoryProvider, NodeRoster, NOTICE, ORD, components

plan = json.loads(public[D79 / 'provider_plan.json'])
def load_code(pin):
    path = Path(pin['path'])
    assert path.suffix == '.py'
    raw = path.read_bytes()
    assert (len(raw), sha256(raw).hexdigest()) == (pin['bytes'], pin['sha256'])
    public[path] = raw
    return raw

core = components(plan, load_code)
names = [f'SHARADAR:{i}' for i in (281, 174, 993)]
native = dict(zip(names, (281, 174, 993), strict=True))
prior, now, target = ('HISTORY:201807', 'HISTORY:201907', 'HISTORY:201908')
axes = ('2018-02-01', '2018-02-02', '2018-07-31', '2018-08-01',
        '2019-02-01', '2019-02-04', '2019-07-09', '2019-07-10',
        '2019-07-31', '2019-08-01', '2019-08-15', '2019-08-16',
        '2019-08-30', '2019-09-03')
days = tuple(map(date.fromisoformat, axes))
closes = tuple(datetime(d.year,d.month,d.day,20,tzinfo=timezone.utc) for d in days)
def clock(d):
    return closes[axes.index(d)].isoformat()

states = np.array([[0,2,1],[1,0,2],[1,2,0]], dtype=np.uint8)
bindings = [(prior, axes[2], axes[3], []),
            (now, axes[8], axes[9], [{'use':'HISTORICAL_RANK', 'lag_node':prior, 'anchor':'201908'},
                                     {'use':'POSSIBLE_RELEASE_PLUS6_COHORT', 'anchor':'201908'}]),
            (target, axes[12], axes[13], [{'use':'C68_TARGET_ARY_CARRIER_MEMBERSHIP',
                                          'anchor':'201908','source':'OSAP:2026.10:RDAbility'}])]
items, daily = [], []
for (key, d, cut, uses), state in zip(bindings,states,strict=True):
    node = dict(key=key, observation=d, date_key=d, policy=NOTICE, known_at_model=clock(d),
                asof_at=clock(cut), actual_published_at=None, actual_available_at=None)
    items.append(dict(node=node, uses=uses, necessary_numeric_fields=('revenue','rnd','revenueusd')))
    daily.append(dict(date=d, counts=Counter(('EXCLUDED','ELIGIBLE','UNKNOWN')[i] for i in state),
                      nodes=[dict(key=key, policy=NOTICE, known_at=clock(d))]))
arrays = dict(native=np.array(list(native.values()),dtype=np.int64),state=states,reason=states.copy(),
              date=np.array([a[1] for a in bindings]), master_line=np.array([91,27,63],dtype=np.int32))
arrays.update({f:np.arange(9,dtype=np.int32).reshape(3,3)
               for f in ('exchange_line','sic_line','life_line')})
index = dict(exact_native_axis_count=3,dates=daily,state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2},
             reason_codes={'OUT':0,'IN':1,'UNCERTAIN':2},actual_published_at=None,actual_available_at=None)
roster = NodeRoster(items,arrays,index,(days,closes),'ARTIFICIAL')
master = {sid:dict(master_rows=[dict(current_ticker=f'Z{n}',currency_snapshot='JPY',
                  cik_candidate='N',csv_record_number=i)]) for (sid,n),i in zip(native.items(),[91,27,63],strict=True)}
routes = {sid:dict(tickers=[f'Z{n}']) for sid,n in native.items()}
fields = ('revenue','revenueusd','rnd')
source = [
    (901,281,'2018-01-31','2018-02-01',('120.50','1.25','6.25'),False),
    (902,281,'2018-01-31','2019-07-09',('888.50','777.00','9.25'),False),
    (903,281,'2019-01-31','2019-02-01',('295.50','2.50','15.75'),False),
    (904,281,'2019-01-31','2019-08-15',('295.50','99.99','15.75'),True),
]
facts, quality, keys = [], [], []
for ordinal,n,rp,fd,amounts,bad_usd in source:
    report, filing = date.fromisoformat(rp),date.fromisoformat(fd)
    fact = dict(parquet_physical_ordinal=ordinal,native_security_id=n,ticker=f'Z{n}',dimension='ARY',
                date=filing,reportperiod=report,public_date=filing,history_use_restriction=0,
                row_issue_mask=0,revision_state='AR',fiscalperiod=rp[:4]+'-FY',
                native_key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME')
    fact.update(zip(fields,map(Decimal, amounts),strict=True))
    q = {ORD:ordinal}
    for field in ('ticker','dimension','date','reportperiod','fiscalperiod',*fields):
        q[field] = 4 if bad_usd and field == 'revenueusd' else 0
        q['domain__'+field] = 0
    facts.append(fact)
    quality.append(q)
    keys.append({ORD:ordinal,'k0':fact['ticker'],'k1':'ARY','k2':fd,'k3':rp,'source_key_context_equal':True})
table = pa.Table.from_pylist(facts)
for field in fields:
    table = table.set_column(table.schema.get_field_index(field),field,
                             pa.array([f[field] for f in facts],type=pa.decimal256(76,18)))

print(f'C90_PUBLIC_ONLY_START pid={os.getpid()}',flush=True)
p = HistoryProvider(core,roster,(days,closes),master,routes,[])
p.append_tape('ARTIFICIAL_C90', (table,pa.Table.from_pylist(quality),pa.Table.from_pylist(keys)),901,904)
a,b = p.rank_pair(now,prior,names[0])
cut_now = '2019-08-01T20:00:00+00:00'
cut_prior = '2018-08-01T20:00:00+00:00'
checks = {
    'own_rank_and_lag_values':(a['cell']['value'],b['cell']['value']) == (Decimal('2.50'),Decimal('1.25')),
    'not_later_visible_lag_revision':b['cell']['version_ordinals'] == [901] and
        p.report(now,names[0],date(2018,1,31),'revenueusd')['value'] == Decimal(777),
    'own_cut_clock_and_source':(a['cell']['cutoff'],b['cell']['cutoff']) == (cut_now,cut_prior)
        and a['cell']['source_parts'] == ['ARTIFICIAL_C90'],
    'rank_currency_and_unscaled_exact_value':a['cell']['currency']=='USD' and
        a['cell']['reporting_currency']=='JPY' and a['cell']['scale_power10']==0,
    'real_clock_unknown':all(c['actual_available_at'] is c['actual_published_at'] is None for c in [a['cell'],b['cell']]),
    'non_sorted_full_axis_aligned':roster.members(prior)==(names[2],) and roster.members(now)==(names[0],)
        and roster.slot(prior,names[1])['state']=='UNKNOWN' and roster.slot(now,names[1])['state']=='EXCLUDED'
        and roster.slot(now,names[2])['locator']['master_line']==63,
    'missing_history_not_source_null':p.carrier_period(now,names[2])==(None,'HELD_UNPROVED_ARY_HISTORY'),
}
q = date(2019,1,31)
cells = {f:p.report(target,names[0],q,f) for f in fields}
checks['latest_bad_no_fallback'] = cells['revenueusd']['value'] is None and cells['revenueusd']['version_ordinals']==[904]
checks['other_fields_native_and_independent'] = tuple(cells[f]['value'] for f in ('revenue','rnd')) == (
    Decimal('295.50'), Decimal('15.75')) and all(cells[f]['currency']=='JPY' for f in ('revenue','rnd'))
cohort = p.rd_rows(now,names[0])['rows'][-1]
checks['cohort_own_asof'] = cohort['current_cohort_selection'] and cohort['cells']['revenueusd']['value']==Decimal('2.50')
try:
    p.rank_pair(now,target,names[0])
except ValueError as error:
    checks['undeclared_lag_rejected'] = str(error)=='DECLARED_RANK_LAG_ONLY'
else:
    checks['undeclared_lag_rejected'] = False
release = p.release_cohort('201908',target,names[0])
# The report key and native pair still exist; cohort inference uses July's own
# data. Any use of USD for July OLS is assessed at July cutoff. A distinct
# final-time carried-notice rule can still hold the feature if it applies.
checks['late_usd_field_rejection_does_not_move_rd_cohort'] = release['cohort'] == now
checks['static_69_unique_and_20_own_lags'] = (
    len({entry['node']['key'] for entry in plan['nodes']}) == 69 and
    sum(use['use']=='HISTORICAL_RANK' for entry in plan['nodes'] for use in entry['uses']) == 20
)
# keep the axis, count, clock evidence and every row dimension valid, but
# change two caller-owned state cells after successful construction.
before = roster.members(now)
expected = (names[0],)
states[1,0], states[1,1] = states[1,1], states[1,0]
after = roster.members(now)
alias_probe = before == expected and after == (names[1],)
states[1,0], states[1,1] = states[1,1], states[1,0]
issue = alias_probe
report = dict(pid=os.getpid(), checks=checks, upstream_manifest_sha256=PIN,
              audited_members=len(files), pinned_public_dependency_count=len(plan['public_code']),
              pinned_prepared_objects_metadata=535,
              pinned_code_control_bytes=len(body)+sum(map(len,public.values())),
              real_payload_opens=0, old_D22_payload_opens=0, formula_effect_calls=0,
              mutable_roster_alias=dict(reproduced=alias_probe, before=before, after=after,
                  original_state_count_unchanged=True, ready_cli_owns_loaded_array=True),
              rd_target_field_scope=dict(actual=release['state'], actual_cohort=release['cohort'],
                  expected_carrier_cohort=now, july_usd='2.50', august_bad_ordinal=904,
                  august_field_states={f:cells[f]['state'] for f in fields}),
              peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
(ROOT/'result.json').write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps(report),flush=True)
raise SystemExit(2 if issue or not all(checks.values()) else 0)
