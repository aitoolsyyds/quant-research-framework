"""Public synthetic red/green test. No previously produced numeric output is opened."""
from calendar import monthrange
from collections import Counter
from copy import deepcopy
from datetime import date
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import hashlib
import json
import os
import resource
import sys
import time

H = Path(__file__).resolve().parent
ROOT = H.parents[2]
RUNTIME = H.parent.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
B48 = H.parent/'B_月窗参考61跨日期适配_v48'
PIN_PATH = H/'public_pins.json'
PIN_RAW = PIN_PATH.read_bytes()
PINS = json.loads(PIN_RAW)
MODE = sys.argv[1]
assert MODE in {'red','green'}
READS, WRITES = Counter({str(PIN_PATH):1}), Counter()
READ_BYTES = len(PIN_RAW)
ALLOW = {Path(v['path']) for v in PINS.values()} | {H/x for x in ('scoped.py','component_reuse.py','public_pins.json')}
if MODE=='red':
    ALLOW |= {B48/x for x in ('scoped.py','component_reuse.py','public_pins.json')}
DEST = {H/f'{MODE}_result.json'}

def observe(event,args):
    global READ_BYTES
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if not p.is_relative_to(ROOT):
        return
    flags=args[2]
    if flags&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
        assert p in DEST, f'UNEXPECTED_PROJECT_WRITE:{p}'
        WRITES[str(p)]+=1
        return
    assert p in ALLOW or p.is_relative_to(RUNTIME) and p.suffix in {'.py','.pyc','.so'}, f'UNEXPECTED_PROJECT_READ:{p}'
    READ_BYTES+=p.stat().st_size
    assert READ_BYTES<=64*2**20
    READS[str(p)]+=1

sys.addaudithook(observe)

def module(name,path):
    raw=path.read_bytes()
    spec=spec_from_file_location(name,path)
    m=module_from_spec(spec)
    sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m

base=B48 if MODE=='red' else H
module('component_reuse',base/'component_reuse.py')
m=module('scoped',base/'scoped.py')
api=m.API()
SID='ARTIFICIAL:B49_MUTATION'
VOL='OSAP:2026.10:VolumeTrend'
HL='JKP-EXT251:rvolhl_21d'
RF='JKP153:rmax1_21d'
ret='OSAP:2026.10:Mom6m'

def at(d):
    return f'{d}T21:00:00+00:00'

def fixture():
    months=[(2016+i//12,1+i%12) for i in range(53)]
    days=[str(date(y,mo,monthrange(y,mo)[1])) for y,mo in months]
    ss,rows,ff,rf=[],[],[],[]
    for i,d in enumerate(days):
        ready=at(days[i+1] if i+1<len(days) else '2020-06-30')
        ss.append(dict(date=d,close_at=at(d),input_ready_at=ready))
        p=128.0+i/8+(i%7)/32
        rows.append(dict(origin='ARTIFICIAL',security_id=SID,date=d,present=True,
            values=dict(close=p,high=p+1,low=p-1,closeadj=p,closeunadj=p*2,volume=4096.0+i*32),
            quality=dict.fromkeys(m.FIELDS,True),assumed_available_at=ready,field_issue_mask=0,
            actual_published_at=None,actual_available_at=None,locator='ARTIFICIAL:Grid:'+d))
        ff.append(dict(date=d,market_nonmissing=True,state='KNOWN',assumed_available_at=ready,locator='ARTIFICIAL:FF3:'+d))
        rf.append(dict(month=d[:7].replace('-',''),value=Decimal('0.123456789012345678901'),
                       state='VALID',assumed_available_at=ready,locator='ARTIFICIAL:RF:'+d))
    rfcomp=api.code.rf
    return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_MUTATION',calendar_id='ARTIFICIAL_MONTHLY_SESSIONS',
        ids=[SID],sessions=ss,rows=rows,units=dict(m.FIELDS),
        reference=dict(identity='ARTIFICIAL_REFERENCE',vintage=m.RF_VINTAGE,
            ff3=dict(family='FF3',route_id=rfcomp.MASK_ROUTE,value_kind='BOOL_DATE_VALIDITY_ONLY',rows=ff),
            rf=dict(route_id=rfcomp.RF_ROUTE,frequency='monthly',unit='PERCENT_PER_MONTH',rows=rf)))

q=[dict(period_id='201912',observation_endpoint='2019-12-31',score_at=at('2020-01-31'),output_ids=[SID]),
   dict(period_id='202003',observation_endpoint='2020-03-31',score_at=at('2020-04-30'),output_ids=[SID])]
checks=[]
def check(name,passed,evidence=None):
    checks.append(dict(name=name,passed=bool(passed),evidence=evidence))

def reject(operation):
    try:
        operation()
    except ValueError as err:
        return str(err)=='PREPARED_INPUT_MUTATED'
    return False

def report():
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    fail=[x['name'] for x in checks if not x['passed']]
    result=dict(mode=MODE,pid=os.getpid(),exit=2 if fail or peak>2**30 else 0,
                checks=checks,failures=fail,python=sys.executable,argv=sys.argv,peak_rss_bytes=peak,
                project_read_bytes=READ_BYTES,opens=dict(READS),time_s=time.monotonic()-start,
                project_write_paths=[str(p) for p in DEST],real_body_opens=0,old_answer_opens=0,effect_runs=0)
    with next(iter(DEST)).open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps({k:result[k] for k in ('mode','pid','exit','failures','peak_rss_bytes','project_read_bytes','time_s')}),flush=True)
    return result['exit']

start=time.monotonic()
packet=fixture()
p=api.prepare(packet)
scope=api.bind(p,q[:1],[VOL])
initial=api.calculate(p,scope)[0]['raw_value']
seq=p.daily[SID]
i=next(i for i,r in enumerate(seq) if r['date']==q[0]['observation_endpoint'])
before=seq[i]
seq[i]=dict(before,volume=before['volume']+1_000_000.0)
if MODE=='red':
    rebound=api.bind(p,q[:1],[VOL])
    changed=api.calculate(p,rebound)[0]['raw_value']
    check('same_date_daily_replacement_rejected',False,
          dict(binding_unchanged=p.prepared_hash==p.current_binding(),before=initial,after=changed))
    assert changed!=initial
    raise SystemExit(report())
check('same_date_daily_replacement_rejected_at_bind',reject(lambda:api.bind(p,q[:1],[VOL])))
check('same_date_daily_replacement_rejected_with_old_scope',reject(lambda:api.calculate(p,scope)))
seq[i]=before
check('restored_record_exact_original_value',api.calculate(p,scope)[0]['raw_value'].hex()==initial.hex())
# Exercise the actual live representations and cache entries, not just their source packet.
from dataclasses import dataclass
from datetime import timedelta

@dataclass
class Mutation:
    name: str
    mapping: object
    key: object
    value: object

    def probe(self,scope):
        old=self.mapping[self.key]
        self.mapping[self.key]=self.value
        try:
            check(self.name+'_rebind',reject(lambda:api.bind(p,q,[VOL,HL,RF,ret])))
            check(self.name+'_bound_call',reject(lambda:api.calculate(p,scope)))
        finally:
            self.mapping[self.key]=old

sources=[VOL,HL,RF,ret,'OSAP:2026.10:High52']
bound=api.bind(p,q,sources)
out=api.calculate(p,bound)
check('positive_full_key_set',len(out)==len(bound['expected_keys'])==10 and
      {(r['source_id'],r['security_id'],r['period_id'],r['component_id']) for r in out}=={tuple(k) for k in bound['expected_keys']})
check('memos_created_by_real_component_calls',len(p.hl_daily)==1 and len(p._rf.gate_cache)==2 and p.hl_calls==1)
check('warm_call_identical_status_units_clocks_and_values',m.hash_object(api.calculate(p,bound))==m.hash_object(out) and p.hl_calls==1)
monthkey=next(k for k,v in p.month_index.rows.items() if v['state']=='VALID')
ppkey=(SID,q[0]['observation_endpoint'])
refkey=next(iter(p._rf.rf))
gatekey=next(iter(p._rf.gate_cache))
d=q[0]['observation_endpoint']
timeline=p._rf.session_timeline
data=[
    Mutation('raw_same_key_replacement',p.raw,ppkey,dict(p.raw[ppkey],close=8.)),
    Mutation('daily_order',p.daily, SID,list(reversed(p.daily[SID]))),
    Mutation('calendar_clock',p.by_day,d,dict(p.by_day[d],input_ready_at=at('2020-02-29'))),
    Mutation('calendar_endpoint',p.ends,'2019-12','2019-12-30'),
    Mutation('calendar_dates',p.days,0,'2016-01-30'),
    Mutation('calendar_sessions',p.sessions,0,dict(p.sessions[0],close_at=at('2016-01-30'))),
    Mutation('output_native_axis',p.ids,0,'ARTIFICIAL:OTHER'),
    Mutation('month_report_row',p.month_index.rows,monthkey,dict(p.month_index.rows[monthkey],value=.75)),
    Mutation('month_origin',p.month_index.origins,SID,0),
    Mutation('month_panel_cell',p.month_index.panels[SID],1,dict(p.month_index.panels[SID][1],ret=.8)),
    Mutation('daily_P_cell',p.pindex.rows,ppkey,dict(p.pindex.rows[ppkey],value=42.)),
    Mutation('RF_converted_cell',p._rf.rf,refkey,dict(p._rf.rf[refkey],value=.9)),
    Mutation('RF_bool_mask_cell',p._rf.ff,d,dict(p._rf.ff[d],market_nonmissing=False)),
    Mutation('RF_price_role_cell',p._rf.rows[ppkey]['fields'],'price_index',dict(p._rf.rows[ppkey]['fields']['price_index'],value=42.)),
    Mutation('RF_session_axis',p._rf.dates,0,'2016-01-30'),
    Mutation('RF_session_index',p._rf.index,d,0),
    Mutation('RF_snapshot_role_gate',p._rf.dto,'snapshot_id','ARTIFICIAL_WRONG'),
    Mutation('RF_completed_period_timeline',vars(p._rf),'session_timeline',((timeline[0][0],timeline[0][1]+timedelta(hours=2)),)+timeline[1:]),
    Mutation('RF_named_use_cache_result',p._rf.gate_cache[gatekey],'status','WAIT_RF_MONTH_OUTSIDE_FIXED_VINTAGE'),
    Mutation('HL_cached_trimmed_prefix',p.hl_daily,SID,(d,p.hl_daily[SID][1])),
    Mutation('HL_cached_daily_values',p.hl_daily[SID][1][10],'volume',17.),
    Mutation('bound_input_hash',vars(p),'input_hash','0'*64),
    Mutation('bound_reference_hash',vars(p),'reference_hash','1'*64),
    Mutation('source_reference_value',p.reference['rf']['rows'][0],'value',Decimal('8.45')),
]
for mutation in data:
    mutation.probe(bound)

gate_entry=p._rf.gate_cache.pop(gatekey)
check('deleted_RF_cache_entry_detected',reject(lambda:api.calculate(p,bound)))
p._rf.gate_cache[gatekey]=gate_entry
p.hl_daily['ARTIFICIAL:EXTRA']=p.hl_daily[SID]
check('inserted_HL_cache_entry_detected',reject(lambda:api.calculate(p,bound)))
p.hl_daily.pop('ARTIFICIAL:EXTRA')

one=api.calculate(p,api.bind(p,q[:1],sources))
two=api.calculate(p,api.bind(p,q[1:],sources))
def feature_key(row):
    return tuple(row[k] for k in ('source_id','security_id','period_id','component_id'))
check('time_chunks_bitwise_full_rows_equal',m.hash_object(sorted(one+two,key=feature_key))==m.hash_object(sorted(out,key=feature_key)))
check('public_bootstrap_paths_exactly_once',all(READS[r['path']]==1 for r in PINS.values()))
check('prepared_binding_stable_when_valid_caches_grow',p.current_binding()==p.prepared_hash)
raise SystemExit(report())
