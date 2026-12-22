from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
from pathlib import Path
from hashlib import sha256
from types import ModuleType
import json,os,sys

import adapter as a

H=Path(__file__).resolve().parent
plan=H.parent/'C_技术265六日两桶校准入口准备_v125/readset.json'
raw=plan.read_bytes()
assert sha256(raw).hexdigest()=='2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0'
plan=json.loads(raw)
def load(label):
    p=plan['upstream_code'][label]; s=Path(p['path']).read_bytes()
    assert (len(s),sha256(s).hexdigest())==(p['bytes'],p['sha256'])
    m=ModuleType(label);m.__file__=p['path'];sys.modules[label]=m
    exec(compile(s,p['path'],'exec'),vars(m));return m
b56,bridge,oracle=(load(k) for k in ('b56','bridge','oracle'))
api=b56.NativeAPI(b56.FIXTURE)
rids=[s['source_id'] for s in plan['sources'] if 'prefix_seed_date' in s]
cal=[]
start=date(2020,1,2)
days=[start+timedelta(days=i) for i in range(155) if (start+timedelta(days=i)).weekday()<5]
def t(d):return datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=21)
for d,nxt in zip(days,days[1:]):
    cal.append(dict(date=str(d),close_at=t(d).isoformat(),ready_at=t(nxt).isoformat()))
native=700001
def fixture(flat=False):
    out=[]
    for i,slot in enumerate(cal):
        if i<5:continue
        p=100. if flat else 100.+i/4
        f=dict(open=p,high=p+1,low=p-1,close=p,closeadj=p,closeunadj=p,volume=1000.)
        out.append(dict(native_security_id=native,source_namespace_id=1,source_row_id=i,
            original_row_group=0,original_row_offset=i,date=date.fromisoformat(slot['date']),
            assumed_available_at=a.instant(slot['ready_at']),field_issue_mask=0,published_at=None,available_at=None,
            **f,**{k+'_purpose_quality_ready':True for k in f},**{k+'_domain_ready':True for k in f}))
    return out
def normalized(rows, calendar=cal):
    return bridge.cache_rows(rows,native,(calendar[0]['date'],calendar[-1]['date']),api,origin=api.origin)
def tick(i):
    s=cal[i]
    return dict(observation_session=s['date'],quote_ready_at=s['ready_at'],qualification_asof_at=s['ready_at'],
                score_at=(a.instant(s['ready_at'])+timedelta(seconds=1)).isoformat())
apps=[tick(i) for i in (2,54,83)]
e=a.Boundary(api.origin,native,1,cal[0]['date'],cal[-1]['date'],a.ART_BOUND,'ARTIFICIAL:leftEdge',None,None,None)
prov=dict(origin=api.origin,snapshot='B54_FIXTURE_C129',calendar_id='B54_FIXTURE_C129',
          base_supply_sha='1'*64,open_projection_sha='2'*64)
checks=[]
def ck(name,result):
    assert result,name
    checks.append(name)
def reject(name,fn):
    try:fn()
    except ValueError:checks.append(name)
    else:raise AssertionError(name)
def answer(rows,sc=apps,scope=e,stc=None,calendar=cal):
    obs,op=normalized(rows,calendar)
    return a.run(api,scope,calendar,obs,op,prov,sc,rids,stc_profile=stc)
rows=fixture()
out=answer(rows)
ck('77_sources_107_components_321keys',len(rids)==77 and len(out)==321
   and len({(r['period_id'],r['source_id'],r['component_id']) for r in out})==321)
early=[r for r in out if r['period_id']==apps[0]['observation_session']]
ck('no_first_observed_by_cutoff_cannot_leak_future_anchor',
   all(r['observation_anchor'] is None and r['raw'] is None for r in early)
   and all(r['status']=='SOURCE_NULL' for r in early if r['source_id']!=a.STC))
ck('STC_opt_in_off_preserves_held_rows',all(r['status']=='HELD' and r['reason_codes']==['STC_NATIVE_START_PROFILE_NOT_SELECTED']
   for r in out if r['source_id']==a.STC))
for i in (1,2):
    day=apps[i]['observation_session']
    seq=[s for s in cal if rows[0]['date'].isoformat()<=s['date']<=day]
    refs=oracle.reference(rows,seq,a.instant(apps[i]['score_at']))
    vals={r['source_id']:r for r in out if r['period_id']==day and r['source_id'] in refs['expected']}
    ck('independent_same_start_EMA_RSI_'+day,all(
       r['status']==refs['state'] and abs(r['raw']-oracle.as_float(refs['expected'][k]))<=1e-10 and
       r['seed_identity']['seed_date']==rows[0]['date'].isoformat() and r['prefix_bars']==len(seq)
       for k,r in vals.items()))
    ck('initial_all_up_RSI100_'+day,vals['TALIB::RSI']['raw']==100)
def witness(records,sid,when):
    return next(r for r in records if r['period_id']==when and r['source_id']==sid)
when=apps[-1]['observation_session']
stc=witness(answer(fixture(True),[apps[-1]],stc=a.STC_PROFILE),a.STC,when)
ck('finite_opt_in_constant_STC_with_certificate',stc['status']=='FINITE' and stc['raw']==0
   and stc['certificate'] is not None and stc['recursive_profile']==a.STC_PROFILE)
for kind,tweak,status in (
    ('zero_opening_close',lambda r:r|{'close':0.,'close_domain_ready':False},'SOURCE_NULL'),
    ('unverifiable_opening_clock',lambda r:r|{'assumed_available_at':None},'HELD'),
    ('late_opening_clock',lambda r:r|{'assumed_available_at':a.instant(apps[-1]['score_at'])+timedelta(seconds=1)},'HELD')):
    altered=[tweak(rows[0]),*rows[1:]]
    v=witness(answer(altered,[apps[-1]]),'TALIB::EMA',when)
    ck(kind+'_no_restart',v['status']==status and v['raw'] is None
       and v['seed_identity']['seed_date']==rows[0]['date'].isoformat())
missing=[r for j,r in enumerate(rows) if j!=20]
ck('interior_gap_no_restart',witness(answer(missing,[apps[-1]]),'TALIB::EMA',when)['reason_codes']
   ==['KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET'])
unproved=answer(rows,[apps[-1]],scope=replace(e,status=a.UNKNOWN))
ck('unverified_left_edge_held_all107',len(unproved)==107 and all(r['status']=='HELD' for r in unproved))
before=[r for r in out if r['period_id']==apps[1]['observation_session']]
def stable(rr):
    return [(r['source_id'],r['component_id'],r['raw'],r['status'],r['reason_codes'],r['dependency_locators'],
             r['latest_input_available_at']) for r in rr]
end=apps[1]['observation_session']
trunc=[r for r in rows if str(r['date'])<=end]
cc=[r for r in cal if r['date']<=end]
ck('single_endpoint_physical_truncation_equal',stable(answer(trunc,[apps[1]],replace(e,coverage_end=end),
 calendar=cc))==stable(before))
reject('never_relabel_artificial_as_real',lambda:answer(rows,[apps[-1]],replace(e,origin='REAL',status=a.REAL_BOUND)))
reject('native_namespace_2_cannot_enter_base_checkpoint',lambda:answer(rows,[apps[-1]],replace(e,namespace=2)))
reject('wrong_separate_STC_profile',lambda:answer(rows,[apps[-1]],stc='OTHER'))
ck('all_actual_release_clocks_null_and_origin_preserved',all(r['actual_available_at'] is r['actual_published_at'] is None
 and r['origin']==api.origin and r['seed_boundary_is_ipo'] is False for r in out))
from types import SimpleNamespace
from unittest.mock import patch

def reason(fn,expect):
    try:fn()
    except ValueError as exc:return str(exc)==expect
    return False
rshape=SimpleNamespace(origin='REAL')
rprov={'origin':'REAL'}
rdays=[dict(date='1997-12-31',close_at='1997-12-31T21:00:00+00:00',ready_at='1998-01-02T21:00:00+00:00')]
rb=a.Boundary('REAL',native,1,'1997-12-31','1997-12-31',a.REAL_BOUND,'C127_OWNED_CHECKPOINT:PUBLIC_SCHEMA_ONLY',
              '1'*64,'2'*64,'3'*64)
ck('real_boundary_schema_call_without_real_data',a.boundary_anchor(rshape,rb,rdays,{},rprov) is None)
ck('real_missing_checkpoint_pin_rejected_at_intended_layer',reason(lambda:a.boundary_anchor(
    rshape,replace(rb,checkpoint_sha256=None),rdays,{},rprov),'B57_CHECKPOINT_AND_SCOPE_PINS_REQUIRED'))
ck('aware_clock_required',reason(lambda:a.instant('2020-01-02T21:00:00'),'AWARE_MODEL_CLOCK'))
ck('wrong_score_plus_one_fails',reason(lambda:answer(rows,[apps[-1]|{'score_at':cal[83]['ready_at']}]),'ADOPTED_CLOCK'))
ck('exact_STC_256_certificate_and_separate_bound_digest',
   stc['certificate']['enclosure']['scale_power2']==256 and bool(stc['certificate_binding_sha256'])
   and stc['seed_identity_sha256']==api.mod.digest(stc['seed_identity']))
ck('outputs_hold_boundary_without_relabeling_frozen_seed',all(
   r['candidate_boundary']['origin']==api.origin and r['candidate_boundary']['status']==e.status
   and r['candidate_boundary_sha256']==api.mod.digest(r['candidate_boundary']) for r in out))
old=api.engine.recursive.evaluate
def drop_seed(*args,**kw):
    ans=old(*args,**kw)
    for row in ans:row['seed_identity']=None
    return ans
with patch.object(api.engine.recursive,'evaluate',drop_seed):
    ck('evaluated_row_with_missing_seed_identity_refused',reason(
       lambda:answer(rows,[apps[-1]]),'EARLIEST_PREFIX_IDENTITY_WITHOUT_RESET'))
report=dict(status='C131_PUBLIC_ARTIFICIAL_NATIVE_FIRST_PASS',checks=checks,pid=os.getpid(),fixed_reference_unchanged=True,
 artificial_keys=len(out),real_checkpoint_reads=0,real_price_reads=0,effects=False)
(H/'artificial_report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(f'C131_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} keys={len(out)}',flush=True)
