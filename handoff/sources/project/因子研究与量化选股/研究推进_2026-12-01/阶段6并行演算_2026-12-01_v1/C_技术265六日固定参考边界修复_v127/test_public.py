import json
import hashlib
from datetime import date,datetime,timedelta,timezone
from pathlib import Path
import os
from fractions import Fraction
from collections import Counter

import calibrate as c

plan=json.loads((c.C125/'readset.json').read_bytes())
b=c.frozen_module(plan['upstream_code']['b56'],'_c125_public_b56')
bridge=c.frozen_module(plan['upstream_code']['bridge'],'_c125_public_bridge')
oracle=c.frozen_module(plan['upstream_code']['oracle'],'_c125_public_oracle')
checkpoint=c.frozen_module(plan['upstream_code']['checkpoint'],'_c125_public_checkpoint')
api=b.NativeAPI(b.FIXTURE)
cal=[]
day=date(1997,12,31)
tail=date(2018,5,1)
all_days=[]
while day<=tail:
    if day.weekday()<5:
        all_days.append(day)
    day+=timedelta(days=1)
for day,d_next in zip(all_days,all_days[1:]):
    convert=lambda d:datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc)+timedelta(hours=21)
    cal.append(dict(date=str(day),close_at=convert(day).isoformat(),ready_at=convert(d_next).isoformat()))
days=['2010-01-29','2017-12-29','2018-03-01','2018-03-05']
tm={r['date']:r for r in cal}
appointments={s:dict(quote_ready_at=tm[s]['ready_at'],qualification_asof_at=tm[s]['ready_at'],
    score_at=(c.ss(tm[s]['ready_at'])+timedelta(seconds=1)).isoformat()) for s in days}
n=700035
raw=[]
closes={}
for i,row in enumerate(cal):
    d=date.fromisoformat(row['date'])
    if (date(2009,9,1)<=d<=date(2010,1,29) or date(2017,2,1)<=d<=date(2018,4,2)):
        price=float(i+80)/4
        closes[str(d)]=Fraction.from_float(price)
        fields=dict(open=price+.2,high=price+1,low=price-1,close=price,closeadj=price,closeunadj=price,volume=1000.)
        raw.append(dict(native_security_id=n,date=d,source_namespace_id=1,source_row_id=i,
            original_row_group=0,original_row_offset=i,field_issue_mask=0,assumed_available_at=c.ss(row['ready_at']),
            published_at=None,available_at=None,**fields,
            **{k+'_purpose_quality_ready':True for k in fields},**{k+'_domain_ready':True for k in fields}))
obs,op=bridge.cache_rows(raw,n,(cal[0]['date'],cal[-1]['date']),api,origin=api.origin)
prov=dict(origin=api.origin,snapshot='B54_FIXTURE_C125',calendar_id='B54_FIXTURE_C125_CAL',
          open_projection_sha='0'*64,base_supply_sha='1'*64)
sources=[r['source_id'] for r in plan['sources']]
checks=[]

def check(label,yes):
    assert yes,label
    checks.append(label)


def stable(rows):
    names=('raw','status','reason_codes','dependency_locators','latest_input_available_at','scalar_kind',
           'source_id','source_version','route_id','component_id','period_id','signal_available_at','unit')
    return [{k:r.get(k) for k in names} for r in rows]

check('162108_frozen_actual_axes_no_quote_payload',
      [x['keys'] for x in plan['expected_bucket_bounds']]==[91008,71100]
      and sum(len(x['parts']) for x in plan['expected_bucket_bounds'])==22)
answer=c.calculate(api,n,days,cal,appointments,obs,op,prov,sources)
check('four_dates_265_sources_1264_complete_keys',len(answer)==1264 and len({x['source_id'] for x in answer})==265)
c.validate_rows(answer,plan,{})
check('frozen_versions_parameters_and_types_full_grid',True)
lookup={(x['period_id'],x['source_id'],x['component_id']):x for x in answer}
check('all_2010_fixed_76_routes_preseed_not_recomputed',
      sum(r['period_id']==days[0] and r['reason_codes']==['BEFORE_REGISTERED_SEED'] for r in answer)==106)
check('STC_seed_1997_no_reset_missing_prefix',lookup[days[0],'TALIB::STC','outReal']['seed_identity']['seed_date']=='1997-12-31'
     and lookup[days[-1],'TALIB::STC','outReal']['status']=='SOURCE_NULL')
for s in days:
    seen=[x['date'] for x in cal if x['date']<=s][-30:]
    exact=sum((closes[x] for x in seen),Fraction())/30
    row=lookup[s,'TALIB::SMA','outReal']
    check('independent_SMA30_'+s,abs(row['raw']-float(exact))<1e-10)
for s in days[-2:]:
    seq=[closes[x['date']] for x in cal if c.SEED<=x['date']<=s]
    ema=sum(seq[:30],Fraction())/30
    for v in seq[30:]:ema+=Fraction(2,31)*(v-ema)
    check('independent_ema_'+s,abs(lookup[s,'TALIB::EMA','outReal']['raw']-float(ema))<1e-10)
    check('literal_RSI_initial_all_gains_'+s,lookup[s,'TALIB::RSI','outReal']['raw']==100)
sub=['TALIB::SMA','TALIB::EMA','TALIB::RSI','TALIB::STC']
whole=c.calculate(api,n,days,cal,appointments,obs,op,prov,sub)
replayed=[]
for era in (days[:2],days[2:]):
    stop=date.fromisoformat(era[-1])
    smaller={k:r for k,r in obs.items() if k<=stop}
    narrow={k:r for k,r in op.items() if k[1]<=stop}
    native_obs=json.loads(json.dumps({str(k):r for k,r in smaller.items()}))
    rebuilt={date.fromisoformat(t):v for t,v in native_obs.items()}
    replayed+=c.calculate(api,n,era,[x for x in cal if x['date']<=str(stop)],appointments,rebuilt,narrow,prov,sub)
check('truncated_future_and_cross_year_checkpoint_replay',stable(replayed)==stable(whole))
checkpoint_root=c.HERE/'artificial_checkpoint'
checkpoint_root.mkdir()
binding={'fixture':'C125 fixed synthetic input', 'native':n}
checkpoint.save(checkpoint_root,{n:raw},binding)
recovery,_=checkpoint.load(checkpoint_root,binding)
ro,rop=bridge.cache_rows(recovery[n],n,(cal[0]['date'],cal[-1]['date']),api,origin=api.origin)
check('existing_C94_owned_checkpoint_recovery_roundtrip',
      stable(c.calculate(api,n,days,cal,appointments,ro,rop,prov,sub))==stable(whole))
try:
    checkpoint.load(checkpoint_root,{'fixture':'wrong'})
except ValueError:
    check('wrong_checkpoint_binding_rejected',True)
else:
    raise AssertionError('wrong checkpoint accepted')

gap=date.fromisoformat('2018-01-11')
missing=c.calculate(api,n,[days[-1]],cal,appointments,{k:r for k,r in obs.items() if k!=gap},
           {k:r for k,r in op.items() if k[1]!=gap},prov,['TALIB::EMA','TALIB::RSI'])
check('internal_missing_gap_does_not_restart',all(r['raw'] is None and r['status']=='SOURCE_NULL' and
      'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in r['reason_codes'] for r in missing))
blob,sha=c.encode_rows(answer)
restored=list(c.decode_rows(blob))
check('all_1264_codec_rows_canonical_with_ordered_leaves',
      c.wire(restored)==c.wire(answer) and sha==hashlib.sha256(b''.join(c.wire(r)+b'\n' for r in answer)).hexdigest())
fixture=[dict(raw=-0.0,extra=None,dependency_locators=['a','b','a','b','b']),dict(raw=0,dependency_locators=[])]
check('signed_zero_and_repeat_locator_intact',c.wire(list(c.decode_rows(c.encode_rows(fixture)[0])))==c.wire(fixture))

# Every endpoint is compared against its own physically truncated context.
for when in (days[0],days[2]):
    cutoff_date=date.fromisoformat(when)
    only=c.calculate(api,n,[when],[x for x in cal if x['date']<=when],appointments,
             {d:r for d,r in obs.items() if d<=cutoff_date},{k:v for k,v in op.items() if k[1]<=cutoff_date},prov,sub)
    check('individual_endpoint_truncation_'+when,stable(only)==stable([r for r in whole if r['period_id']==when]))
poison_date=date(2018,3,2)
def poison(o,d):
    return o|{d:o[d]|{'values':o[d]['values']|{'close':1e9}}}
later_poison=c.calculate(api,n,days[-2:],cal,appointments,poison(obs,poison_date),op,prov,sub)
check('future_poison_in_same_era_cannot_enter_earlier_row',
      stable([x for x in later_poison if x['period_id']==days[2]])==
      stable([x for x in whole if x['period_id']==days[2]]))
check('future_poison_can_affect_later_endpoint',any(r['source_id']=='TALIB::SMA' and r['period_id']==days[-1] and
    r['raw']!=lookup[days[-1],'TALIB::SMA','outReal']['raw'] for r in later_poison))
late_day=date(2018,2,27)
late=obs|{late_day:obs[late_day]|{'assumed_available_at':'2018-03-02T23:00:00+00:00'}}
late_result=c.calculate(api,n,days[-2:],cal,appointments,late,op,prov,sub[:3])
check('same_input_late_early_held_later_finite',
      all(r['status']==('HELD' if r['period_id']==days[2] else 'FINITE') for r in late_result))
oracle_case=plan|{'proposed_anchor_selection':{'synthetic':[[n%64,n]]}}
try:
    tmp_mismatch=c.independent(oracle_case,n,[days[-1]],raw,cal,appointments,oracle)
    c.validate_rows([r for r in answer if r['period_id']==days[-1]],plan,tmp_mismatch)
except ValueError:
    # Synthetic native ID modulo must match the predeclared sample selector explicitly.
    raise
check('prespecified_literal_kernel_check_runs',len(tmp_mismatch[days[-1]])==3)

route=['FORMULAIC101:024']
target=days[-1]
i=next(j for j,v in enumerate(cal) if v['date']==target)
older=date.fromisoformat(cal[i-200]['date'])
edge=date.fromisoformat(cal[i-199]['date'])
take=lambda oo,pp: c.calculate(api,n,[target],cal,appointments,oo,pp,prov,route)[0]
baseline=take(obs,op)
check('finite_201st_session_does_not_affect_200_container',stable([take(poison(obs,older),op)])==stable([baseline]))
edge_missing=take({d:r for d,r in obs.items() if d!=edge},{k:r for k,r in op.items() if k[1]!=edge})
check('required_200th_session_missing_has_no_finite_value',
      baseline['status']=='FINITE' and edge_missing['status'] in ('SOURCE_NULL','HELD'))

# Independent exact STC constant-input certificate at the fixed 1997 start.
when='1998-04-21'
constants={}
constant_opens={}
for i,slot in enumerate(cal):
    t=slot['date']
    if t>when:break
    dt=date.fromisoformat(t)
    r=dict(next(iter(obs.values())),date=t,locator=f'SYNTHETIC_A61:P:1:{i}:{800000+i}',
           assumed_available_at=slot['ready_at'],values={f:100.0 for f in ('high','low','close','closeadj','closeunadj','volume')})
    constants[dt]=r
    constant_opens[n,dt,800000+i]=100.
ap={when:dict(quote_ready_at=tm[when]['ready_at'],qualification_asof_at=tm[when]['ready_at'],
              score_at=(c.ss(tm[when]['ready_at'])+timedelta(seconds=1)).isoformat())}
stc=c.calculate(api,n,[when],cal,ap,constants,constant_opens,prov,['TALIB::STC'])[0]
check('fixed_1997_STC_finite_constant_and_certificate',
      stc['raw']==0 and stc['status']=='FINITE' and stc['certificate'] is not None)
for pack in (dict(codec='other',atoms=[],rows=[]),
             dict(codec='C125_ORDERED_ATOM_RUNS_V1',atoms=['a'],rows=[{'dependency_locators':[[0,2]]}])):
    try:list(c.decode_rows(__import__('gzip').compress(c.wire(pack))))
    except ValueError: pass
    else:raise AssertionError('invalid codec was accepted')
check('codec_version_and_run_bounds_negative',True)

import tempfile
from unittest.mock import patch
with tempfile.TemporaryDirectory(dir=c.HERE) as scratch:
    prefix=Path(scratch)
    ready=prefix/'READY.json'
    direct=Path.open
    class Interrupted:
        def __init__(self,path,args,kwargs):self.f=direct(path,*args,**kwargs)
        def __enter__(self):return self
        def __exit__(self,*_):self.f.close()
        def write(self,data):self.f.write(data[:5]);raise OSError('interrupted-write')
    def open_interrupt(path,*a,**kw):
        return Interrupted(path,a,kw) if path==ready.with_name('READY.json.pending') else direct(path,*a,**kw)
    with patch.object(Path,'open',open_interrupt):
        try:c.put(ready,b'{"artificial":true}')
        except OSError:pass
        else:raise AssertionError('interrupted publication unexpectedly passed')
    check('interrupted_publication_only_leaves_pending',
          not ready.exists() and ready.with_name('READY.json.pending').read_bytes()==b'{"art')
    def bad_setup():raise ValueError('artificial-import-failure')
    try:c.run_with_receipt(prefix,bad_setup,[],[])
    except ValueError as e:check('bootstrap_failure_receipt_preserves_actual_error',
        str(e)=='artificial-import-failure' and 'artificial-import-failure' in (prefix/'FAILURE.json').read_text())
    else:raise AssertionError('bootstrap failure did not propagate')
    caps=dict(combined_outputs_bytes=1,output_bytes_per_bucket=1,disk_reserve_bytes=0)
    try:c.room(prefix,None,caps,1)
    except ValueError:check('aggregate_capacity_check_rejects_prior_output_plus_pending',True)
    else:raise AssertionError('aggregate capacity overrun admitted')

out=dict(status='C127_PUBLIC_ARTIFICIAL_PASS',pid=os.getpid(),checks=checks,keys=len(answer),
         synthetic_encoded_bytes=len(blob),states=Counter(x['status'] for x in answer),
         peak_rss=c.peak_rss(),real_quote_body_reads=0,effects=False)
(c.HERE/'artificial_result.json').write_text(json.dumps(out,indent=2,ensure_ascii=False)+'\n')
print(f'C127_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} keys={len(answer)}',flush=True)
