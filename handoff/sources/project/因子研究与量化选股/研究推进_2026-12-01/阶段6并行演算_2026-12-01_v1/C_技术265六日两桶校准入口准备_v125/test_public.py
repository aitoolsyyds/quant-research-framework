import json
import hashlib
from datetime import date,datetime,timedelta,timezone
from pathlib import Path
import os
from fractions import Fraction
from collections import Counter

import calibrate as c

plan=json.loads((c.HERE/'readset.json').read_bytes())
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
out=dict(status='C125_PUBLIC_ARTIFICIAL_PASS',pid=os.getpid(),checks=checks,keys=len(answer),
         synthetic_encoded_bytes=len(blob),states=Counter(x['status'] for x in answer),
         peak_rss=c.peak_rss(),real_quote_body_reads=0,effects=False)
(c.HERE/'artificial_result.json').write_text(json.dumps(out,indent=2,ensure_ascii=False)+'\n')
print(f'C125_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} keys={len(answer)}',flush=True)
