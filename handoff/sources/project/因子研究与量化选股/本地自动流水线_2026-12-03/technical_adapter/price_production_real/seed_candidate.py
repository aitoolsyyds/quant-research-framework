"""Public 2010 proof for the separately named C131 native-start candidate."""
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from hashlib import sha256
import json
import math
import os
from pathlib import Path

from annual import BASE, HERE, NUM, module, need, pin

SOURCE=NUM/'C_技术77原生起点出处绑定修复_v131/adapter.py'
SOURCE_SHA='bf72ffa30d27d2c084d4e23297a635efd56fc1472c31f80af2f28b80effcf187'
NATIVE=700035
DAYS=('2009-12-31','2010-01-04','2010-01-05')


def fixture(origin, *, constant=False, gap=None):
    d=date(2009,8,3)
    end=date(2010,1,8)
    sessions=[]
    while d<=end:
        if d.weekday()<5 and d!=date(2010,1,1):
            sessions.append(d)
        d+=timedelta(days=1)
    def close(x):return datetime(x.year,x.month,x.day,21,tzinfo=timezone.utc)
    raw,cal=[],[]
    for i,(cd,nxt) in enumerate(zip(sessions,sessions[1:])):
        cal.append(dict(date=str(cd),close_at=close(cd).isoformat(),ready_at=close(nxt).isoformat()))
        if i<2 or str(cd)==gap:
            continue
        price=100.0 if constant else 100.+i/4
        f=dict(open=price,close=price,high=price+1,low=price-1,closeadj=price,closeunadj=price,volume=1000.)
        raw.append(dict(native_security_id=NATIVE,date=cd,source_namespace_id=1,source_row_id=i,
            original_row_group=0,original_row_offset=i,field_issue_mask=0,assumed_available_at=close(nxt),
            published_at=None,available_at=None,**f,**{k+'_purpose_quality_ready':True for k in f},
            **{k+'_domain_ready':True for k in f}))
    c={x['date']:x['ready_at'] for x in cal}
    apps=[dict(observation_session=d,quote_ready_at=c[d],qualification_asof_at=c[d],
               score_at=(datetime.fromisoformat(c[d])+timedelta(seconds=1)).isoformat()) for d in DAYS]
    provenance=dict(origin=origin,snapshot='B54_FIXTURE_C131_2010_PUBLIC',calendar_id='B54_FIXTURE_C131_CAL',
                    open_projection_sha='0'*64,base_supply_sha='1'*64)
    return raw,cal,apps,provenance


def literal(rows,end):
    seq=[Fraction.from_float(x['close']) for x in rows if str(x['date'])<=end]
    ema=sum(seq[:30],Fraction())/30
    for x in seq[30:]:
        ema+=Fraction(2,31)*(x-ema)
    return float(ema)


def main():
    source=pin(SOURCE)
    need(source['sha256']==SOURCE_SHA,'C131_VERSION')
    candidate=module(source,'_early_native_candidate_c131')
    b=module(pin(BASE),'_early_native_frozen_batch')
    rt=b.runtime(artificial=True)
    core,_,api,bridge,_,_=rt
    registered=[s for s in api.engine.sources if s in api.engine.seeds]
    states=[]

    def answer(raw,cal,ap,prov,last,*,state=None,stc=None):
        section=[x for x in cal if x['date']<=last]
        inputs=[r for r in raw if str(r['date'])<=last]
        obs,opens=bridge.cache_rows(inputs,NATIVE,(section[0]['date'],section[-1]['date']),api,origin=api.origin)
        boundary=candidate.Boundary(api.origin,NATIVE,1,section[0]['date'],section[-1]['date'],
              state or candidate.ART_BOUND,'ARTIFICIAL:EARLY_2010_OBSERVED_PREFIX',None,None,None)
        return candidate.run(api,boundary,section,obs,opens,prov,ap,registered,stc_profile=stc)

    raw,cal,apps,prov=fixture(api.origin)
    rows=answer(raw,cal,apps,prov,DAYS[-1])
    split=answer(raw,cal,apps[:1],prov,DAYS[0])+answer(raw,cal,apps[1:],prov,DAYS[-1])
    fields=('period_id','source_id','component_id','status','reason_codes','raw','seed_identity','prefix_bars',
            'dependency_locators','observation_anchor','latest_input_available_at','signal_available_at',
            'seed_boundary_is_ipo','production_profile','recursive_profile')
    identity=lambda seq:[{k:x.get(k) for k in fields} for x in seq]
    need(len(rows)==321 and core.wire(identity(rows))==core.wire(identity(split)),
         'NATIVE_START_SPLIT_OR_WHOLE_2010')
    ix={(r['period_id'],r['source_id']):r for r in rows}
    for d in DAYS:
        for name,value in [('TALIB::EMA',literal(raw,d)),('TALIB::RSI',100.)]:
            real=ix[d,name]
            need(real['status']=='FINITE' and real['observation_anchor']==str(raw[0]['date']) and
                 real['seed_boundary_is_ipo'] is False and math.isclose(real['raw'],value,rel_tol=1e-12,abs_tol=1e-12),
                 'EARLY_INDEPENDENT_SEED_LITERAL')
        need(ix[d,candidate.STC]['raw'] is None and ix[d,candidate.STC]['status']=='HELD' and
             ix[d,candidate.STC]['reason_codes']==['STC_NATIVE_START_PROFILE_NOT_SELECTED'],'STC_OPT_IN_ONLY')
    bad,cal,apps,prov=fixture(api.origin,gap='2009-11-03')
    result=answer(bad,cal,apps[-1:],prov,DAYS[-1])
    e=[r for r in result if r['source_id'] in ('TALIB::EMA','TALIB::RSI')]
    need(len(e)==2 and all(r['raw'] is None and 'KNOWN_MISSING_REQUIRED_PREFIX_NO_RESET' in r['reason_codes']
                          for r in e),'OBSERVED_NATIVE_GAP_DOES_NOT_RESTART')
    blocked=answer(raw,cal,apps[-1:],prov,DAYS[-1],state=candidate.UNKNOWN)
    need(all(r['status']=='HELD' and r['raw'] is None for r in blocked),'UNKNOWN_LEFT_BOUNDARY_DOES_NOT_COMPUTE')
    flat,cal,apps,prov=fixture(api.origin,constant=True)
    complete=answer(flat,cal,apps[-1:],prov,DAYS[-1],stc=candidate.STC_PROFILE)
    stc=next(x for x in complete if x['source_id']==candidate.STC)
    need(stc['status']=='FINITE' and stc['raw']==0 and
         stc['certificate']['enclosure']['scale_power2']==256 and
         stc['certificate']['export_certificate']['raw']==0,'STC_EXACT_CONSTANT_CERT')
    proof=dict(status='PUBLIC_EARLY_NATIVE_START_CANDIDATE_ONLY',native_pid=os.getpid(),scope='synthetic 2009/2010 only',
         profiles=[candidate.PROFILE,candidate.STC_PROFILE],split_exact_result_keys=321,independent_literals=6,
         suppressed_stc_cases=3,internal_gap_cases=2,unknown_left_held=107,finite_stc_cert_cases=1,
         provenance_scope_hashes_kept_separate=True,source=source,real_inputs=0,effects=False)
    with (HERE/'seed_candidate_result.json').open('x') as f:json.dump(proof,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps(proof,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
