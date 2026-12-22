"""Exercise every historical route before permitting the one-pass prepared read."""
import json
import os
from calendar import monthrange
from collections import Counter
from datetime import date,timedelta

import historical as H

auth,sample,cards,parts,pins,targets,flow_specs=H.scope()
mods=H.modules()
P,T,Flow,Stat,Mixed,_=mods
ann=Mixed.O
sid='SHARADAR:910001'
first=date(1997,1,1)
days=[first+timedelta(days=i) for i in range(5300)]
calendar=[(d.isoformat(),d.isoformat()+'T21:00:00+00:00') for d in days if d.weekday()<5]
ref=T.Reference(dict(calendar=calendar,notices=[]))
osref=ann.Reference(dict(calendar=calendar,notices=[]))
score=T.instant(auth['decision_at'])
period=auth['period']
checks=[]
def ck(name,cond):
    assert cond,name
    checks.append(name)

def report(ordinal,dim,year,month,filing=None,sales=None,**deltas):
    rp=date(year,month,monthrange(year,month)[1])
    day=filing or rp+timedelta(days=38)
    f=dict(ticker='ART',dimension=dim,date=day.isoformat(),reportperiod=rp.isoformat(),
           fiscalperiod=f'{year}-FY' if dim=='ARY' else f'{year}-Q{month//3}',
           public_date=day.isoformat(),revision_state='AR',history_use_restriction=0,row_issue_mask=0,
           native_security_id=910001,native_key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
           source_row_group=0,source_row_offset=ordinal)
    f[P.ORD]=ordinal
    values={field:50+i*2+(year-1997)**2+month for i,field in enumerate(P.ALL_MONEY)}
    values.update(assets=1500+(year-1997)**2*3+month,assetsc=600,liabilitiesc=65,revenue=2300+(year-1997)**2*2+month,
                  ncfdiv=-20,cor=500,rnd=11,payables=120,gp=1300)
    if sales is not None:
        values['revenue']=sales
    values.update(deltas)
    f.update({k:str(v) if v is not None else None for k,v in values.items()})
    q={k:0 for role in (*P.BASE,*P.ALL_MONEY) for k in (role,'domain__'+role)}
    q[P.ORD]=ordinal
    for k,v in values.items():
        if v is None:
            q[k]=1
    e=dict(decoded_native_id=sid, source_key_context_equal=True,
           source_key_locator={'part_id':'ARTIFICIAL',**dict(zip(P.KEYS,(f[k] for k in P.BASE[:4]),strict=True))},
           candidate_native_states=[dict(requested_native_id=sid,snapshot_currency='USD',relation_state=T.DIRECT,current_snapshot_ticker_match=True)],
           availability_model_status=T.MODEL,research_assumed_available_at=T.iso(ref.following(day)),
           actual_available_at=None,actual_published_at=None)
    e[P.ORD]=ordinal
    return dict(fact=f,quality=q,evidence=e)

past=[]
for y in range(1998,2010):
    past.append(report(len(past)+1,'ARY',y,12))
    for mo in (3,6,9,12):
        past.append(report(len(past)+1,'ARQ',y,mo))
amendment=report(901,'ARQ',2009,9,date(2010,2,12),sales=3500)
future_notice=dict(snapshot_notice_native_id=sid,source_csv_record_number=1041,source_fields={'filing_date':'2010-02-15'})

def outputs(rows,reference=ref,osap=osref,pm=period,cut=score):
    engine=H.AtDate(mods,cards,flow_specs)
    ctx=engine.context(sid,pm,cut,rows,reference,osap)
    return {c['source_id']:engine.answer(ctx,c) for c in cards},ctx

base,base_ctx=outputs(past)
extra,extra_ctx=outputs(past+[amendment])
ck('all_162_unique_before_public_prepare',len(base)==162)
ck('five_exact_group_counts',Counter(c['group'] for c in cards)==H.GROUP_COUNTS)
ck('all_162_exclude_future_amendment_and_match_record_removal',base==extra and extra_ctx['later_version_count']==base_ctx['later_version_count']+1)
assert Counter(x['state'] for x in base.values())['FINITE']>100
ck('frozen_wire_mappings_and_decimal_reference_separate',sum(x['raw_kind']=='decimal100_reference' for x in base.values())==2
   and all(x['producer_wire_kind']=='rational_exact' for x in base.values()))
ck('native_operating_route_empty_parameters',all(base[s]['parameters']=={} for s in json.loads(H.OVERLAY.read_bytes())['changes_by_source']))
ck('no_future_required_clock',all(not x['latest_input_available_at'] or
   T.instant(x['latest_input_available_at'])<=score for x in base.values() if x['state']=='FINITE'))
ck('no_false_actual_publication',all(x['actual_available_at'] is x['actual_published_at'] is None for x in base.values()))

engine=H.AtDate(mods,cards,flow_specs)
early=engine.context(sid,period,score,past+[amendment],ref,osref)
later=T.instant('2010-03-01T21:00:01+00:00')
later_ctx=engine.context(sid,'201002',later,past+[amendment],ref,osref)
ck('cached_views_include_explicit_score',early is not later_ctx and (sid,period,score) in engine.cross_views
   and (sid,'201002',later) in engine.cross_views)
ck('different_cutoff_scopes_change_vintage_visibility',later_ctx['visible_count']>early['visible_count'])
try:
    engine.context(sid,period,later,past,ref,osref)
except ValueError as exc:
    ck('invalid_elapsed_score_same_month_rejected',str(exc)=='EXACT_NEXT_XNAS_SCORE_CLOCK')
else:
    raise AssertionError('unexpected score allowed')
late_refs=dict(calendar=calendar,notices=[future_notice])
noticed,_=outputs(past,T.Reference(late_refs),ann.Reference(late_refs))
ck('future_nonreliance_not_backfilled',noticed==base)
visible_refs=dict(calendar=calendar,notices=[future_notice|{'source_fields':{'filing_date':'2009-12-18'}}])
with_notice,_=outputs(past,T.Reference(visible_refs),ann.Reference(visible_refs))
ck('visible_nonreliance_is_used_not_ignored',any(x['state']=='HELD' and any(
   'NONRELIANCE' in leaf.get('selection_reason','') and 'D55:NOTICE:1041' in leaf.get('notice_locators',[])
   for leaf in x['used']) for x in with_notice.values()))
missing=next(r for r in past if r['fact']['reportperiod']=='2009-06-30' and r['fact']['dimension']=='ARQ')
ttm=report(902,'ART',2009,6)
absent,_=outputs([r for r in past if r is not missing])
substituted,_=outputs([r for r in past if r is not missing]+[ttm])
name='JKP-EXT251:ebit_at'
ck('ttm_cannot_replace_missing_quarter',absent[name]==substituted[name] and
   absent[name]['branch_details']['ARQ']['state']=='HELD')
early_only=[r for r in past if r['fact']['reportperiod']>='2008-01-01']
thin,_=outputs(early_only)
ck('early_history_does_not_pad_60_months',thin['JKP-EXT251:gmar_ch5']['state']=='HELD' and '60' in thin['JKP-EXT251:gmar_ch5']['reason'])
same_day=next(r for r in past if r['fact']['reportperiod']=='2008-12-31' and r['fact']['dimension']=='ARQ')
ck('same_period_annual_and_quarter_not_normalized_away',
   all(T.month(date(2008,12,31)) in early['jkp_axes'][k] for k in ('ARY','ARQ')))
ck('source_immutable_lookup_keys',len(pins)==709 and len(targets)==18)
report_summary=dict(status='C109_2010_CROSSDATE_ARTIFICIAL_PASS',checks=checks,source_cases=len(base),
                    case_states=Counter(r['state'] for r in base.values()),prepared_body_opens=0,pid=os.getpid())
H.write(H.H/'artificial_result.json',report_summary)
print(f'C109_PUBLIC_PASS pid={os.getpid()} checks={len(checks)} source_cases=162 states={dict(report_summary["case_states"])}',flush=True)
