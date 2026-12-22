"""Literal artificial expectations and readset preflight before prepared input is opened."""
import gzip
import io
import json
import os
import sys
from collections import Counter
from datetime import date, timedelta
from fractions import Fraction as F
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from prepare import AUTH_SHA,HERE,ORD,Reader,dump,pin,picks,plan_and_pins,require,rss
from oracle import (ASSET,BOUND,DIRECT,KNOWN,MODEL,NULL,Field,Reference,bind,catalog,chosen,
                    evaluate,instant,month,month_grid)

def check(name, test, checks):
    require(test,'ARTIFICIAL:'+name)
    checks.append(name)

def run():
    a,plan,sample,targets,pins=plan_and_pins()
    fields=plan['numeric_fields']
    common=dict(port='ARTIFICIAL')
    checks=[]
    keys=[tuple(x) for x in [(s,n,sample['period']) for n in sorted(targets) for s in sample['all_28_sources']]]
    check('frozen_504_unique_keys',len(set(keys))==504,checks)
    check('ary_only_scope',all(r['dimensions']==['ARY'] and r['style'] in ('first2','annual15','annual7','annual5')
                            and set(r['effective_numeric_fields'])<=set(fields)
                            for r in plan['operator_cards']),checks)
    pmap={r['path']:r for c in plan['operator_cards'] for key in ('formula_operator_pin','formula_context_pin')
          if (r:=c.get(key))}
    for p in pmap.values():
        check('literal_formula_control:'+Path(p['path']).name,pin(p['path'])==p,checks)
    field_axis=('assets','assetsc','cashneq','cor','depamor','inventory','investmentsc','investmentsnc',
                'liabilitiesc','payables','ppnenet','receivables','revenue','rnd','sgna')
    check('exact_fifteen',set(field_axis)==set(fields) and len(fields)==15,checks)
    target=month(date(2020,12,31))
    fixture_rows=(
        (180,90,20,55,12,25,8,14,50,15,60,25,100,12,25),
        (120,60,15,40,8,20,6,9,40,12,40,20,80,6,20),
        (100,50,10,30,5,15,4,5,30,9,30,15,60,3,15),
    )
    reports={}
    signal=instant(sample['signal_at'])
    def cell(field,v,m):
        return Field(F(v) if v is not None else None,KNOWN if v is not None else NULL,
                     (dict(field=field,reportperiod=f'{m//12:04d}-{m%12+1:02d}-28',source_ordinals=[m],
                           native_assumed_available_at='2010-01-04T21:00:00+00:00',
                           model_anchor_next_session_close='2010-07-02T20:00:00+00:00'),))
    for i, amounts in enumerate(fixture_rows):
        m=target-12*(i+1)
        reports[m]={f:cell(f,v,m) for f,v in zip(field_axis,amounts,strict=True)}
    explicit={
        'AssetGrowth':F(1,2),'GPlag':F(3,8),'OPLeverage':F(4,9),'OperProfRDLagAT':F(4,15),
        'CapTurnover':F(4,5),'salecash':5,'saleinv':4,'salerec':4,'sgr':F(1,4),'quick':F(13,10),
        'ChInv':F(1,30),'DelCOA':F(1,6),'DelLTI':F(1,30),'DelSTI':F(1,75),'rd_sale':F(3,40),
        'SurpriseRD':1,'ChNCOA':F(5,24),'pchsaleinv':0,'pchgm_pchsale':F(-1,8),
        'GrSaleToGrInv':0,'GrSaleToGrReceivables':0,'GrSaleToGrOverhead':0,'GrGMToGrSales':F(-1,7),
        'currat':F(9,5),'pchcurrat':F(1,5),'depr':F(1,5),'pchdepr':0,'pchquick':F(3,10)
    }
    check('all_28_named_literal_fixtures',len(explicit)==28 and set(explicit)==
          {s.split(':')[-1] for s in sample['all_28_sources']},checks)
    def ans(name):
        return evaluate(name,reports,month_grid(reports,target),target,signal)
    for name,value in explicit.items():
        r=ans(name)
        check('literal:'+name,r['state']=='FINITE' and F(r['raw_exact'])==value and bool(r['used']),checks)
    current=reports[target-12]
    current['sgna']=cell('sgna',None,target-12)
    check('specific_source_null_zero',F(ans('OPLeverage')['raw_exact'])==F(11,36),checks)
    current['sgna']=Field(None,'HELD_UNKNOWN',current['sgna'].leaves)
    check('quality_held_is_not_zero',ans('OPLeverage')['state']=='HELD' and ans('GPlag')['state']=='FINITE',checks)
    current['inventory']=cell('inventory',0,target-12)
    check('explicit_ifdiv0_null_not_held',ans('pchsaleinv')['state']=='SOURCE_NULL' and ans('saleinv')['state']=='HELD',checks)
    r=ans('GPlag')
    check('literal_requested_field_lineage',[x['requested_field'] for x in r['used']]==['revenue','cor','assets']
          and r['used'][-1]['requested_calendar_lag']==12,checks)

    start=date(2020,1,1)
    days=[start+timedelta(days=i) for i in range(370)]
    ref=Reference(dict(calendar=[(d.isoformat(),d.isoformat()+'T21:00:00+00:00') for d in days],notices=[]))
    N='SHARADAR:101'
    notice_id='D55:NOTICE:5'
    def record(i,filing,native=101,quality=0,amount='73.000000000000000001'):
        f=dict(ticker='SYN',dimension='ARY',date=filing,reportperiod='2019-12-31',fiscalperiod='2019-FY',
               public_date=filing,revision_state='AR',history_use_restriction=0,row_issue_mask=0,
               native_security_id=native,native_key_state='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
               source_row_group=1,source_row_offset=i,assets=amount,**{ORD:i})
        q={k:0 for x in ('ticker','dimension','date','reportperiod','fiscalperiod','assets') for k in (x,'domain__'+x)}
        q.update({ORD:i,'assets':quality})
        loc=dict(k0=f['ticker'],k1=f['dimension'],k2=filing,k3=f['reportperiod'],part_id='P')
        e=dict(decoded_native_id=f'SHARADAR:{native}',source_key_context_equal=True,source_key_locator=loc,
               report_origin='ARTIFICIAL_TYPED_PREPARED_ONLY',selection_state='PRESERVED_ARY',
               qualification_asserted=False,report_catalog_complete=False,actual_available_at=None,
               actual_published_at=None,availability_model_status=MODEL,
               research_assumed_available_at=ref.following(date.fromisoformat(filing)).isoformat(),
               candidate_native_states=[dict(requested_native_id=N,current_snapshot_ticker_match=True,
                                             snapshot_currency='USD',relation_state=DIRECT)],**{ORD:i})
        return dict(fact=f,quality=q,evidence=e)
    old=record(1,'2020-04-02')
    bad=record(2,'2020-11-01',quality=5)
    other=record(3,'2020-12-01',native=102)
    attached=[v for x in (old,bad,other) for _,v in bind(x,{N},ref)]
    check('same_native_link_and_quality',attached[0].state==BOUND and attached[1].state==BOUND
          and not attached[2].linked,checks)
    early=instant('2020-11-02T20:59:59+00:00')
    late=instant('2020-11-02T21:00:00+00:00')
    def selected(at, records=attached):
        p,issue,_=catalog(records,('assets',),at,ref,N)
        check('report_axis_valid:'+str(len(checks)),issue is None,checks)
        return next(iter(p.values()))['assets']
    check('new_filing_not_visible_before_exact_model_clock',selected(early).value==F('73.000000000000000001'),checks)
    selected_bad=selected(late)
    check('bad_latest_does_not_restore_prior',selected_bad.state=='REJECTED_QUALITY'
          and selected_bad.leaves[0]['source_ordinals']==[2],checks)
    ref.notices[N].append((notice_id,date(2020,10,4),instant('2020-10-05T21:00:00+00:00')))
    after_notice=selected(early)
    check('scope_notice_keeps_locator_and_does_not_zero',after_notice.state=='HELD_UNKNOWN'
          and after_notice.leaves[0]['notice_locators']==[notice_id],checks)
    independent=record(4,'2020-10-10')
    ind=[v for _,v in bind(independent,{N},ref)]
    check('later_independent_filing_not_blocked',selected(early,attached+ind).state==KNOWN,checks)
    untyped=record(5,'2020-11-23')
    untyped['fact']['native_key_state']='OTHER'
    u=[v for _,v in bind(untyped,{N},ref)]
    cu=selected(instant('2020-12-02T21:00:00+00:00'),attached+u)
    check('new_unknown_typed_context_has_own_clock_and_ordinal',cu.state=='HELD_UNKNOWN'
          and cu.leaves[0]['source_ordinals']==[5],checks)
    encoded=json.dumps(old['evidence']).encode()+b'\n'
    row=old['evidence']['source_key_locator']|{ORD:1,'d90_selection_state':'PRESERVED_ARY','source_key_context_equal':True}
    check('small_gzip_aligned_projection',picks([row],[encoded],'P',{N},'ARTIFICIAL')[0]==[0],checks)
    try:
        picks([row|{ORD:2}],[encoded],'P',{N},'ARTIFICIAL')
    except ValueError:
        check('misaligned_report_rejected',True,checks)
    else:
        check('misaligned_report_rejected',False,checks)
    fixture=HERE/'artificial_projection.parquet'
    pq.write_table(pa.table({'n':[101],ORD:pa.array([1],type=pa.int64())}),fixture)
    p=pin(fixture)
    reader=Reader([p],p['bytes'],io.StringIO())
    projected=reader.parquet(p,'ARTIFICIAL',(ORD,'n'))
    check('same_buffer_parquet_and_reordered_columns',projected.column_names==[ORD,'n'] and reader.total==p['bytes'],checks)
    try:
        reader.read(p,'ARTIFICIAL')
    except ValueError:
        check('duplicate_open_rejected',True,checks)
    else:
        check('duplicate_open_rejected',False,checks)
    roles=Counter()
    for part in plan['prepared_reads']['parts']:
        for role,p in part['files'].items():
            roles[role]+=p['bytes']
    roles['reference_snapshot']=plan['reference_snapshot']['bytes']
    public=HERE/'public_result.json'
    dump(public,dict(status='PUBLIC_PREFLIGHT_PASS',checks=checks,pid=os.getpid(),
                     peak_rss_bytes=rss(),raw_source_opens=0,real_prepared_opens=0,
                     formula_control_pins=list(pmap.values()),planned_encoded_bytes_by_role=roles))
    dump(HERE/'prespecified_coordinates.json',dict(origin='REAL',authority_sha256=AUTH_SHA,sample_keys=keys,
                                              selection=sample['selectors'],price_or_factor_values_used_to_select=False))
    code_pins=[pin(HERE/f) for f in ('prepare.py','oracle.py','public_preflight.py')]
    dump(HERE/'CODE_READY.json',dict(status='PREPARED_INPUT_READY',authority_sha256=AUTH_SHA,
             explicit_scope=a['status'],sample=sample,inputs=pins,code_pins=code_pins,
             public_checks=pin(public),coordinate_pin=pin(HERE/'prespecified_coordinates.json'),
             numerical_data_opens=0,production_result_opens=0))
    print(f'PUBLIC_PREFLIGHT_PASS pid={os.getpid()} checks={len(checks)} risk_reads=0',flush=True)

if __name__=='__main__':
    require(sys.argv[1:] == ['--public'],'USAGE: public_preflight.py --public')
    run()

