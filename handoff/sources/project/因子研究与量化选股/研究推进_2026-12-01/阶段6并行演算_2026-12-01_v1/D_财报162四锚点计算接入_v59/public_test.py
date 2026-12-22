"""Predeclared independent arithmetic and typed native-shaped full-call checks."""
from bisect import bisect_right
from calendar import monthrange
from collections import Counter
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from fractions import Fraction as F
from pathlib import Path
import json
import os
import resource

import pyarrow as pa
import bridge
import runner

ORD='parquet_physical_ordinal'
S=('SHARADAR:910901','SHARADAR:910902','SHARADAR:910903')
PERIODS=(('202112','2022-01-04T21:00:00+00:00'),('202212','2023-01-04T21:00:00+00:00'))
CASH='JKP153:cash_at'
OP='JKP153:op_at'
GP='OSAP:2026.10:GPlag'
GQ='OSAP:2026.10:GPlag_q'
AG='OSAP:2026.10:AssetGrowth'
# Amounts are fixed below from the fixture's closed-form input values and
# the source mathematical definitions. No production output supplies an answer.
EXPECTED={(CASH,S[0],'202112'):F(24,160),(CASH,S[0],'202212'):F(25,169),
          (CASH,S[1],'202212'):F(27,179),(OP,S[0],'202112'):F(62,160),
          (OP,S[0],'202212'):F(62,169),(GP,S[0],'202112'):F(45,148),
          (GP,S[1],'202212'):F(49,167),(GQ,S[0],'202112'):F(45,160),
          (AG,S[0],'202112'):F(157,148)-1,(AG,S[0],'202212'):F(166,157)-1}
CHECKS=[]
def ck(label,ok):
    assert ok,label
    CHECKS.append(label)
def close(d):return datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)
def make(fields,*,special=()):
    days=[date(2014,1,1)+timedelta(days=x) for x in range((date(2027,1,1)-date(2014,1,1)).days)]
    days=tuple(d for d in days if d.weekday()<5)
    clock=tuple(close(d) for d in days)
    f,q,c,a=[],[],[],[]
    control=('ticker','calendar','dimension','date','reportperiod','fiscalperiod')
    def append(sid,i,dim,rp,filing,fp,values,flags,*,actual=None):
        basic={k:0 for field in (*control,*fields) for k in (field,'domain__'+field)}
        ordinal=len(f)+1
        bare=int((actual or sid).split(':')[-1])
        trade=clock[bisect_right(days,filing)]
        f.append({ORD:ordinal,'ticker':'SYNTH'+str(i),'dimension':dim,'date':filing,'public_date':filing,
           'reportperiod':rp,'fiscalperiod':fp,'history_use_restriction':0,'revision_state':'AR','row_issue_mask':0,
           'native_security_id':bare,'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
           'source_row_group':0,'source_row_offset':ordinal,**{k:values[k] for k in fields}})
        q.append(dict(basic,**flags,**{ORD:ordinal}))
        c.append({ORD:ordinal,'actual_published_at':None,'actual_available_at':None,
                  'availability_model_status':'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION',
                  'research_assumed_available_at':trade})
        a.append({ORD:ordinal,'source_key_context_equal':True,'decoded_native_id':actual or sid,
            'source_key_locator':{'synthetic_ordinal':ordinal},'candidate_native_states':[dict(requested_native_id=sid,
              relation_state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY' if not actual else 'HELD_DECODED_NATIVE_DIFFERS',
              current_snapshot_ticker_match=not actual,snapshot_currency=('USD','CAD','USD')[i],
              snapshot_cik_candidate='FIXTURE'+str(i))]})
        return ordinal
    for i,sid in enumerate(S[:2]):
        for year in range(2015,2023):
            for dim,mon in [('ARY',12),('ARQ',3),('ARQ',6),('ARQ',9),('ARQ',12)]:
                rp=date(year,mon,monthrange(year,mon)[1])
                if i==1 and dim=='ARQ' and rp==date(2022,3,31):
                    continue
                filing=rp+timedelta(days=50)
                fp=f'{year}-FY' if dim=='ARY' else f'{year}-Q{mon//3}'
                known=dict(assets=100+(year-2015)*9+mon+10*i,cashneq=12+2*i+year-2015+mon,ebitda=8+mon+3*i,
                       revenue=80+mon+4*i,cor=35+mon,opex=14+2*i,intexp=3,ebt=20,taxexp=4)
                v={k:Decimal(known.get(k,1+year-2015+mon//3+i)) for k in fields}
                v['rnd']=None
                flags={'rnd':1}
                if i==1 and dim=='ARQ' and rp==date(2021,6,30):
                    v['cashneq']=None
                    flags.update(cashneq=5,rnd=5)
                append(sid,i,dim,rp,filing,fp,v,flags)
    base_f=f[-1]
    append(S[2],2,'ARY',date(2021,12,31),date(2022,2,19),'2021-FY',
           {k:base_f[k] for k in fields},{'rnd':1},actual='SHARADAR:910904')
    names={}
    for label,stamp,status,cash in special:
        original=next(x for x in f if x['dimension']=='ARQ' and x['native_security_id']==910901
                      and x['reportperiod']==date(2022,6,30))
        v={k:original[k] for k in fields}
        v['cashneq']=cash
        ordinal=append(S[0],0,'ARQ',date(2022,6,30),date.fromisoformat(stamp),'2022-Q2',v,{'rnd':1,'cashneq':status})
        names[label]=ordinal
    ft=pa.Table.from_pylist(f)
    ft=ft.cast(pa.schema([(x.name,pa.decimal256(76,18) if x.name in fields else x.type) for x in ft.schema]))
    return (ft,pa.Table.from_pylist(q),pa.Table.from_pylist(c)),a,(days,clock),names

def req(names,periods,natives):
    return [dict(source_id=f,security_id=s,period_id=p,signal_at=t)
            for p,t in periods for s in natives for f in names]

def main():
    print('D59 PUBLIC START',os.getpid(),flush=True)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    native,d51,contract,contract_sha=runner.bootstrap()
    units={f:d51.base.UNIT_FIELDS.copy() for f in d51.base.FIELD_UNION}
    fields=tuple(units)
    tables,e,clocks,_=make(fields)
    cases=req(d51.base.SOURCES,PERIODS,S[:2])+req(d51.base.SOURCES,PERIODS[1:],S[2:])
    rows,diag=runner.calculate(native,d51,tables,e,clocks,cases,units,origin='ARTIFICIAL',complete_native_catalogs=S[:2])
    by={(r['source_id'],r['security_id'],r['period_id']):r for r in rows}
    ck('complete two dates by two direct natives plus all162 unresolved native',len(rows)==len(by)==810
       and set(by)=={(r['source_id'],r['security_id'],r['period_id']) for r in cases})
    for k,v in EXPECTED.items():
        ck('literal '+str(k),by[k]['raw_value']==v)
    ck('states FINITE SOURCE_NULL HELD explicit',{'FINITE','SOURCE_NULL','HELD'}=={r['state'] for r in rows})
    ck('origin version and exact component retained',all(r['origin']=='ARTIFICIAL' and
       (r['source_version'],r['project_version'],r['component_id'],r['unit_basis'])==
       (d51.base.UNITS[r['source_id']]['source_version'],d51.base.UNITS[r['source_id']]['project_version'],
        d51.base.UNITS[r['source_id']]['components'][0],d51.base.UNITS[r['source_id']]['output_unit']) for r in rows))
    ck('no false snapshot history or actual clock and no score',all(r['actual_published_at'] is None and
       r['actual_available_at'] is None and 'score' not in r and not r['historical_currency_or_entity_proven'] for r in rows))
    ck('prove required clock before finite',all(r['latest_input_available_at']<=r['signal_available_at']
       for r in rows if r['state']=='FINITE'))
    ck('all wrong-native keys held with physical evidence',all(by[k]['state']=='HELD' and
       by[k]['reason']=='NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED' and by[k]['native_held_candidate_ordinals']
       for k in by if k[1]==S[2]))
    ck('missing discrete quarter remains required for operating formula',by[OP,S[1],'202212']['state']=='HELD' and
       'STRICT_FOUR_QUARTER' in by[OP,S[1],'202212']['reason'])
    ck('membership and field data locators are distinct',any(ref.get('requested_field')=='ROW_MEMBERSHIP_ONLY' and
       ref['field'] is None for row in rows for ref in row['used']) and any(ref['source_ref'].get('used_versions')
       for row in rows for ref in row['used']))
    absent='SHARADAR:910905'
    proof,_=runner.calculate(native,d51,tables,e,clocks,req([CASH],PERIODS[1:],[absent]),units,
                            origin='ARTIFICIAL',complete_native_catalogs=[absent])
    ck('proven empty source catalog distinguished from unresolved identity',proof[0]['state']=='SOURCE_NULL'
       and proof[0]['reason']=='SOURCE_NO_REPORTS_IN_PROVEN_NATIVE_CATALOG')
    def single(special=(),exact=(),generic=(),when=PERIODS[1:]):
        tt,ev,sess,_=make(fields,special=special)
        return runner.calculate(native,d51,tt,ev,sess,req([CASH],when,S[:1]),units,origin='ARTIFICIAL',
                complete_native_catalogs=S[:2],exact_notices=exact,scope_notices=generic)[0][0]
    bad=[('bad','2022-11-01',5,None)]
    ck('latest bad tombstone preserves field reason under full operator',single(bad)['state']=='HELD'
        and any(ref['source_ref'].get('cell_state')=='REJECTED_QUALITY' for ref in single(bad)['used']))
    ck('later filing clock cannot enter prior score',single(bad,when=(('202211','2022-11-01T21:00:00+00:00'),))['raw_value']==F(25,169))
    corr=[('file','2023-01-03',0,Decimal(41))]
    _,_,_,names=make(fields,special=corr)
    nt=dict(report_field_key=(S[0],'ARQ',date(2022,6,30),'cashneq'),locator='ARTIFICIAL:EXACT_NOTICE',
            available_at='2022-11-10T21:00:00+00:00',resolution_locator=f'D57:{names["file"]}:cashneq')
    ck('notice before its named correction blocks actual formula branch',
       single(corr,exact=[nt],when=(('202212','2023-01-03T21:00:00+00:00'),))['state']=='HELD')
    corrected=single(corr,exact=[nt])
    ck('verified named correction at score yields literal and trace',corrected['raw_value']==F(41,169)
       and any(nt['locator'] in ref['source_ref'].get('notice_locators',[]) for ref in corrected['used']))
    gen=dict(native_id=S[0],filing_day=date(2022,11,9),available_at='2022-11-10T21:00:00+00:00',
             locator='ARTIFICIAL:SCOPE_REVIEW')
    held=single(generic=[gen])
    ck('scope-only notice on used old vintages stays scope-review, not globally cleared',
       held['state']=='HELD' and any(ref['source_ref'].get('selection_reason')=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
           for ref in held['used']))
    ck('other-native notice cannot hold cash',single(generic=[dict(gen,native_id=S[1])])['raw_value']==F(25,169))
    ck('future receipt requires specific controller pin and schema',len(contract['expected_keys'])==2592)
    try:
        runner.receipt_gate({},'mock_manifest',contract_sha)
    except ValueError as exc:
        ck('missing external receipt cannot enter REAL lane','ADOPTION' in str(exc))
    else:
        raise AssertionError('missing receipt accepted')
    runner.write_rows(Path('artificial_outputs.ndjson'),rows)
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    ck('RSS within scope',rss<1<<30)
    report=dict(status='PASS_FULL_NATIVE_SHAPED_ARTIFICIAL_ONLY',pid=os.getpid(),keys=len(rows),sources=len(d51.base.SOURCES),
        cases=len({(r['period_id'],r['security_id']) for r in rows}),states=Counter(r['state'] for r in rows),
        checks=CHECKS,explicit_literal_answers=len(EXPECTED),coverage=diag,project_control_bytes=runner.READ_BYTES,
        project_read_ledger=runner.READS,peak_rss_bytes=rss,threads=[pa.cpu_count(),pa.io_thread_count()],
        real_payload_reads=0,real_formulas=0,labels_or_effects=0)
    Path('public_test_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k!='project_read_ledger'},ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
