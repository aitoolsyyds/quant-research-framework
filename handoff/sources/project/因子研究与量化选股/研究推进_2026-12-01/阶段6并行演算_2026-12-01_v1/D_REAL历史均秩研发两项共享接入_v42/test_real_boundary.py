"""Synthetic data in explicitly REAL-typed DTO boundary. Not a real-source result."""
from pathlib import Path
from copy import deepcopy
import json,sys
sys.dont_write_bytecode=True
import real_context as c
class SuppliedIndex:
    def __init__(self,values):self.values=values
    def select(self,sid,clock):return self.values.get(sid,[])
def cell(sid,year,value,status='valid_native_fact'):
    return dict(security_id=sid,reportperiod=str(year)+'-06-30',fiscalperiod=str(year)+'-FY',field='revenueusd',value=value,status=status,assumed_available_at=str(year)+'-08-03T20:00:00+00:00',filing_date=str(year)+'-08-01',quality_enum=0,quality_domain=0,source_ref=dict(cache_source_part_index=1,parquet_physical_ordinal=year,source_column='revenueusd'),value_currency_basis='USD',currency_snapshot='USD')
def main():
    checks=[];sid='SHARADAR:900001';other='SHARADAR:900002'
    def check(n,x):assert x,n;checks.append(n)
    vals={sid:[cell(sid,2018,'100'),cell(sid,2019,'200')],other:[cell(other,2018,'100'),cell(other,2019,'300')]}
    coverage={s:dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION',evidence='SYNTHETIC_FIXTURE_FULL_MAPPING')for s in vals}
    snapshots={}
    for y in [2018,2019]:
        m=c.shared.month(str(y)+'12');at=str(y+1)+'-01-04T21:00:00+00:00';snapshots[m]=dict(period_id=str(y)+'12',model_at=at,asof_at=at,pool=dict(members=[sid,other],known_at=at,complete=True))
    proof=dict(origin='REAL',input_kind='D22_1_ACCEPTED_PREPARED_ARY',coverage_evidence=['SYNTHETIC_BOUNDARY_NOT_ACTUAL_D22_ACCEPTANCE'],fields=['revenue','revenueusd','rnd'])
    ctx=c.RealFinancialContext(SuppliedIndex(vals),snapshots,coverage,proof);m=c.shared.month('201912');part,error,refs,clocks=ctx.ranks(m)
    check('native IDs never rewritten',set(part)=={sid,other}and ctx.origin=='REAL')
    check('exact ratio ranks on native IDs',error is None and part[sid]['rank']==2 and part[other]['rank']==1)
    bad=deepcopy(vals);bad[sid][-1].update(value=None,status='ambiguous_latest_vintage');cx=c.RealFinancialContext(SuppliedIndex(bad),snapshots,coverage,proof);p,e,rr,tt=cx.ranks(m);check('latest bad not numeric fallback',e=='HELD_UNKNOWN_RANK_DISTRIBUTION'and p[sid]['rank']is None)
    bad=deepcopy(vals);bad[sid][-1].update(value=None,status='missing_source');cx=c.RealFinancialContext(SuppliedIndex(bad),snapshots,coverage,proof);p,e,rr,tt=cx.ranks(m);check('trueNULL exclusion not unknown hold',e is None and p[sid]['rank']is None and p[other]['rank']==1)
    badcov=deepcopy(coverage);badcov[sid]['state']='UNRESOLVED_CONTEXT';cx=c.RealFinancialContext(SuppliedIndex(vals),snapshots,badcov,proof);check('unresolved coverage never barecomplete',cx.ranks(m)[1]=='HELD_UNKNOWN_RANK_DISTRIBUTION')
    emptycov=deepcopy(coverage);emptycov[sid]['state']='CONFIRMED_SOURCE_ABSENCE';cx=c.RealFinancialContext(SuppliedIndex(vals),snapshots,emptycov,proof);check('confirmed sourceabsence distinct',cx.carrier(m,sid)[0][1].startswith('SOURCE_NULL'))
    try:c.RealFinancialContext(SuppliedIndex(vals),snapshots,coverage,dict(proof,origin='ARTIFICIAL'))
    except ValueError:check('no artificial constructor workaround',True)
    else:raise AssertionError('origin accepted')
    bad=deepcopy(vals);unknown=cell(sid,2020,'999');unknown.update(reportperiod=None,filing_date='2019-12-02',assumed_available_at=None,status='unresolved_source_timing_no_old_fallback');bad[sid].append(unknown);cx=c.RealFinancialContext(SuppliedIndex(bad),snapshots,coverage,proof)
    check('bad latest report key cannot mature/fallback',cx.carrier(m,sid)[0][1]=='HELD_UNRESOLVED_REPORT_KEY'and cx.ranks(m)[1]=='HELD_UNKNOWN_RANK_DISTRIBUTION')
    check('bad report key RD reference held not uncaught/not skipped',cx.rdcohort(m)[1]=='HELD_UNKNOWN_RD_COHORT')
    # Real ordinal type must match the frozen kernel's source_ref join, while retaining field-specific typedlocators.
    from decimal import Decimal,localcontext
    data={};cov={};ids=['SHARADAR:'+str(900100+j)for j in range(1,7)]
    for j,native in enumerate(ids,1):
        data[native]=[];cov[native]=dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION',evidence='SYNTHETIC_REAL_TYPED_TEST')
        for year in range(2008,2021):
            i=year-2008;vals=dict(revenue=100,rnd=100*(2**(i+j)-1),revenueusd=2**((1 if j%2 else 2)*i*(i+1)//2))
            for f,v in vals.items():
                record=cell(native,year,str(v));record['field']=f;record['source_ref']['source_column']=f;record['source_ref']['parquet_physical_ordinal']=j*10000+year;data[native].append(record)
    mm=c.shared.month('202012');at='2021-01-04T21:00:00+00:00';sn={mm:dict(period_id='202012',model_at=at,asof_at=at,pool=dict(members=ids,complete=True,known_at=at))};cx=c.RealFinancialContext(SuppliedIndex(data),sn,cov,proof);part,error,refs,times=cx.rdcohort(mm)
    with localcontext()as dc:
        dc.prec=80
        check('real integer ordinal RD join preserves values',error is None and abs(Decimal(part[ids[4]]['value'])-1)<Decimal('1e-60')and abs(Decimal(part[ids[5]]['value'])-2)<Decimal('1e-60'))
    current={(r['source_ref']['parquet_physical_ordinal'],r['field'])for r in refs if r['reportperiod']=='2020-06-30'}
    check('full qcut current refs retained for every member',all((j*10000+2020,f)in current for j in range(1,7)for f in ['revenue','rnd']))
    check('fieldwise native locator retained apart from ordinal join',all(type(r['locator'])is int and r['typed_locator'].endswith(':'+r['field'])for r in refs))
    r=Path(__file__).resolve().parent;result=dict(status='SYNTHETIC_REAL_TYPED_BOUNDARY_ONLY_PASS',checks=checks,real_payload_reads=0,real_feature_values=0)
    (r/'real_boundary_checks.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
