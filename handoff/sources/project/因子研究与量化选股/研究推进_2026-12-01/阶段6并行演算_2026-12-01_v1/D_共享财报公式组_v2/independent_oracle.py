"""Separate source-formula oracle, raw cached rows and independent monthly expansion.
No calculator/context/native-kernel imports. Source SurpriseRD uses literal pandas.
"""
import bisect,calendar,json,sys
from pathlib import Path
from datetime import date,datetime
from decimal import Decimal,localcontext
from fractions import Fraction as F
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
contract=json.loads((P/'batch_contract_v3.json').read_text());records=pq.read_table(contract['input_cache']['path']).to_pylist();records=[r for r in records if r['dimension']=='ARY'];qualities={r['parquet_physical_ordinal']:r for r in pq.read_table(P/'quality12.parquet').to_pylist()}
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);sched=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz');days=sched.session_date.astype(str).tolist();closes=pd.to_datetime(sched['close'],utc=True).tolist();clock=datetime.fromisoformat(contract['decision_at'])
def idx(d):d=date.fromisoformat(str(d));return d.year*12+d.month-1
def after(d):return closes[bisect.bisect_right(days,str(d))].to_pydatetime()
class NoInput(Exception):pass
class UnfixedDivision(Exception):pass
class SourceNull(Exception):pass

def original_pandas_surprise(values):
    # Exact public source statement order, unlike producer's numpy scalar path.
    df=pd.DataFrame([values],columns=['xrd','xrd_lag12','revt','at','at_lag12'],dtype='float64')
    with np.errstate(all='ignore'):
        c1=df.xrd/df.revt>0;c2=df.xrd/df['at']>0;c3=df.xrd/df.xrd_lag12>1.05;c4=(df.xrd/df['at'])/(df.xrd_lag12/df.at_lag12)>1.05
    c5=df.xrd.notna();c6=df.xrd_lag12.notna();df['signal']=np.nan;df.loc[c1&c2&c3&c4&c5&c6,'signal']=1;df.loc[df.signal.isna()&c5&c6,'signal']=0
    return None if pd.isna(df.signal.iloc[0])else F(int(df.signal.iloc[0]))

expected=[]
for native in contract['fixed_native_ids']:
    security='SHARADAR:'+str(native);m=master.loc[master.security_id.eq(security)];assert len(m)==1;ticker=m.ticker.iloc[0];local=[r for r in records if r['ticker']==ticker];observed={}
    for report in sorted({r['reportperiod']for r in local}):
        eligible=[r for r in local if r['reportperiod']==report and after(r['date'])<=clock]
        if not eligible:continue
        latest=max(r['date']for r in eligible);selected=[r for r in eligible if r['date']==latest];assert len(selected)==1;r=selected[0]
        assert r['fiscalperiod'].endswith('-FY')and r['date']>=report
        for field,code in qualities[r['parquet_physical_ordinal']].items():
            if field!='parquet_physical_ordinal':assert code==0
        # Real cases in this packet have no applicable generic nonreliance notices.
        scoped=notices.loc[notices.permaticker.astype(str).eq(str(native))]
        assert not any(after(x.filing_date)<=clock and str(latest)<str(x.filing_date)for x in scoped.itertuples())
        for public in range(idx(report)+6,idx(report)+18):observed[public]=r
    target=idx('2020-12-01')
    for source in contract['sources']:
        name=source['name'];used=[];filled={}
        if name=='OperProfRDLagAT':
            # Independent column scan over source observed months. All real fields
            # are nonnull here; keep explicit source-NULL carry for specification.
            for field in ['rnd','revenue','cor','sgna','assets']:
                previous=None
                for public,row in sorted(observed.items()):
                    value=row[field]
                    if value is not None:previous=value
                    filled[public,field]=previous if value is None else value
        def get(field,lag=0,optional_zero=False):
            public=target-lag
            if public not in observed:raise NoInput()
            row=observed[public];used.append((row['parquet_physical_ordinal'],field,lag));value=filled[public,field]if name=='OperProfRDLagAT'and field in ['rnd','revenue','cor','sgna','assets']else row[field]
            if value is None:
                if optional_zero:return F(0)
                raise NoInput()
            return F(value)
        def divide(a,b,explicit=False):
            if b==0:
                if explicit:raise SourceNull()
                raise UnfixedDivision()
            return a/b
        value=None;status='VALID_PROJECT_FINITE_BRANCH'
        try:
            if name=='GPlag':value=divide(get('revenue')-get('cor'),get('assets',12))
            elif name=='OPLeverage':value=divide(get('cor')+get('sgna',optional_zero=True),get('assets'))
            elif name=='OperProfRDLagAT':value=divide(get('revenue')-get('cor')-get('sgna')+get('rnd',optional_zero=True),get('assets',12),True)
            elif name=='CapTurnover':value=divide(get('revenue',12),get('assets',24))
            elif name=='salecash':value=divide(get('revenue'),get('cashneq'))
            elif name=='saleinv':value=divide(get('revenue'),get('inventory'))
            elif name=='salerec':value=divide(get('revenue'),get('receivables'))
            elif name=='sgr':value=divide(get('revenue'),get('revenue',12),True)-1
            elif name=='quick':value=divide(get('assetsc')-get('inventory'),get('liabilitiesc'))
            elif name=='ChInv':value=divide(get('inventory')-get('inventory',12),F(1,2)*(get('assets')+get('assets',12)))
            elif name=='DelCOA':value=divide(get('assetsc')-get('cashneq')-get('assetsc',12)+get('cashneq',12),F(1,2)*(get('assets')+get('assets',12)))
            elif name=='DelLTI':value=divide(get('investmentsnc')-get('investmentsnc',12),F(1,2)*(get('assets')+get('assets',12)))
            elif name=='DelSTI':value=divide(get('investmentsc')-get('investmentsc',12),F(1,2)*(get('assets')+get('assets',12)))
            elif name=='rd_sale':
                value=divide(get('rnd',12),get('revenue',12))
                if value==0:value=None;raise SourceNull()
            elif name=='SurpriseRD':value=original_pandas_surprise([float(get('rnd')),float(get('rnd',12)),float(get('revenue')),float(get('assets')),float(get('assets',12))])
            else:raise AssertionError('unknown ID')
        except UnfixedDivision:value=None;status='HELD_SOURCE_BRANCH'
        except(NoInput,SourceNull):value=None;status='MISSING_SOURCE_OR_CACHE_DEPENDENCY'
        with localcontext()as c:c.prec=60;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
        expected.append({'source_id':source['source_id'],'security_id':security,'period_id':contract['period'],'expected':str(display)if display is not None else None,'status':status,'exact_rational':str(value)if value is not None else None,'input_keys':used})
actual=json.loads((P/'raw_values.json').read_text());a={(r['source_id'],r['security_id'],r['period_id']):r for r in actual};assert len(a)==45 and len(expected)==45
for e in expected:
    r=a[e['source_id'],e['security_id'],e['period_id']];got=Decimal(str(r['raw_value']))if r['raw_value']is not None else None;want=Decimal(e['expected'])if e['expected']is not None else None
    assert got==want,(e['source_id'],e['security_id'],got,want)
    assert r['value_status']==e['status'],(r['value_status'],e['status'])
    e['match']=True
out={'status':'PASS_45_REAL_PROJECT_KEYS_INDEPENDENT_VALUE_AND_STATUS','checks':45,'results':expected,'method':'independent rawcache latest-filing selector +explicitmonth expansion +literalFraction/Decimal expressions; SurpriseRD literalpandas originalmask; no producer/context/nativeimports','source_fact_reads':0,'quality_source_rereads':0,'original_author_equivalence':False}
(P/'independent_checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':out['status'],'checks':45}))
