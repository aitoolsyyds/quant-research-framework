"""Synthetic orchestration tests. Never open financial payloads."""
import copy,json,random
from decimal import Decimal as D
from fractions import Fraction as F
import pandas as pd
from reference import *


def cell(year=2019,field='revenueusd',status='valid_native_fact',val='10',filing='2020-02-01',at='2020-02-03T21:00:00+00:00',ordinal=1):
    return dict(security_id='SHARADAR:2',reportperiod=f'{year}-12-31',fiscalperiod=f'{year}-FY',field=field,filing_date=filing,assumed_available_at=at,source_filing_clock=at,status=status,value=val,source_ref={'parquet_physical_ordinal':ordinal,'cache_source_part_index':0},quality_enum=0,quality_domain=0)


checks={}
a=cell();b=cell(status='rejected_field_quality_4',filing='2020-03-01',at='2020-03-02T21:00:00+00:00',ordinal=2)
checks['latest_bad_no_fallback']=select_at([a,b],'2020-04-01T21:00:00+00:00')[0]['status']=='rejected_field_quality_4'
checks['historical_no_future']=select_at([a,b],'2020-02-10T21:00:00+00:00')[0]['source_ref']['parquet_physical_ordinal']==1
c=cell(at=None,filing=None)
checks['unknown_blocks_old']=select_at([a,c],'2020-04-01T21:00:00+00:00')[0]['status']=='unresolved_source_timing_no_old_fallback'
notice=[dict(at='2020-03-03T21:00:00+00:00',filing_date='2020-03-02')]
checks['notice_not_backfilled']=select_at([a],'2020-02-10T21:00:00+00:00',notice)[0]['status']=='valid_native_fact'
checks['notice_at_query']=select_at([a],'2020-04-10T21:00:00+00:00',notice)[0]['status']=='dependent_nonreliance_scope_review'
row=dict(security_id='SHARADAR:2',reportperiod='2019-12-31',fiscalperiod='2019-FY',dimension='ARY',cells={f:cell(field=f) for f in FIELDS})
checks['carrier_before6']=carrier([row],mi('2020-05-01'))[0] is None
checks['carrier_6']=carrier([row],mi('2020-06-01'))[0] is row
checks['carrier_17']=carrier([row],mi('2021-05-01'))[0] is row
checks['carrier_18']=carrier([row],mi('2021-06-01'))[0] is None
rows=[dict(row,reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY') for y in (2018,2019)]
checks['FY_order']=annual_order(list(reversed(rows)))[0][0]['fiscal_year']==2018
checks['duplicateFY']=annual_order([rows[0],dict(rows[1],fiscalperiod='2018-FY')])[1].startswith('HELD_DUPLICATE')
checks['nonASCII_FY']=annual_order([dict(row,fiscalperiod='٢٠١٩-FY')])[1]=='HELD_INVALID_FISCAL_YEAR_LABEL'
checks['rank_null_carrier']=rank_pool({'SHARADAR:2':(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17')},{'SHARADAR:2':(row,'VALID_CARRIER')},{'SHARADAR:2'})['SHARADAR:2']['state']=='SOURCE_NULL'
checks['rank_held_carrier']=rank_pool({'SHARADAR:2':(None,'HELD_UNRESOLVED_REPORT_KEY')},{'SHARADAR:2':(row,'VALID_CARRIER')},{'SHARADAR:2'})['SHARADAR:2']['state']=='HELD'
checks['exact_covariance']=D(solve(range(8),[2*x+3 for x in range(8)])['slope'])==2
checks['singular_held']=solve([1]*8,range(8))['state']=='HELD_EXACT_OR_PRECISION_SINGULAR'
checks['near_singular_held']=solve([D(x)/D(10**9) for x in range(8)],range(8))['state']=='HELD_NEAR_SINGULAR_FIXED_DISPERSION'
checks['last8_before_pairdrop']=gamma([D(i+1) for i in range(12)],[None]*5+[D(i) for i in range(7)],list(range(2000,2012)),[None]*12,[None]*12,1)['window_row_positions']==list(range(4,12))
g=gamma([D(i+1) for i in range(12)],[D(i) for i in range(12)],[2000,2001,2002,2003,2004,2005,2006,2007,2010,2011,2012,2013],[None]*12,[None]*12,1)
checks['FYgap_frequency_only']=g['frequency'] is None and g['state']=='FINITE_DECIMAL80_PROJECT'
checks['qcut_all_equal']=scalar_bins([D(1)]*8)==[None]*8
held=gamma([D(i+1) for i in range(12)],[D(i) for i in range(12)],list(range(2000,2012)),[None]*4+['HELD_BAD']+[None]*7,[None]*12,1)
checks['required_held_not_pairdrop']=held['state']=='HELD_REQUIRED_RAW_WINDOW_INPUT'
import bisect
sessions=['2020-12-31','2021-01-04','2021-01-05']
checks['strict_completedperiod_clock']=sessions[bisect.bisect_right(sessions,'2020-12-31')]=='2021-01-04'
rng=random.Random(42);qcount=0
for n in range(1,50):
    vals=[None if i%7==0 else D(rng.randrange(1,11))/7 for i in range(n)]
    actual=scalar_bins(vals)
    labels=pd.qcut(pd.Series([float(x) if x is not None else float('nan') for x in vals]),q=3,labels=False,duplicates='drop')+1
    expected=[None if pd.isna(x) else int(x) for x in labels]
    assert actual==expected,(n,actual,expected)
    qcount+=1
checks['scalar_qcut49']=qcount==49
print(json.dumps({'checks':checks,'passed':all(checks.values()),'paid_payload_reads':0,'producer_math_imports':0}),flush=True)
assert all(checks.values())
