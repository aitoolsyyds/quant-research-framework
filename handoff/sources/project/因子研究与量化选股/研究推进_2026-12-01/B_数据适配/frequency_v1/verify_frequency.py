"""Real 21-security daily cases plus explicitly separate boundary perturbations."""
import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

sys.dont_write_bytecode = True
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from frequency import aggregate_bars, read_stock_subset, VERSION

OUT=Path(__file__).resolve().parent
ROOT=OUT.parents[3]
REVIEW=ROOT/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01'
SOURCE=REVIEW/'derived/representative_daily_prices.parquet'
CALENDAR=ROOT/'因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
STOCKS=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/stocks.parquet'
MASTER=REVIEW/'derived/security_master_native.csv'
SNAPSHOT='sharadar-full-history-2026-12-01-fixed-snapshot'
checks={}

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,d):(OUT/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check(n,b):
    assert bool(b),n
    checks[n]='PASS'
def expect_error(n,call):
    try:call()
    except ValueError:checks[n]='PASS';return
    raise AssertionError(n)
def prepare(d):
    out=d.copy();out.attrs.update(input_kind='daily',daily_source_complete=True,source_path=str(SOURCE));return out

def main():
    # Bind all first-batch files before work and verify none changed after this run.
    frozen={p.name:sha(p) for p in OUT.parent.iterdir() if p.is_file()}
    put('frozen_parent_bindings.json',frozen)
    cal=pd.read_csv(CALENDAR).rename(columns={'close':'close_at'})
    cal['session_date']=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal.close_at,utc=True)
    daily=pq.read_table(SOURCE).to_pandas();daily['date']=pd.to_datetime(daily.date)
    daily['security_id']='SHARADAR:'+daily.permaticker.astype(str)
    daily=prepare(daily)
    check('complete_existing_case_export',len(daily)==94086 and daily.permaticker.nunique()==21)
    base=dict(snapshot_id=SNAPSHOT,data_through_session='2026-11-27',signal_at='2026-12-01T21:00:00Z')
    bars={}
    for frequency in ['daily','weekly','monthly']:
        bars[frequency]=aggregate_bars(daily,cal,frequency,**base)
        bars[frequency].to_parquet(OUT/f'{frequency}_bars.parquet',index=False)
        check(frequency+'_unique_key',not bars[frequency].duplicated(['security_id','period_id','snapshot_id']).any())
        b=bars[frequency]
        check(frequency+'_usable_requires_complete_and_clock',(b.signal_usable==(b.complete & b.available_at.notna() & b.available_at.le(pd.Timestamp(base['signal_at'])))).all())
        check(frequency+'_incomplete_never_usable',not b.loc[~b.complete,'signal_usable'].any() and b.loc[~b.complete,'available_at'].isna().all())
        check(frequency+'_zero_volume_retained',int(b.zero_volume_sessions.sum())==int(daily.volume.eq(0).sum()))
    # Independent hand arithmetic: explicit session lists and Decimal; no groupby/resample.
    cases=[('AAPL','weekly','2020-08-31','2020-09-04'),('AAPL','monthly','2020-08-01','2020-08-31'),
        ('GOOG','weekly','2022-07-18','2022-07-22'),('MSFT','weekly','2023-11-20','2023-11-24'),
        ('MSFT','monthly','2024-02-01','2024-02-29')]
    zero=daily.loc[daily.volume.eq(0)].sort_values('date').iloc[0]
    zp=zero.date.to_period('W-FRI');cases.append((zero.ticker,'weekly',str(zp.start_time.date()),str(zp.end_time.date())))
    hand=[]
    for ticker,freq,start,end in cases:
        rows=daily.loc[daily.ticker.eq(ticker)&daily.date.between(start,end)].sort_values('date')
        expected=cal.loc[cal.session_date.between(start,end),'session_date'].tolist()
        actual_dates=rows.date.tolist();check('hand_complete_'+ticker+'_'+start,actual_dates==expected)
        values=rows.to_dict('records');manual={'open':values[0]['open'],'high':max(x['high'] for x in values),
            'low':min(x['low'] for x in values),'close':values[-1]['close'],
            'volume':str(sum((Decimal(str(x['volume'])) for x in values),Decimal(0)))}
        found=bars[freq].loc[bars[freq].ticker.eq(ticker)&bars[freq].period_end.between(start,end)]
        check('one_hand_bar_'+ticker+'_'+start,len(found)==1 and found.complete.iloc[0])
        row=found.iloc[0]
        for col,value in manual.items():check('manual_'+ticker+'_'+start+'_'+col,np.isclose(float(value),row[col],rtol=1e-12,atol=1e-8))
        hand.append({'ticker':ticker,'frequency':freq,'start':start,'end':end,'sessions':[str(x.date()) for x in expected],
            'source_daily_rows':[{k:str(v) for k,v in x.items() if k in ['date','open','high','low','close','volume']} for x in values],
            'hand_result':manual,'bar_result':{k:str(row[k]) for k in manual},'zero_volume_sessions':int(row.zero_volume_sessions),'status':'PASS'})
    put('hand_aggregation_checks.json',hand)
    # Explicit exchange closure and shortened holiday week.
    holiday=bars['weekly'].loc[bars['weekly'].ticker.eq('MSFT')&bars['weekly'].period_end.eq(pd.Timestamp('2023-11-24'))].iloc[0]
    check('thanksgiving_four_sessions_halfday',holiday.expected_session_count==4 and str(holiday.period_close_at)=='2023-11-24 18:00:00+00:00')
    # AAPL split week uses source-adjusted OHLC/volume exactly once, not closeunadj.
    aapl=daily.loc[daily.ticker.eq('AAPL')&daily.date.between('2020-08-24','2020-09-04')].sort_values('date')
    check('real_split_units_change_raw_vs_snapshot',(aapl.closeunadj/aapl.close).max()>3.9 and (aapl.closeunadj/aapl.close).min()<1.1)
    put('split_source_rows.json',[{k:str(v) for k,v in x.items() if k in ['date','open','high','low','close','volume','closeunadj']} for x in aapl.to_dict('records')])
    # Remove a genuine session; values remain diagnostic but complete/usable must fail.
    msft=prepare(daily.loc[daily.ticker.eq('MSFT')&daily.date.between('2023-11-20','2023-11-24')])
    removed=prepare(msft.loc[msft.date.ne(pd.Timestamp('2023-11-22'))])
    bad=aggregate_bars(removed,cal,'weekly',snapshot_id=SNAPSHOT,data_through_session='2023-11-24',signal_at='2023-12-01T21:00:00Z')
    check('missing_day_not_filled',len(bad)==1 and bad.missing_session_count.iloc[0]==1 and bad.missing_sessions.iloc[0]=='2023-11-22' and not bad.complete.any() and not bad.signal_usable.any())
    bad.to_parquet(OUT/'boundary_missing_day.parquet',index=False)
    partial=aggregate_bars(msft,cal,'weekly',snapshot_id=SNAPSHOT,data_through_session='2023-11-22',signal_at='2023-12-01T21:00:00Z')
    check('partial_period_cutoff_excludes_future',partial.status.iloc[0]=='PARTIAL_PERIOD' and partial.observed_session_count.iloc[0]==3 and not partial.complete.any())
    partial.to_parquet(OUT/'boundary_partial_week.parquet',index=False)
    monthly=aggregate_bars(prepare(daily.loc[daily.ticker.eq('MSFT')&daily.date.between('2024-02-01','2024-02-29')]),cal,'monthly',snapshot_id=SNAPSHOT,data_through_session='2024-02-15')
    check('partial_month_excluded',monthly.status.iloc[0]=='PARTIAL_PERIOD' and not monthly.signal_usable.any())
    early=aggregate_bars(msft,cal,'weekly',snapshot_id=SNAPSHOT,data_through_session='2023-11-24',signal_at='2023-11-24T23:00:00Z')
    check('closed_not_yet_available',early.complete.all() and not early.signal_usable.any() and early.available_at.iloc[0]==pd.Timestamp('2023-11-27T21:00:00Z'))
    # Future appends under the same snapshot must preserve previous complete bars exactly.
    stable=['security_id','period_id','snapshot_id',*['open','high','low','close','volume'],'expected_session_count','observed_session_count','missing_session_count','period_start','period_end','period_close_at','available_at','complete']
    future=prepare(daily.loc[daily.ticker.isin(['AAPL','MSFT'])&daily.date.between('2019-01-01','2020-12-31')])
    before=prepare(future.loc[future.date.le('2020-08-28')])
    for freq in ['daily','weekly','monthly']:
        first=aggregate_bars(before,cal,freq,snapshot_id=SNAPSHOT,data_through_session='2020-08-28')
        later=aggregate_bars(future,cal,freq,snapshot_id=SNAPSHOT,data_through_session='2020-12-31')
        left=first.loc[first.complete,stable].sort_values(['security_id','period_id']).reset_index(drop=True)
        right=later.merge(left[['security_id','period_id']],on=['security_id','period_id'],how='inner')[stable].sort_values(['security_id','period_id']).reset_index(drop=True)
        check(freq+'_future_append_stable',left.equals(right))
    boundary=prepare(daily.iloc[:2]);boundary.attrs['input_kind']='monthly_boundaries'
    expect_error('reject_month_boundary_input',lambda:aggregate_bars(boundary,cal,'weekly',**base))
    expect_error('reject_duplicates',lambda:aggregate_bars(prepare(pd.concat([msft,msft.iloc[:1]])),cal,'weekly',**base))
    mixed=prepare(msft);mixed['snapshot_id']='wrong'
    expect_error('reject_mixed_snapshot',lambda:aggregate_bars(mixed,cal,'weekly',**base))
    expect_error('reject_naive_signal_time',lambda:aggregate_bars(msft,cal,'weekly',snapshot_id=SNAPSHOT,data_through_session='2023-11-24',signal_at='2023-12-01'))
    # Physical group 0 only: bounded reader proof, explicitly insufficient for full-sequence aggregation.
    probe,receipt=read_stock_subset(STOCKS,MASTER,['SHARADAR:199059','SHARADAR:198508'],'1997-12-31','2026-11-27',row_groups=[0],max_scan_groups=1)
    put('stocks_reader_probe.json',receipt);probe.to_parquet(OUT/'stocks_reader_probe.parquet',index=False)
    check('reader_budget_physical_rows',receipt['physical_rows_read']==pq.ParquetFile(STOCKS).metadata.row_group(0).num_rows)
    check('reader_scope_exact',not probe.empty and set(probe.security_id).issubset({'SHARADAR:199059','SHARADAR:198508'}) and probe.date.between('1997-12-31','2026-11-27').all())
    joined=probe.merge(daily,on=['security_id','date'],suffixes=('_probe','_case'),validate='one_to_one')
    check('reader_matches_existing_real_case',len(joined)==len(probe) and all(np.allclose(joined[col+'_probe'],joined[col+'_case']) for col in ['open','high','low','close','volume']))
    expect_error('reject_partial_scan_aggregation',lambda:aggregate_bars(probe,cal,'monthly',**base))
    expect_error('prevent_implicit_full_scan',lambda:read_stock_subset(STOCKS,MASTER,['SHARADAR:199059'],'2020-08-01','2020-09-04'))
    check('frozen_first_batch_unchanged',all(sha(OUT.parent/name)==digest for name,digest in frozen.items()))
    put('validation.json',dict(status='PASS',checks=checks,total_checks=len(checks),input_rows=len(daily),securities=21,
        outputs={k:{'rows':len(b),'complete':int(b.complete.sum()),'status_counts':b.status.value_counts().to_dict()} for k,b in bars.items()},
        caveat='21 existing full-history case securities only;no complete full-market panel;missing-day test explicitly perturbed'))
    put('execution_receipt.json',dict(version=VERSION,command=f'.venv-qlib/bin/python -B "{__file__}"',python=sys.version,
        snapshot_id=SNAPSHOT,source_path=str(SOURCE),source_rows=len(daily),source_sha256=sha(SOURCE),calendar_path=str(CALENDAR),
        calendar_sha256=sha(CALENDAR),code_sha256={p.name:sha(p) for p in [OUT/'frequency.py',Path(__file__)]},
        reused_code_sha256={'adapter.py':sha(OUT.parent/'adapter.py'),'sharadar_adapter.py':sha(ROOT/'因子研究与量化选股/研究框架/sharadar_adapter.py')},
        stock_reader='one physical row group 122880 rows;not full source scan',full_market_panel_generated=False,
        indicators_computed=False,labels_computed=False,large_source_hashed=False))
    print(json.dumps({'status':'PASS','checks':len(checks),'outputs':{k:len(v) for k,v in bars.items()}},ensure_ascii=False))

if __name__=='__main__':main()
