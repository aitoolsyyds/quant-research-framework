"""Stage5 data-only readers over frozen stores;no indicators,returns or scoring."""
import importlib.util,sys
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
BOARD=ROOT/'因子研究与量化选股';B=BOARD/'研究推进_2026-12-01/B_数据适配'
ENTRY=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'


def load(name,path):
    sys.path.insert(0,str(Path(path).parent))
    spec=importlib.util.spec_from_file_location(name,path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def aware(clock):
    value=pd.Timestamp(clock)
    if pd.isna(value) or value.tzinfo is None:raise ValueError('as_of must be a nonmissing timezone-aware clock')
    return value.tz_convert('UTC')


def calendar():
    import json
    path=json.loads(ENTRY.read_text())['calendar']['path'];d=pd.read_csv(path).rename(columns={'close':'close_at'})
    d.session_date=pd.to_datetime(d.session_date);d.close_at=pd.to_datetime(d.close_at,utc=True);return d


def canonical_keys():
    import json
    interface=json.loads(ENTRY.read_text())
    d=pq.read_table(interface['datasets']['eligibility'],filters=[('eligible','=',True)]).to_pandas()
    d['canonical_data_clock']=pd.to_datetime(d.eligibility_asof_utc,utc=True)+pd.Timedelta(seconds=1)
    d.attrs.update(qualification='conditional supplier reconstruction,not strict release PIT',canonical_entry=str(ENTRY))
    return d


def prices_asof(permaticker,as_of,*,start=None,end=None,fields=('close',)):
    clock=aware(as_of);guard=load('B5_exact_guard',B/'size_adapter_v1_1/adapter.py');pid=guard.exact_native_integer(permaticker)
    store=load('B5_quote_store',B/'full_daily_v1/daily_store.py')
    d=store.read_security(B/'full_daily_v1/store',pid,start=start,end=end,signal_at=clock)
    before=len(d);d=d.loc[d.available_by_signal].copy()
    bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5,'closeunadj':6}
    if not fields or set(fields)-set(bits):raise ValueError('explicit supported price fields required')
    mask=(1<<8)|(1<<9)
    for field in fields:mask|=1<<bits[field]
    if set(fields)&{'open','high','low'}:mask|=1<<7
    d['purpose_field_quality_ready']=(d.field_issue_mask.astype('uint16')&mask)==0
    d.attrs.update(data_only=True,raw_history_not_eligibility_filtered=True,requested_input_rows=before,unavailable_rows_excluded=before-len(d),
        field_mask=mask,as_of=clock.isoformat(),purpose='split-adjusted observations,not fills or complete economic returns')
    return d


def bars_asof(permaticker,as_of,frequency,*,start=None):
    clock=aware(as_of);cal=calendar();closed=cal.loc[cal.close_at.le(clock),'session_date']
    if closed.empty:raise ValueError('as_of outside bound calendar')
    last=closed.max();guard=load('B5_bar_key_guard',B/'size_adapter_v1_1/adapter.py');pid=guard.exact_native_integer(permaticker)
    store=load('B5_raw_bar_store',B/'full_daily_v1/daily_store.py');raw=store.read_security(B/'full_daily_v1/store',pid,start=start,end=last)
    aggregate=load('B5_accepted_frequency',B/'frequency_v1/frequency.py')
    allbars=aggregate.aggregate_bars(raw,cal,frequency,snapshot_id='sharadar-full-history-2026-12-01-fixed-snapshot',data_through_session=last,signal_at=clock)
    if allbars.empty:return allbars
    available=allbars.loc[allbars.signal_usable].copy()
    available.attrs.update(data_only=True,frequency=frequency,as_of=clock.isoformat(),diagnostic_status_counts=allbars.status.value_counts().to_dict(),
        complete_but_unavailable=int((allbars.complete&~allbars.signal_usable).sum()),not_indicators=True)
    return available


def qualification_at(as_of,*,period_id,permatickers=None):
    clock=aware(as_of);guard=load('B5_universe_key_guard',B/'size_adapter_v1_1/adapter.py')
    ids=None
    if permatickers is not None:
        values=[guard.exact_native_integer(x) for x in permatickers]
        if len(values)!=len(set(values)):raise ValueError('duplicate requested native ID')
        ids=['SHARADAR:'+str(x) for x in values]
    module=load('B5_C_delayed_qualification',BOARD/'研究推进_2026-12-01/C_程序规则/delayed_universe_v1/universe.py')
    return module.HistoricalUniverse().query_at(clock,period_id=period_id,security_ids=ids)


def vendor_size_snapshot(score_month,*,as_of=None,permaticker=None):
    guard=load('B5_size_key_guard',B/'size_adapter_v1_1/adapter.py');month=guard.exact_native_integer(score_month)
    if month%100 not in range(1,13):raise ValueError('invalid YYYYMM')
    cal=calendar();series=cal.loc[(cal.session_date.dt.year*100+cal.session_date.dt.month).eq(month),'close_at']
    if series.empty:raise ValueError('month outside bound calendar')
    canonical=series.max()+pd.Timedelta(seconds=1)
    if as_of is not None and aware(as_of)!=canonical:
        raise ValueError('WAIT_SCOPE: vendor-ME panel only supports canonical month-end+1s,not delayed clocks')
    reader=load('B5_vendor_panel_reader',B/'full_vendor_size_v1/reader.py')
    return reader.read_vendor_size(score_month=month,permaticker=permaticker)
