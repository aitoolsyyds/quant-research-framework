"""One necessary typed price projection,64 native-ID buckets,and guarded reads."""
from pathlib import Path
import json
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

VERSION='full-daily-v1'
BUCKETS=64
SNAPSHOT='sharadar-full-history-2026-12-01-fixed-snapshot'
PRICE_FIELDS=['open','high','low','close','volume','closeadj','closeunadj']
SOURCE_COLUMNS=['ticker','date',*PRICE_FIELDS,'lastupdated']
UNITS={'open/high/low/close':'USD/fixed-snapshot split-adjusted share',
 'volume':'fixed-snapshot split-adjusted shares','closeadj':'split+cash-dividend+spinoff-adjusted snapshot USD/share',
 'closeunadj':'USD/event-date share','availability':'first exchange session strictly after source date,at its close;assumption,not measured delivery'}


def load_manifest(store):
    p=Path(store)/'manifest.json'
    m=json.loads(p.read_text())
    if m.get('data_complete') is not True or m.get('status')!='COMPLETE' or m.get('scope')!='ALL_SOURCE_ROWS':
        raise ValueError('store incomplete or sample-only;indicator consumption forbidden')
    if m.get('version')!=VERSION:raise ValueError('unexpected store version')
    return m


def read_security(store,permaticker,*,start=None,end=None,signal_at=None,columns=None):
    """Full native-class history by default;filter one bucket,then sort across all batches."""
    m=load_manifest(store)
    from decimal import Decimal,InvalidOperation
    try:
        v=Decimal(str(permaticker))
        if not v.is_finite() or v<=0 or v!=v.to_integral_value():raise ValueError('invalid native ID')
        pid=int(v)
    except InvalidOperation as e:raise ValueError('invalid native ID') from e
    bucket=pid % m['bucket_count']
    path=Path(store)/f'bucket_{bucket:02d}.parquet'
    required=['permaticker','ticker','date','source_row_id','field_issue_mask','zero_volume','bar_close_at','available_at']
    selected=None if columns is None else list(dict.fromkeys([*required,*columns]))
    filters=[('permaticker','=',pid)]
    if start is not None:filters.append(('date','>=',pd.Timestamp(start).date()))
    if end is not None:filters.append(('date','<=',pd.Timestamp(end).date()))
    if start is not None and end is not None and pd.Timestamp(start)>pd.Timestamp(end):raise ValueError('invalid date bounds')
    if not path.exists():raise FileNotFoundError('complete store partition is missing: '+str(path))
    d=pq.read_table(path,columns=selected,filters=filters).to_pandas()
    if start is None and end is None:
        index=pd.read_csv(m['security_index'],usecols=['permaticker','source_rows'])
        count=index.loc[index.permaticker.eq(pid),'source_rows']
        expected=0 if count.empty else int(count.iloc[0])
        if len(d)!=expected:raise ValueError('full native history row count disagrees with stream index')
    d=d.sort_values(['date','source_row_id'],na_position='last').reset_index(drop=True)
    if not d.empty and d.duplicated(['permaticker','date']).any():raise ValueError('duplicate native security-date in store')
    d['security_id']='SHARADAR:'+str(pid)
    d['snapshot_id']=m['snapshot_id']
    clock=None if signal_at is None else pd.Timestamp(signal_at)
    if clock is not None and clock.tzinfo is None:raise ValueError('signal_at requires timezone')
    d['available_by_signal']=False if clock is None else d.available_at.notna() & d.available_at.le(clock)
    d['execution_ready']=False
    d.attrs.update(input_kind='daily',daily_source_complete=True,source_path=m['source']['path'],
        store_path=str(Path(store).resolve()),snapshot_id=m['snapshot_id'],units=m['units'],
        row_quality_requires_review=True,no_qualification_filter=True)
    return d
