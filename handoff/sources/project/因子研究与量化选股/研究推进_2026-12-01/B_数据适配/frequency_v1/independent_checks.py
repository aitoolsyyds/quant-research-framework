"""Output readback and additional sparse/invalid-session safeguards."""
import hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
from frequency import aggregate_bars

OUT=Path(__file__).resolve().parent
receipt=json.loads((OUT/'execution_receipt.json').read_text())
for name,digest in receipt['code_sha256'].items():assert hashlib.sha256((OUT/name).read_bytes()).hexdigest()==digest
for name,digest in json.loads((OUT/'frozen_parent_bindings.json').read_text()).items():assert hashlib.sha256((OUT.parent/name).read_bytes()).hexdigest()==digest
cal=pd.read_csv(receipt['calendar_path']).rename(columns={'close':'close_at'})
cal['session_date']=pd.to_datetime(cal.session_date);cal['close_at']=pd.to_datetime(cal.close_at,utc=True)
daily=pd.read_parquet(receipt['source_path']);daily['date']=pd.to_datetime(daily.date)
daily['security_id']='SHARADAR:'+daily.permaticker.astype(str)
def prep(d):
 d=d.copy();d.attrs.update(input_kind='daily',daily_source_complete=True,source_path=receipt['source_path']);return d
checks={}
def check(name,ok):assert bool(ok),name;checks[name]='PASS'
for frequency in ['daily','weekly','monthly']:
 b=pd.read_parquet(OUT/f'{frequency}_bars.parquet')
 check(frequency+'_counts_reconcile',(b.expected_session_count==b.observed_session_count+b.missing_session_count).all()
       and (b.missing_session_count==b.missing_elapsed_session_count+b.pending_session_count).all())
 check(frequency+'_availability_after_period_close',(b.loc[b.complete,'available_at']>b.loc[b.complete,'period_close_at']).all())
 check(frequency+'_noncomplete_no_use',b.loc[~b.complete,'available_at'].isna().all() and not b.loc[~b.complete,'signal_usable'].any())
 check(frequency+'_source_binding',b.snapshot_id.eq(receipt['snapshot_id']).all() and b.source_path.eq(receipt['source_path']).all())
# Independent daily readback: zero fills/transformations and exactly retained source values.
b=pd.read_parquet(OUT/'daily_bars.parquet');merged=b.merge(daily,left_on=['security_id','period_start'],right_on=['security_id','date'],suffixes=('_bar','_source'),validate='one_to_one')
check('daily_values_unchanged',len(merged)==94086 and all(np.allclose(merged[c+'_bar'],merged[c+'_source']) for c in ['open','high','low','close','volume']))
m=prep(daily.loc[daily.ticker.eq('MSFT')&daily.date.between('2023-11-13','2023-12-01')])
missing=prep(m.loc[~m.date.between('2023-11-20','2023-11-24')])
params=dict(snapshot_id=receipt['snapshot_id'],data_through_session='2023-12-01',signal_at='2023-12-06T21:00:00Z')
bars=aggregate_bars(missing,cal,'weekly',**params)
hole=bars.loc[bars.period_end.eq(pd.Timestamp('2023-11-24'))]
check('entire_missing_week_explicit',len(hole)==1 and hole.observed_session_count.iloc[0]==0 and hole.missing_session_count.iloc[0]==4 and hole.volume.isna().all() and not hole.signal_usable.any())
perturbed=m.copy();perturbed.loc[perturbed.date.eq(pd.Timestamp('2023-11-22')),'high']=0
bad=aggregate_bars(perturbed,cal,'weekly',**params);affected=bad.loc[bad.period_end.eq(pd.Timestamp('2023-11-24'))]
check('invalid_field_cannot_complete',affected.invalid_session_count.iloc[0]==1 and not affected.complete.any() and affected.status.iloc[0]=='INVALID_FIELDS')
zero=m.copy();zero['volume']=0
z=aggregate_bars(zero,cal,'weekly',**params)
check('all_zero_volume_observations_retained',z.complete.all() and z.volume.eq(0).all() and z.zero_volume_sessions.eq(z.expected_session_count).all() and not z.execution_ready.any())
partial=aggregate_bars(m,cal,'weekly',snapshot_id=receipt['snapshot_id'],data_through_session='2023-11-22',partial='drop')
check('partial_drop_returns_only_complete',partial.complete.all() and not partial.period_end.eq(pd.Timestamp('2023-11-24')).any())
for file in OUT.glob('*.json'):json.loads(file.read_text(),parse_constant=lambda x:(_ for _ in ()).throw(ValueError(x)))
result={'status':'PASS','checks':checks,'total_checks':len(checks),'first_batch_frozen_hashes_unchanged':True,
    'main_code_receipt_match':True,'scope':'output readback plus explicit missing-week/invalid-field/zero-volume perturbations'}
(OUT/'independent_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS','checks':len(checks)}))
