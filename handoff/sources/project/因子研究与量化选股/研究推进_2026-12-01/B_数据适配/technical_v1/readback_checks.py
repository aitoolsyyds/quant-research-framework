"""Output/timing readback and cross-frequency omitted-period tests."""
import hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
from calculator import calculate_rsi
OUT=Path(__file__).resolve().parent
receipt=json.loads((OUT/'execution_receipt.json').read_text())
checks={}
def check(n,b):assert bool(b),n;checks[n]='PASS'
check('code_matches_receipt',all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==h for p,h in receipt['code_sha256'].items()))
check('prior_files_unchanged',all(hashlib.sha256(Path(p).read_bytes()).hexdigest()==h for p,h in json.loads((OUT/'frozen_input_bindings.json').read_text()).items()))
values=pd.read_parquet(OUT/'indicator_values.parquet')
check('keys_unique',not values.duplicated(['security_id','input_frequency','input_period_id','snapshot_id']).any())
check('range_0_100',values.raw_rsi.dropna().between(0,100).all())
check('warmup_missing_reason',values.loc[values.raw_rsi.isna(),'missing_reason'].ne('').all())
check('numeric_reason_empty',values.loc[values.raw_rsi.notna(),'missing_reason'].eq('').all())
check('availability_after_observation',(values.loc[values.raw_rsi.notna(),'indicator_available_at']>values.loc[values.raw_rsi.notna(),'observation_at']).all())
check('no_scores_or_future_fields',not any(x in values for x in ['score','direction','forward_return','future_return','label']))
calpath=next(p for p in receipt['source_bindings'] if p.endswith('XNAS_alias_schedule_1971_2026.csv.gz'))
cal=pd.read_csv(calpath).rename(columns={'close':'close_at'});cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
for freq in ['daily','weekly','monthly']:
 bars=pd.read_parquet(OUT.parent/'frequency_v1'/f'{freq}_bars.parquet')
 sample=bars.loc[bars.ticker.eq('MSFT')&bars.complete].sort_values('period_end').iloc[30:90].copy()
 # Choose a 60-period uninterrupted source range;check the returned grid preserves it.
 allcalc=calculate_rsi(sample,cal,freq,scoring_at='1997-01-01T00:00:00Z')
 check(freq+'_early_clock_blocks_all',not allcalc.usable_at_scoring.any() and allcalc.raw_rsi.notna().any())
 source_date=sample.iloc[20].period_end
 removed=sample.loc[sample.period_end.ne(source_date)]
 calc=calculate_rsi(removed,cal,freq)
 hole=calc.loc[calc.input_period_end.eq(source_date)]
 after=calc.loc[calc.input_period_end.gt(source_date)].reset_index(drop=True)
 check(freq+'_missing_period_reset',len(hole)==1 and hole.missing_reason.iloc[0]=='MISSING_BAR' and after.raw_rsi.iloc[:14].isna().all() and pd.notna(after.raw_rsi.iloc[14]))
 tainted=sample.copy();tainted['future_return']=999
 filtered=calculate_rsi(tainted,cal,freq,scoring_at='1997-01-01T00:00:00Z')
 check(freq+'_future_field_unused',not 'future_return' in filtered and filtered.raw_rsi.equals(allcalc.raw_rsi))
for p in OUT.glob('*.json'):json.loads(p.read_text(),parse_constant=lambda x:(_ for _ in ()).throw(ValueError(x)))
result={'status':'PASS','checks':checks,'total_checks':len(checks),'scope':'output readback,early-clock gating,and omitted daily/weekly/monthly periods;explicit perturbations not mixed into real output'}
(OUT/'independent_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':'PASS','checks':len(checks)}))
