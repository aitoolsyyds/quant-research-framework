"""Opt-in overlay reader;frozen64buckets unchanged,duplicate/conflict fail closed."""
import sys
from pathlib import Path
import pandas as pd
from build_overlay import OUT,B,STORE,read,sha,load
sys.dont_write_bytecode=True

def combine_history(base,extra,permaticker):
 """No silent de-duplication,including same source ordinal repeated at another date."""
 for d in [base,extra]:
  if len(d) and not d.permaticker.eq(permaticker).all():raise ValueError('wrong native class in merge input')
 merged=pd.concat([base,extra],ignore_index=True,sort=False)
 if not merged.empty:
  dates=pd.to_datetime(merged.date).dt.normalize()
  if merged.assign(_date=dates).duplicated(['permaticker','_date']).any() or merged.source_row_id.duplicated().any():raise ValueError('base/overlay duplicate or conflicting source history')
 return merged.sort_values(['date','source_row_id']).reset_index(drop=True)

def read_history(permaticker,*,start=None,end=None,signal_at=None,root=OUT):
 root=Path(root);state=read(root/'run_manifest.json')
 if state.get('status')!='COMPLETE' or not state.get('data_complete'):raise RuntimeError('overlay incomplete,consumption forbidden')
 if not state.get('validation_sha256') or sha(root/'validation.json')!=state['validation_sha256']:raise RuntimeError('overlay validation binding changed')
 for name,field in [('mapping_contract.json','mapping_sha256'),('input_bindings.json','input_binding_sha256'),('ordinary_price_overlay.parquet','overlay_sha256')]:
  if sha(root/name)!=state[field]:raise RuntimeError('overlay binding changed')
 guard=load('ordinary_overlay_exact_guard',B/'size_adapter_v1_1/adapter.py');pid=guard.exact_native_integer(permaticker)
 clock=None if signal_at is None else pd.Timestamp(signal_at)
 if clock is not None and (pd.isna(clock) or clock.tzinfo is None):raise ValueError('signal_at requires nonmissing timezone-aware clock')
 if start is not None and end is not None and pd.Timestamp(start)>pd.Timestamp(end):raise ValueError('invalid date bounds')
 bindings=read(root/'input_bindings.json')['files'];bound=bindings[str(STORE/'manifest.json')]
 if sha(STORE/'manifest.json')!=bound['sha256']:raise RuntimeError('base store manifest changed')
 store=load('ordinary_overlay_base_reader',B/'full_daily_v1/daily_store.py');base=store.read_security(STORE,pid,start=start,end=end,signal_at=clock)
 extra=pd.read_parquet(root/'ordinary_price_overlay.parquet');extra=extra.loc[extra.permaticker.eq(pid)].copy()
 if start is not None:extra=extra.loc[pd.to_datetime(extra.date).ge(pd.Timestamp(start))]
 if end is not None:extra=extra.loc[pd.to_datetime(extra.date).le(pd.Timestamp(end))]
 extra['available_by_signal']=False if clock is None else extra.available_at.notna()&extra.available_at.le(clock);extra['execution_ready']=False
 merged=combine_history(base,extra,pid);merged.attrs=base.attrs.copy();mapping=next((r for r in read(root/'mapping_contract.json')['mappings'] if r['permaticker']==pid),None)
 merged.attrs.update(overlay_version='missing-prices-overlay-v1',overlay_rows_returned=len(extra),old_store_unchanged=True,ordinary_scope_start=None if mapping is None else mapping['ordinary_observation_start'],preseparation_rows_not_assigned_to_common=True,raw_observations_not_execution=True)
 return merged

def ordinary_prices_asof(permaticker,as_of,*,start=None,end=None,fields=('close',),root=OUT):
 bits={'open':0,'high':1,'low':2,'close':3,'volume':4,'closeadj':5,'closeunadj':6}
 if not fields or set(fields)-set(bits):raise ValueError('unsupported purpose price fields')
 clock=pd.Timestamp(as_of)
 if pd.isna(clock) or clock.tzinfo is None:raise ValueError('as_of requires nonmissing aware clock')
 d=read_history(permaticker,start=start,end=end,signal_at=clock,root=root);before=len(d);result=d.loc[d.available_by_signal].copy();mask=(1<<8)|(1<<9)
 for field in fields:mask|=1<<bits[field]
 if set(fields)&{'open','high','low'}:mask|=1<<7
 result['purpose_field_quality_ready']=(result.field_issue_mask.astype('uint16')&mask)==0;result.attrs=d.attrs.copy();result.attrs.update(unavailable_rows_excluded=before-len(result),as_of=clock.isoformat(),quality_is_not_tradability=True)
 return result
