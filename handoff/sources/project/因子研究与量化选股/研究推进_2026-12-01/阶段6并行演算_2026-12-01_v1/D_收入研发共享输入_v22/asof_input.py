"""Thin in-memory raw-input selection with accepted D5.1.1; no factor operators/I/O."""
import importlib.util,sys
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;RUN=P.parents[1]
KPATH=RUN/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py'
spec=importlib.util.spec_from_file_location('D22_pinned_D5_1_1',KPATH);kernel=importlib.util.module_from_spec(spec);sys.modules[spec.name]=kernel;spec.loader.exec_module(kernel)
def available_history(frame,quality,master,sessions,clock,notices,cards,fields):
 if set(fields)-{'revenue','revenueusd','rnd'}or not fields:raise ValueError('not adopted sourcefields')
 if len(frame)>1000:raise ValueError('per-entity inputselection max1000rows; caller streams acceptedcache')
 if not frame.dimension.eq('ARY').all():raise ValueError('ARY only')
 if frame.ticker.nunique()!=1:raise ValueError('singleentity projection required')
 for r in frame.itertuples():
  matches=master.loc[master.ticker.eq(r.ticker)]
  if len(matches)!=1 or r.resolved_security_id!=matches.security_id.iloc[0]or r.identity_resolution!='DIRECT_UNIQUE_NATIVE_TICKER':raise ValueError('nativeidentity/context unresolved')
 prepared=frame.copy()
 for f in ['date','reportperiod','calendardate','lastupdated']:
  if f in prepared:prepared[f]=prepared[f].map(lambda x:str(x)if x is not None else'')
 normalized=kernel.normalize_facts(prepared,[{'field':f,'unit':cards[f]['normalized_unit'],'description':cards[f]['unit_role']}for f in fields],master,sessions,clock,notices,None)
 for i,r in enumerate(normalized):
  src=frame.iloc[i//len(fields)];q=quality[int(src.parquet_physical_ordinal)];f=r['field'];controls=['ticker','dimension','date','reportperiod','fiscalperiod'];bad=[x for x in controls if q[x]!=0 or q['domain__'+x]!=0]
  if bad:r.update(status='rejected_control_quality_'+','.join(bad),value=None)
  elif q[f]>=4:r.update(status='rejected_field_quality_'+str(q[f]),value=None)
  elif q['domain__'+f]:r.update(status='rejected_field_domain_'+str(q['domain__'+f]),value=None)
  elif q[f]in (1,2,3):r.update(status='missing_source',value=None)
  r.update(source_ref={'cache_source_part_index':int(src.source_part_index),'parquet_physical_ordinal':int(src.parquet_physical_ordinal),'source_column':f},quality_enum=q[f],quality_domain=q['domain__'+f],published_at=None,actual_available_at=None,assumed_available_at=r['available_at'],availability_basis='D5_STRICT_NEXT_SESSION_ASSUMPTION_NOT_ACTUAL_PUBLICATION',value_currency_basis='USD'if f=='revenueusd'else'NATIVE_REPORTING_CURRENCY',currency_snapshot=r['currency'])
 selected=kernel.select_vintages(normalized)
 return {'status':'RAW_INPUT_HISTORY_ONLY','selected':selected,'all_vintages':normalized,'model_six_month_clock':'notappliedhere; downstreamadoptedcohortprocessor mustjointlyenforce modelmonth afterinputacceptance','formula_values':0}
