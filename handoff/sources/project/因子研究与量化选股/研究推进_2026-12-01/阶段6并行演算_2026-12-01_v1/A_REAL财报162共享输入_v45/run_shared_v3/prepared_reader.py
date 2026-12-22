"""A45 small prepared-input reader. No G5/source access and no factor formulas.

Actual publication timestamps remain NULL. available_at from D5 is exposed as
assumed_available_at, never as a true historical publication/vintage proof.
"""
from pathlib import Path
import json,io,hashlib,importlib.util,sys
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq
VERSION='A45.G5_PREPARED_NATIVE_FACTS.1'
class PreparedReader:
 def __init__(self,root=None):
  self.root=Path(root or Path(__file__).resolve().parent);self.reads=[]
  quality_source=Path(__file__).resolve().parent.parent/'quality_policy.py';quality_spec=importlib.util.spec_from_file_location('A45_quality_policy',quality_source);quality_module=importlib.util.module_from_spec(quality_spec);quality_spec.loader.exec_module(quality_module);self.classify=quality_module.classify
  self.manifest=json.loads(self._read(self.root/'prepared_manifest.json'))
  if self.manifest['status']!='COMPLETE_SHARED_INPUT_PROJECTION_NOT_FACTOR_RESULT':raise ValueError('INCOMPLETE_INPUT')
  source=Path(__file__).resolve().parents[3]/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py'
  raw=self._read(source);assert hashlib.sha256(raw).hexdigest()=='514e753fa8efab39a2b28e524f5ce39e6040f3a64d30e002c40945935de45a29'
  saved=sys.path[:];s=importlib.util.spec_from_file_location('A45_pure_selector',source);k=importlib.util.module_from_spec(s);s.loader.exec_module(k);sys.path[:]=saved;self.k=k
  facts=[];quality=[];self.locators={}
  for part in self.manifest['parts']:
   for file in part['files']:
    data=self._read(Path(file['path']),file);t=pq.read_table(pa.BufferReader(data));(facts if file['kind']=='facts'else quality).append(t)
   for ordinal in part['ordinals']:self.locators[ordinal]=dict(part_id=part['part_id'],committed_source_references=part['source_references'])
  self.facts=pa.concat_tables(facts);qt=pa.concat_tables(quality);self.quality={r['parquet_physical_ordinal']:r for r in qt.to_pylist()};assert set(self.quality)==set(self.facts['parquet_physical_ordinal'].to_pylist())
  refs={Path(x['output']).name:x for x in self.manifest['references']}
  def ref(name):r=refs[name];return self._read(Path(r['output']),r)
  self.master=pd.read_csv(io.BytesIO(ref('security_master_selected.csv')),dtype=str,keep_default_na=False)
  self.notices=pd.read_csv(io.BytesIO(ref('nonreliance_selected.csv')),dtype=str,keep_default_na=False)
  self.sessions=pd.read_csv(io.BytesIO(ref('sessions.csv'))).rename(columns={'close':'close_at'})
  self.overlay=json.loads(ref('KHC_assets_overlay.json'));self.cards=json.loads(self._read(self.root/'field_contracts.json'))
 def _read(self,path,pin=None):
  data=Path(path).read_bytes();self.reads.append(dict(path=str(path),bytes=len(data)))
  if pin and (len(data)!=pin['bytes']or hashlib.sha256(data).hexdigest()!=pin['sha256']):raise ValueError('PREPARED_INPUT_DRIFT')
  return data
 def history(self,*,security_id,dimension,fields,decision_at,required_periods=None):
  clock=pd.Timestamp(decision_at)
  if clock.tzinfo is None:raise ValueError('TIMEZONE_REQUIRED')
  if clock>pd.Timestamp('2021-01-04T21:00:00Z'):raise ValueError('OUTSIDE_PREPARED_CLOCK_SCOPE')
  if dimension not in ('ARY','ARQ'):raise ValueError('ARY_OR_ARQ_REQUIRED_NO_ART_SUBSTITUTION')
  if security_id not in {'SHARADAR:'+str(x)for x in self.manifest['targets'].values()}:raise ValueError('OUTSIDE_TARGET_SCOPE')
  if not fields or not set(fields)<=set(self.manifest['fields']):raise ValueError('UNPREPARED_FIELD_IS_UNKNOWN_NOT_NULL')
  native=int(security_id.split(':')[-1]);rows=[r for r in self.facts.to_pylist()if r['native_security_id']==native and r['dimension']==dimension]
  cards=[dict(field=f,unit=self.cards[f]['normalized_unit'],description=self.cards[f]['unit_role'])for f in fields]
  normalized=[]
  if rows:
   frame=pd.DataFrame([{**r,**{f:str(r[f])if r[f]is not None else None for f in fields},**{f:r[f].isoformat()if r[f]is not None else None for f in ('date','reportperiod')}}for r in rows])
   normalized=self.k.normalize_facts(frame,cards,self.master,self.sessions,decision_at,self.notices,self.overlay)
   for index,rec in enumerate(normalized):
    row=rows[index//len(cards)];q=self.quality[row['parquet_physical_ordinal']];f=rec['field'];control=all(q[c]==0 and q['domain__'+c]==0 for c in ('ticker','dimension','date','reportperiod','fiscalperiod'))
    state=self.classify(row[f],q[f],q['domain__'+f],control_ok=control,native_ok=row['native_key_state']=='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',context_bits=row['row_issue_mask'])
    if state.startswith('HELD'):rec.update(value=None,status=state)
    rec.update(source_quality_state=state,parse_code=q[f],domain_code=q['domain__'+f],parquet_physical_ordinal=row['parquet_physical_ordinal'],source_row_group=row['source_row_group'],source_row_offset=row['source_row_offset'],prepared_locator=self.locators[row['parquet_physical_ordinal']])
  selected=self.k.select_vintages(normalized)
  # A relevant unclocked candidate cannot be silently treated as historical absence.
  unclocked=[r for r in normalized if r['available_at']is None]
  for r in selected:
   if any(x['field']==r['field']and(x['reportperiod']==r['reportperiod']or x['reportperiod']is None)for x in unclocked):r.update(value=None,status='HELD_UNCLOCKED_RELEVANT_VINTAGE_NO_FALLBACK')
  for r in selected+unclocked:
   r['assumed_available_at']=r.pop('available_at');r['published_at']=None;r['available_at']=None;r['input_interface_version']=VERSION
  report={'status':'PREPARED_NATIVE_INPUT_CONTEXT_NOT_FACTOR_RESULT','security_id':security_id,'dimension':dimension,'decision_at':clock.isoformat(),'facts':selected,'unclocked_candidates':unclocked,'history_status':'NOT_REQUESTED','actual_publication_unknown':True,'currency_status':'current_master_snapshot_not_historical_currency_proof'}
  if required_periods is not None:
   per={r['reportperiod']:r for r in selected};chosen=sorted(per.values(),key=lambda r:r['reportperiod'])[-required_periods:]
   ok,why=self.k.validate_history(chosen,dimension,required_periods);report.update(history_status='COMPLETE_PERIOD_STRUCTURE'if ok else'HELD_'+why,history_periods=[r['reportperiod']for r in chosen])
  return report
