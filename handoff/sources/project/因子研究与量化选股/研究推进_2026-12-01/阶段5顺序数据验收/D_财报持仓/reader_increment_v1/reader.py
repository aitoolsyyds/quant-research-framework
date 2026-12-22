"""Native-class raw financial fact reader. No factor/ratio/score/return operations."""
import importlib.util,json,re,sys,hashlib
from pathlib import Path
from datetime import datetime,timezone
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;ROOT=BASE.parents[3];BOARD=ROOT/'因子研究与量化选股'
sys.dont_write_bytecode=True
spec=importlib.util.spec_from_file_location('approved_financial_kernel',BASE/'repair_v1/financial_interface.py');kernel=importlib.util.module_from_spec(spec);spec.loader.exec_module(kernel)
VERSION='D5.reader.1';CONTROLS={'date','dimension','fiscalperiod','reportperiod'}
KEYS=['ticker','dimension','date','reportperiod','fiscalperiod']
def iso_day(value):
 if not isinstance(value,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',value):return False
 try:return pd.Timestamp(value).strftime('%Y-%m-%d')==value
 except ValueError:return False
class NativeFinancialReader:
 def __init__(self,*,source_frame=None,master=None,sessions=None,notices=None,overlay=None,index=None,source_path=None):
  self.fixture=source_frame is not None;self.frame=source_frame
  if not self.fixture:
   for binding in json.loads((P/'reader_input_manifest.json').read_text())['small_dependency_bindings']:
    dependency=Path(binding['path'])
    if dependency.stat().st_size!=binding['bytes'] or hashlib.sha256(dependency.read_bytes()).hexdigest()!=binding['sha256']:raise ValueError('reader metadata/kernel dependency binding mismatch')
  self.source_meta=json.loads((BASE/'source_footers.json').read_text())['fundamentals'];self.path=Path(source_path or self.source_meta['path'])
  self.cards={r['field']:r for r in json.loads((BASE/'field_demand.json').read_text()) if r['field'] not in CONTROLS}
  d=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
  self.master=master if master is not None else pd.read_csv(d/'security_master_native.csv',dtype=str,keep_default_na=False)
  self.sessions=sessions if sessions is not None else pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'})
  self.notices=notices if notices is not None else pd.read_csv(d/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False)
  self.overlay=overlay if overlay is not None else json.loads((d/'KHC_Assets_original_correction_overlay.json').read_text())
  self.index=index if index is not None else pd.read_csv(BASE/'financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
  if not self.fixture:self._verify_source()
 def _verify_source(self):
  meta=self.source_meta;f=pq.ParquetFile(self.path)
  if str(self.path.resolve())!=meta['path'] or self.path.stat().st_size!=meta['bytes'] or self.path.stat().st_mtime_ns!=meta['mtime_ns'] or f.metadata.num_rows!=meta['rows']:raise ValueError('frozen financial source binding mismatch')
 def _prepare(self,request):
  r=dict(request);r['_error']=None
  if not isinstance(r.get('request_id'),str) or not r['request_id']:r['_error']='invalid_request_id';return r
  if not re.fullmatch(r'SHARADAR:[1-9]\d*',str(r.get('security_id',''))):r['_error']='invalid_native_security_id';return r
  if r.get('dimension') not in ['ARY','ARQ','ART']:r['_error']='MR_or_unknown_dimension_not_historical_PIT';return r
  try:
   r['_clock']=pd.Timestamp(r['decision_at'])
   if pd.isna(r['_clock']) or r['_clock'].tzinfo is None:raise ValueError()
  except (ValueError,TypeError,KeyError):r['_error']='invalid_or_naive_decision_clock';return r
  fields=r.get('fields')
  if not isinstance(fields,list) or not fields or any(not isinstance(f,str) for f in fields) or len(set(fields))!=len(fields):r['_error']='invalid_field_list';return r
  r['_requested_controls']=sorted(set(fields)&CONTROLS)
  r['_numeric_fields']=[f for f in fields if f not in CONTROLS]
  if not r['_numeric_fields'] or any(f not in self.cards for f in r['_numeric_fields']):r['_error']='unsupported_or_control_only_field_request';return r
  n=r.get('history_count',1)
  if type(n) is not int or n<1:r['_error']='invalid_required_fiscal_period_count';return r
  r['history_count']=n
  if r.get('expected_reportperiod') is not None and not iso_day(r['expected_reportperiod']):r['_error']='invalid_expected_reportperiod';return r
  m=self.master.loc[self.master.security_id.eq(r['security_id'])]
  if m.empty:r['_error']='native_metadata_not_found';return r
  if m.ticker.nunique()!=1 or m.currency.nunique()!=1 or not m.currency.iloc[0]:r['_error']='ambiguous_native_metadata_or_currency';return r
  ticker=m.ticker.iloc[0]
  if self.master.loc[self.master.ticker.eq(ticker),'security_id'].nunique()!=1:r['_error']='ticker_maps_multiple_native_classes';return r
  if r.get('expected_ticker') is not None and r['expected_ticker']!=ticker:r['_error']='expected_native_ticker_mismatch';return r
  if r.get('expected_currency') is not None and r['expected_currency']!=m.currency.iloc[0]:r['_error']='expected_snapshot_currency_mismatch';return r
  r['_ticker']=ticker;r['_master']=m
  if not self.fixture and self.index.loc[self.index.ticker.eq(ticker) & self.index.dimension.eq(r['dimension'])].empty:r['_error']='no_direct_native_financial_source_no_bridge_applied'
  return r
 def query_plan(self,requests):
  prepared=[self._prepare(r)for r in requests];valid=[r for r in prepared if not r['_error']]
  cols=sorted(set(KEYS+['lastupdated']+[f for r in valid for f in r['_numeric_fields']]))
  f=pq.ParquetFile(self.path) if not self.fixture else None
  estimate=sum(f.metadata.row_group(i).column(j).total_compressed_size for i in range(f.num_row_groups) for j,n in enumerate(f.schema.names) if n in cols) if f else 0
  return {'reader_version':VERSION,'fixture_only':self.fixture,'projected_columns':cols,'native_tickers':sorted({r['_ticker']for r in valid}),'dimensions':sorted({r['dimension']for r in valid}),'maximum_filing_date':max(r['_clock'].tz_convert('UTC').strftime('%Y-%m-%d') for r in valid) if valid else None,'projected_compressed_bytes_upper_bound':estimate,'estimate_is_not_measured_disk_IO':True,'predicate':'ticker IN native_tickers AND dimension IN dimensions AND date<=maximum_filing_date','no_entire_source_copy':True,'request_count':len(requests)}
 def read(self,requests,*,query_evidence_path=None):
  if not isinstance(requests,list):raise ValueError('request list required')
  if any(not isinstance(r,dict) or not isinstance(r.get('request_id'),str) or not r['request_id'] for r in requests):raise ValueError('unique nonempty string request_id required')
  ids=[r.get('request_id')for r in requests]
  if len(ids)!=len(set(ids)):raise ValueError('duplicate request_id; cannot preserve unique request keys')
  prepared=[self._prepare(r)for r in requests];valid=[r for r in prepared if not r['_error']];plan=self.query_plan(requests)
  if query_evidence_path:Path(query_evidence_path).write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n')
  if not valid:frame=pd.DataFrame(columns=plan['projected_columns'])
  elif self.fixture:
   frame=self.frame.copy()
   for c in plan['projected_columns']:
    if c not in frame:frame[c]=''
   frame=frame.loc[frame.ticker.isin(plan['native_tickers']) & frame.dimension.isin(plan['dimensions']) & frame.date.le(plan['maximum_filing_date']),plan['projected_columns']]
  else:
   self._verify_source()
   frame=pq.read_table(self.path,columns=plan['projected_columns'],filters=[('ticker','in',plan['native_tickers']),('dimension','in',plan['dimensions']),('date','<=',plan['maximum_filing_date'])]).to_pandas()
  self.last_projection=frame.copy();output=[]
  for r in prepared:
   result={k:r.get(k) for k in ['request_id','security_id','dimension','decision_at','fields','history_count','expected_reportperiod']};result.update(reader_version=VERSION,records=[],excluded_sources=[],history_status=None,metadata_contract={'issuer_scope':'native_reported_entity_attached_to_direct_class_source; not allocated class amounts','currency_basis':'metadata_snapshot_only_no_historical_currency_proof_or_FX_conversion','bridge_policy':'direct native only; no relatedticker/CIK bridge, including no extension of old assets-only bridges','period_controls':'filing_date/date, reportperiod, dimension and fiscalperiod always retained'})
   if r['_error']:result.update(status='ISOLATED_REQUEST',reason=r['_error']);output.append(result);continue
   local=frame.loc[frame.ticker.eq(r['_ticker']) & frame.dimension.eq(r['dimension'])].reset_index(drop=True)
   if local.empty:result.update(status='ISOLATED_REQUEST',reason='no_source_observation_before_requested_filing_cutoff');output.append(result);continue
   cards=[self.cards[f]for f in r['_numeric_fields']];notes=self.notices.loc[self.notices.permaticker.astype(str).eq(r['security_id'].split(':')[1])] if not self.notices.empty else self.notices
   normalized=kernel.normalize_facts(local,cards,r['_master'],self.sessions,r['_clock'],notes,self.overlay)
   for i,row in enumerate(normalized):
    raw=local.iloc[i//len(cards)];row['source_ref']={'path':'ARTIFICIAL_FIXTURE' if self.fixture else str(self.path),'source_key':{k:str(raw[k])for k in ['ticker','dimension','date','reportperiod']},'source_column':row['field'],'binding':'source_footers.json + original audited parquet hash' if not self.fixture else 'explicit artificial fixture','original_fiscalperiod':str(raw.fiscalperiod),'source_lastupdated':str(raw.get('lastupdated',''))}
    if row['available_at'] is None or pd.Timestamp(row['available_at'])>r['_clock']:result['excluded_sources'].append({k:row[k]for k in ['field','status','filing_date','reportperiod','available_at','source_ref']})
   selected=kernel.select_vintages(normalized)
   for row in selected:
    if row['status']=='ambiguous_latest_vintage':row['conflicting_source_refs']=[x['source_ref']for x in normalized if all(x[k]==row[k]for k in ['security_id','dimension','reportperiod','filing_date','field'])]
   periods=sorted({x['reportperiod']for x in selected},reverse=True)
   expected=r.get('expected_reportperiod')
   relevant_periods=[p for p in periods if expected is None or p<=expected][:r['history_count']]
   earliest=min(relevant_periods) if relevant_periods else expected
   unclocked=[x for x in normalized if x['available_at'] is None and x['status']=='availability_outside_calendar' and iso_day(x['filing_date']) and x['filing_date']<=r['_clock'].tz_convert('UTC').strftime('%Y-%m-%d') and (earliest is None or x['reportperiod']>=earliest) and (expected is None or x['reportperiod']<=expected)]
   if unclocked:
    result.update(status='ISOLATED_REQUEST',reason='relevant_source_availability_unresolved',history_status='availability_outside_calendar',unresolved_source_timing=[{k:x[k]for k in ['field','status','filing_date','reportperiod','source_ref']}for x in unclocked]);output.append(result);continue
   if expected:
    if expected not in periods:result.update(status='ISOLATED_REQUEST',reason='expected_reportperiod_not_available',history_status='expected_reportperiod_not_available');output.append(result);continue
    periods=[p for p in periods if p<=expected]
   chosen=periods[:r['history_count']]
   result['records']=[x for x in selected if x['reportperiod']in chosen];result['selected_reportperiods']=chosen
   result['source_selection_audit']=[]
   for source in normalized:
    if source['available_at'] is None or pd.Timestamp(source['available_at'])>r['_clock']:continue
    matching=[x for x in selected if all(x[k]==source[k]for k in ['security_id','dimension','reportperiod','field'])]
    latest=matching[0] if matching else None
    why='outside_requested_history' if source['reportperiod'] not in chosen else ('superseded_available_filing' if latest and source['filing_date']<latest['filing_date'] else '')
    if why:result['source_selection_audit'].append({'reason':why,'field':source['field'],'source_ref':source['source_ref']})
   if not chosen:result.update(status='ISOLATED_REQUEST',reason='no_fact_available_at_decision',history_status='no_available_history');output.append(result);continue
   representatives=[next(x for x in result['records']if x['reportperiod']==p)for p in chosen]
   cadence='ARY' if r['dimension']=='ARY' else 'ARQ'
   # ART financial values stay ART; only its quarterly observation cadence uses Q validation.
   history=[{'security_id':x['security_id'],'currency':x['currency'],'dimension':cadence,'fiscalperiod':x['fiscalperiod'],'reportperiod':x['reportperiod']}for x in representatives]
   ok,history_reason=kernel.validate_history(history,cadence,r['history_count'])
   result['history_status']='valid_requested_fiscal_history' if ok else history_reason
   result['field_states']={f:sorted({x['status']for x in result['records']if x['field']==f})for f in r['_numeric_fields']}
   usable=ok and all(x['status']=='valid_native_fact'for x in result['records'])
   result.update(status='READY_NATIVE_HISTORY' if usable else 'LOCAL_ISOLATED_HISTORY',reason='' if usable else ('latest_or_selected_fact_invalid' if ok else history_reason));output.append(result)
  return {'interface_version':VERSION,'kernel_version':kernel.VERSION,'request_count':len(requests),'result_count':len(output),'results':output,'query_receipt':{**plan,'filtered_source_rows_returned':len(frame),'finished_at_utc':datetime.now(timezone.utc).isoformat()},'values_are_raw_financial_facts_not_features':True}
