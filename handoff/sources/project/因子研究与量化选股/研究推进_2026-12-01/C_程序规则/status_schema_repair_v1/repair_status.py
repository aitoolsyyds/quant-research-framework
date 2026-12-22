"""Evidence-bound serialization recovery only. No wealth model, label builder or statistics invoked."""
from pathlib import Path
from collections import Counter
from datetime import datetime,timezone
import argparse,ast,csv,hashlib,io,json,sqlite3,sys,traceback
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from fixed_status_writer import CORE_COLUMNS,STATUS_COLUMNS,BOOL_COLUMNS,INT_COLUMNS,FLOAT_COLUMNS,typed_frame
ROOT=Path(__file__).resolve().parent;BASE=ROOT.parents[3];R=BASE/'因子研究与量化选股'
C=ROOT.parent/'implementation_v2';SOURCE=C/'runs/first_pair_native_2010_2025_v1'
D=R/'研究推进_2026-12-01/D_首批指标计算/statistical_report_v1/status_csv_audit_v1'
CONTRACT=R/'中控/新中控接手_2026-12-01/首批正式执行合同_v1.json'
ROUTE='verified_cash_right_held_to_fixed_horizon'
KEY=['period_id','security_id','horizon_id']

def sha(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  while block:=f.read(1024*1024):h.update(block)
 return h.hexdigest()
def dump(path,obj):Path(path).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def ref(path):return {'path':str(Path(path).resolve()),'bytes':Path(path).stat().st_size,'sha256':sha(path)}
def require(ok,message):
 if not ok:raise ValueError(message)
def tokens_hash(rows):return hashlib.sha256(json.dumps(rows,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()

def frozen_source_evidence(summary,connection):
 hashes={name:sha(C/name) for name in ['pipeline.py','kernels.py','wealth_guard.py','legacy_kernels.py']}
 require(hashes==summary['source_code_sha256'],'frozen source differs from actual D audit')
 state=json.loads((SOURCE/'state.json').read_text())
 require(hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest()==state['implementation_sha256'],'source code bundle differs from actual formal run')
 table=[row[1] for row in connection.execute('PRAGMA table_info(plans)')]
 require(table==CORE_COLUMNS[:6],'SQLite plans SELECT * column order differs')
 # Record actual field-creation statements; no execution of any wealth kernel.
 operations={}
 for file,function,variable in [('legacy_kernels.py','wealth_candidates','out'),('wealth_guard.py','safe_wealth','status'),('legacy_kernels.py','apply_verified_cash_rights','status')]:
  text=(C/file).read_text();node=next(x for x in ast.parse(text).body if isinstance(x,ast.FunctionDef) and x.name==function);writes=[]
  for assignment in ast.walk(node):
   if not isinstance(assignment,ast.Assign):continue
   for target in assignment.targets:
    if isinstance(target,ast.Subscript) and (isinstance(target.value,ast.Name) and target.value.id==variable or isinstance(target.value,ast.Attribute) and isinstance(target.value.value,ast.Name) and target.value.value.id==variable):
     writes.append({'line':assignment.lineno,'target':ast.unparse(target),'rhs':ast.unparse(assignment.value)})
  operations[file+':'+function]=sorted(writes,key=lambda x:x['line'])
 cash=operations['legacy_kernels.py:apply_verified_cash_rights']
 require([x['target'] for x in cash]==["status.loc[idx, 'valuation_status']","status.loc[idx, 'missing_reason']","status.loc[idx, 'exit_wealth']","status.loc[idx, 'entry_wealth']","status.loc[idx, 'route']"],'cash branch has unsupported status field operations')
 require(cash[-1]['rhs']==repr(ROUTE),'route branch literal changed')
 pipeline=(C/'pipeline.py').read_text();require("ORDER BY security_id,horizon_id" in pipeline and "status.to_csv(status_path,mode='a',header=header,index=False)" in pipeline,'original ordering/write contract changed')
 # Reproduce only pandas column propagation, using metadata placeholders, not real wealth computation.
 original=pd.DataFrame([['']*30],columns=CORE_COLUMNS);updated=original.assign(route=ROUTE)
 original.loc[updated.index,updated.columns]=updated
 require(original.columns.tolist()==STATUS_COLUMNS,'optional route propagation no longer appends last')
 return {'status':'SOURCE_DERIVED_TWO_ORDERS_ONLY_WITH_FULL_DATA_CORROBORATION','source_code':hashes,'source_run_state':ref(SOURCE/'state.json'),'staged_plan_columns':table,'operations':operations,'ordered_derivation':['plans fixed ordered 6 columns from COLUMNS[plans] and SQLite table schema','wealth_candidates appends permaticker then entry_date/exit_date; quote merges add named entry and exit price/volume columns','subsequent explicit assignments append cash, flags, status/reason, times, wealth, currency/policy/source and unit quantities','wealth_guard appends buyer_relationship_metadata_rows and unit_error; updated frame introduces route only after existing prefix','only successful cash branch creates route, no prefix columns are permuted; original writer appended each current frame without fixed schema'],'core30_order':CORE_COLUMNS,'route31_order':STATUS_COLUMNS,'same_width_permutation_check':'static pinned creation/merge order plus every-row field/type/time/native ID/quote/value and label reconciliation; not width-only','original_per_chunk_dataframe_columns_log_exists':False,'boundary':'Source-derived unique schemas, not fabricated historical columns logs; recovery stops on any code/chunk/field discrepancy'}

def inspect_fields(frame,labels,plans,quotes,contract,period):
 require(frame[KEY].equals(labels[KEY]) and frame[KEY].equals(plans[KEY]),'status/label/staged plan keys or order differ')
 require(not frame.duplicated(KEY).any(),'duplicate status key')
 typed=typed_frame(frame.to_dict('records'))
 require(('SHARADAR:'+typed.permaticker.astype(str)).eq(frame.security_id).all(),'native ID position/value mismatch')
 require(typed.normalized_shares.eq(1).all() and typed.split_quantity_multiplier.eq(1).all(),'normalized quantities shifted')
 require(typed.buyer_relationship_metadata_rows.ge(0).all(),'buyer metadata integer shifted')
 require(frame.currency.eq('USD').all() and frame.source_evidence_ref.eq(contract['snapshot_id']).all(),'currency/source field shifted')
 require(frame.valuation_policy_id.eq('sharadar_simple_same_snapshot_dividend_v1_candidate').all(),'policy field shifted')
 for column in ['signal_available_at','expected_entry_at','expected_exit_at','entry_at','exit_at']:
  a=pd.to_datetime(frame[column],utc=True);b=pd.to_datetime(labels[column],utc=True)
  require(a.eq(b).all(),'time field not the original label time: '+column)
  if column in plans:require(a.eq(pd.to_datetime(plans[column],utc=True)).all(),'time field differs from staged plan: '+column)
 require(pd.to_datetime(frame.expected_entry_at,utc=True).dt.strftime('%Y-%m-%d').eq(frame.entry_date).all() and pd.to_datetime(frame.expected_exit_at,utc=True).dt.strftime('%Y-%m-%d').eq(frame.exit_date).all(),'planned entry/exit date columns shifted')
 expected_clock=next(x['signal_available_at'] for x in contract['schedule'] if x['period_id']==period)
 require(pd.to_datetime(frame.signal_available_at,utc=True).eq(pd.Timestamp(expected_clock)).all(),'signal clock changed')
 # Every price and zero-volume field independently cross-checks the original indexed quote table.
 require(quotes[KEY].equals(frame[KEY]),'quote lookup key order mismatch')
 for column in ['entry_price','exit_price']:
  actual=typed[column].to_numpy(dtype=float,na_value=np.nan);expected=quotes[column].to_numpy(dtype=float)
  require(np.array_equal(actual,expected,equal_nan=True),'price field position/value mismatch: '+column)
 for column in ['entry_zero_volume','exit_zero_volume']:
  expected=pd.array(quotes[column].map(lambda x:None if pd.isna(x) else bool(x)),dtype='boolean')
  require(typed[column].array.equals(expected),'Boolean quote field shifted: '+column)
 allowed=['accepted_economic_wealth','action_unresolved','missing_quote','delisted_unresolved','suspended','matured_missing']
 require(frame.valuation_status.isin(allowed).all(),'unknown/shuffled valuation status')
 due=pd.to_datetime(labels.expected_exit_at,utc=True).le(pd.to_datetime(labels.label_as_of,utc=True))
 label_status=frame.valuation_status.replace({'accepted_economic_wealth':'valid'});label_status.loc[~due]='not_matured'
 require(label_status.eq(labels.label_status).all(),'status-to-existing-label relation differs')
 valid=labels.label_status.eq('valid');accepted=frame.valuation_status.eq('accepted_economic_wealth')
 require(typed.loc[accepted,'entry_wealth'].gt(0).all() and typed.loc[accepted,'exit_wealth'].ge(0).all(),'accepted wealth fields invalid')
 require(typed.loc[~accepted,['entry_wealth','exit_wealth']].isna().all().all(),'rejected wealth became numeric')
 old_returns=pd.to_numeric(labels.forward_return.replace('',np.nan),errors='raise')
 require(old_returns.loc[~valid].isna().all(),'original invalid label unexpectedly numeric')
 # Read-only arithmetic identity; never emits or replaces any economic wealth or return.
 implied=typed.loc[valid,'exit_wealth'].to_numpy(float)/typed.loc[valid,'entry_wealth'].to_numpy(float)-1
 error=np.abs(implied-old_returns.loc[valid].to_numpy(float));maximum=float(error.max()) if len(error) else 0.
 require(np.allclose(implied,old_returns.loc[valid],rtol=2e-12,atol=2e-12),'wealth fields fail original label identity')
 require(typed.cash_per_normalized_share.ge(0).all(),'cash metadata shifted')
 return int(valid.sum()),maximum

LINEAGE_SCHEMA=pa.schema([('period_id',pa.string()),('security_id',pa.string()),('horizon_id',pa.string()),('source_path',pa.string()),('source_data_row',pa.int64()),('source_physical_line_start',pa.int64()),('source_physical_line_end',pa.int64()),('source_chunk_index',pa.int32()),('source_chunk_row',pa.int32()),('source_width',pa.int16()),('source_schema_id',pa.string()),('source_fields_in_order',pa.list_(pa.string())),('route_column_was_present',pa.bool_()),('route_value',pa.string()),('core30_tokens_sha256',pa.string()),('source_record_tokens_sha256',pa.string()),('view_path',pa.string()),('view_data_row',pa.int64())])

def repair(run_id):
 require(Path(run_id).name==run_id and run_id,'simple fresh run ID required')
 out=ROOT/'runs'/run_id;out.mkdir(parents=True,exist_ok=False)
 progress={'status':'EVIDENCE_CHECK','last_complete_period':None};dump(out/'repair_state.json',progress)
 writer=None;connection=None
 try:
  d_manifest=json.loads((D/'source_manifest.json').read_text())
  for name,e in d_manifest['outputs'].items():require((D/name).stat().st_size==e['bytes'] and sha(D/name)==e['sha256'],'D evidence changed: '+name)
  summary=json.loads((D/'audit_summary.json').read_text());monthly={m['period_id']:m for m in json.loads((D/'monthly_audit.json').read_text())};chunks=json.loads((D/'chunk_schema_evidence.json').read_text())
  require(summary['audited_months']==192 and summary['status_rows']==1469646 and summary['mismatched_months']==17,'D complete audit not available')
  contract=json.loads(CONTRACT.read_text());require(contract['chunk_rows']==2048,'work-unit size not frozen 2048')
  connection=sqlite3.connect(f'file:{SOURCE}/staging.sqlite?mode=ro',uri=True)
  derivation=frozen_source_evidence(summary,connection);dump(out/'schema_derivation.json',derivation)
  schema={'schema_version':'source_core30_optional_trailing_route_v1','schemas':{'core30':{'columns':CORE_COLUMNS,'positions_zero_based':{str(i):c for i,c in enumerate(CORE_COLUMNS)}},'core30_route31':{'columns':STATUS_COLUMNS,'positions_zero_based':{str(i):c for i,c in enumerate(STATUS_COLUMNS)}}},'canonical_union_columns':STATUS_COLUMNS,'absent_route':'null optional metadata, not zero/False, does not modify valuation_status'};dump(out/'schemas.json',schema)
  protected=[p for p in SOURCE.rglob('*') if p.is_file() and p.name not in ['wealth_status.csv','labels.csv'] and p.suffix in ['.csv','.json','.md']]
  before={str(p):sha(p) for p in protected};code_before=derivation['source_code']
  source_hashes={};month_receipts=[];mapping={};chunk_receipts=[];totals=Counter();categories=Counter();maxerror=0.;route_rows=[]
  lineage_path=out/'all_rows_lineage.parquet';require(not lineage_path.exists(),'lineage already exists');writer=pq.ParquetWriter(lineage_path,LINEAGE_SCHEMA,compression='zstd')
  progress['status']='RESTORING_SERIALIZATION_ONLY';dump(out/'repair_state.json',progress)
  for period in contract['scope']['months']:
   evidence=monthly[period];source=SOURCE/period/'wealth_status.csv';label_path=SOURCE/period/'labels.csv'
   raw=source.read_bytes();label_bytes=label_path.read_bytes();source_hash=hashlib.sha256(raw).hexdigest();label_hash=hashlib.sha256(label_bytes).hexdigest()
   require(source_hash==evidence['status_sha256'] and label_hash==evidence['label_sha256'],'original status/labels changed since D audit: '+period)
   source_hashes[period]={'status':{'path':str(source),'sha256':source_hash},'labels':{'path':str(label_path),'sha256':label_hash}}
   reader=csv.reader(io.StringIO(raw.decode(),newline=''));header=next(reader);require(header==CORE_COLUMNS,'unsupported original header or same-width header permutation')
   rows=[];physical=[];last_line=reader.line_num
   for row in reader:
    physical.append((last_line+1,reader.line_num));last_line=reader.line_num;rows.append(row)
   require(len(rows)==evidence['data_rows'],'source row count differs from full audit')
   plans=pd.read_sql_query('SELECT period_id,security_id,horizon_id,signal_available_at,expected_entry_at,expected_exit_at FROM plans WHERE period_id=? ORDER BY security_id,horizon_id',connection,params=(period,))
   labels=pd.DataFrame(list(csv.DictReader(io.StringIO(label_bytes.decode(),newline=''))))
   require(len(plans)==len(rows)==len(labels),'complete row denominator mismatch')
   affected=period in summary['mismatched_periods'];target=out/'recovered'/period/'wealth_status.csv' if affected else source
   if affected:target.parent.mkdir(parents=True,exist_ok=True)
   stream=target.open('x',newline='',encoding='utf-8') if affected else None;csv_writer=csv.writer(stream,lineterminator='\n') if stream else None
   if csv_writer:csv_writer.writerow(STATUS_COLUMNS)
   normalized=[];per_chunks=[x for x in chunks if x['period_id']==period];require(len(per_chunks)==(len(rows)+2047)//2048,'missing chunk evidence')
   try:
    for chunk_index,start in enumerate(range(0,len(rows),2048),start=1):
     block=rows[start:start+2048];e=per_chunks[chunk_index-1];widths={len(row) for row in block};require(len(widths)==1 and next(iter(widths)) in [30,31],'unproved within-work-unit schema')
     width=next(iter(widths));columns=CORE_COLUMNS if width==30 else STATUS_COLUMNS
     require(e['columns']==columns and e['row_width']==width and e['source_row_sha256']==tokens_hash(block),'source-derived chunk field order/content differs from D evidence')
     require(e['first_data_row']==start+1 and e['last_data_row']==start+len(block) and physical[start][0]==e['first_csv_line'] and physical[start+len(block)-1][1]==e['last_csv_line'],'physical chunk boundary differs')
     require([r[:3] for r in block]==plans.iloc[start:start+len(block)][KEY].values.tolist(),'source chunk keys do not match frozen ordered plans')
     routes=Counter(row[30] for row in block) if width==31 else Counter()
     require(not (set(routes)-{'',ROUTE}) and (width==30 or routes[ROUTE]>0),'no actual cash-route witness for widened chunk')
     lineage=[]
     for offset,row in enumerate(block):
      record=dict(zip(columns,row));normalized.append(record);new_row=row if width==31 else row+['']
      if csv_writer:csv_writer.writerow(new_row)
      number=start+offset+1;begin,end=physical[number-1]
      lineage.append({'period_id':period,'security_id':row[1],'horizon_id':row[2],'source_path':str(source),'source_data_row':number,'source_physical_line_start':begin,'source_physical_line_end':end,'source_chunk_index':chunk_index,'source_chunk_row':offset+1,'source_width':width,'source_schema_id':'core30' if width==30 else 'core30_route31','source_fields_in_order':columns,'route_column_was_present':width==31,'route_value':row[30] if width==31 else None,'core30_tokens_sha256':tokens_hash(row[:30]),'source_record_tokens_sha256':tokens_hash(row),'view_path':str(target),'view_data_row':number})
      if width==31 and row[30]:route_rows.append({'period_id':period,'source_data_row':number,'source_csv_physical_line':begin,'security_id':row[1],'horizon_id':row[2],'route':row[30],'valuation_status':row[17]})
     writer.write_table(pa.Table.from_pylist(lineage,schema=LINEAGE_SCHEMA));totals['rows']+=len(block);totals['route31_rows']+=len(block) if width==31 else 0;totals['route_nonempty']+=routes[ROUTE];totals['chunks']+=1
     chunk_receipts.append({'period_id':period,'chunk_index':chunk_index,'first_data_row':start+1,'rows':len(block),'source_columns':columns,'source_row_width':width,'source_chunk_tokens_sha256':tokens_hash(block),'keys_match_staged_plans':True,'physical_lines':[physical[start][0],physical[start+len(block)-1][1]],'route_nonempty':routes[ROUTE]})
   finally:
    if stream:stream.close()
   # Exact textual cells are compared independently after writing; no numeric reserialization in recovery.
   with target.open(newline='') as f:
    output_reader=csv.reader(f);output_header=next(output_reader);output_rows=list(output_reader)
   require(output_header==(STATUS_COLUMNS if affected else CORE_COLUMNS) and len(output_rows)==len(rows),'recovered CSV not a complete fixed table')
   for original,recovered in zip(rows,output_rows):
    require(original[:30]==recovered[:30],'original core cell text changed')
    if affected:require(recovered[30]==(original[30] if len(original)==31 else ''),'route changed or absent metadata not null')
    else:require(original==recovered,'original read-only view changed')
   frame=pd.DataFrame(normalized,columns=STATUS_COLUMNS)
   quote_sql="""SELECT p.period_id,p.security_id,p.horizon_id,e.open AS entry_price,e.zero_volume AS entry_zero_volume,x.open AS exit_price,x.zero_volume AS exit_zero_volume FROM plans p LEFT JOIN quotes e ON e.permaticker=CAST(SUBSTR(p.security_id,10) AS INTEGER) AND e.date=SUBSTR(p.expected_entry_at,1,10) LEFT JOIN quotes x ON x.permaticker=CAST(SUBSTR(p.security_id,10) AS INTEGER) AND x.date=SUBSTR(p.expected_exit_at,1,10) WHERE p.period_id=? ORDER BY p.security_id,p.horizon_id"""
   quotes=pd.read_sql_query(quote_sql,connection,params=(period,))
   nvalid,error=inspect_fields(frame,labels,plans,quotes,contract,period);maxerror=max(maxerror,error);totals['valid_label_identity_checked']+=nvalid;categories.update(frame.valuation_status)
   require(nvalid==evidence['valid_labels_reconciled'],'valid label count differs')
   mapping[period]=ref(target);month_receipts.append({'period_id':period,'source_status':ref(source),'original_labels':ref(label_path),'view':mapping[period],'repaired':affected,'view_columns':output_header,'rows':len(rows),'original_core_cells_preserved_exactly':True,'route_originally_absent_vs_materialized_empty_distinguished_in_lineage':True,'same_width_field_order_verified_by_source_and_all_field_semantics':True,'all_status_keys_match_labels_and_staged_plans':True,'all_prices_and_zero_flags_match_original_quote_table':True,'valid_labels_identity_checked':nvalid,'maximum_original_label_identity_error':error})
   progress.update(last_complete_period=period,rows=totals['rows'],repaired_months=sum(x['repaired'] for x in month_receipts));dump(out/'repair_state.json',progress)
   if len(month_receipts)%24==0:print(json.dumps(progress,ensure_ascii=False),flush=True)
  writer.close();writer=None
  require(len(mapping)==192 and totals['rows']==1469646 and totals['chunks']==810 and totals['route31_rows']==36864 and totals['route_nonempty']==30,'complete source recovery counts differ')
  require(sum(x['repaired'] for x in month_receipts)==17,'affected month count differs')
  require(categories==Counter(summary['categories']['valuation_status']),'valuation statuses changed')
  for period,entry in source_hashes.items():
   require(sha(entry['status']['path'])==entry['status']['sha256'] and sha(entry['labels']['path'])==entry['labels']['sha256'],'original status/label bytes changed')
  require({str(p):sha(p) for p in protected}==before,'original score/metric/other frozen run artifact changed')
  require({name:sha(C/name) for name in code_before}==code_before,'old frozen code changed')
  for name,e in d_manifest['outputs'].items():require(sha(D/name)==e['sha256'],'D read-only evidence changed during recovery')
  dump(out/'month_validation.json',month_receipts);dump(out/'chunk_field_mapping.json',chunk_receipts);dump(out/'original_source_hashes.json',source_hashes);dump(out/'preserved_run_artifacts.json',before);dump(out/'cash_route_rows.json',route_rows)
  schema_ref=ref(out/'schemas.json');progress.update(status='COMPLETE_STATUS_SCHEMA_REPAIR',source_wealth_rerun=False,labels_or_scores_or_metrics_modified=False);dump(out/'repair_state.json',progress)
  checks={'status':'PASS_FULL_192_MONTH_SOURCE_AND_RECOVERY_VALIDATION','counts':dict(totals),'repaired_months':17,'original_readonly_months':175,'valuation_status_counts':dict(categories),'maximum_original_label_identity_error':maxerror,'same_width_order_check':'pinned actual field creation/merge order + all row semantic/source/plan/quote checks, not inferred from width alone','original_chunk_columns_logs_available':False,'every_original_core30_token_preserved':True,'every_route_token_preserved':True,'old_code_D_evidence_labels_scores_metrics_unchanged':True,'lineage':ref(lineage_path),'schema_mapping':schema_ref,'writer_regression':'6 tests pass; 3 intended old append regressions fail; see root logs'};dump(out/'validation.json',checks)
  manifest={'status':'COMPLETE_STATUS_SCHEMA_REPAIR','source_C_run':str(SOURCE),'source_C_state_sha256':sha(SOURCE/'state.json'),'months':mapping,'recovery_run':str(out),'source_schema_mapping':schema_ref,'all_rows_lineage':ref(lineage_path),'validation':ref(out/'validation.json'),'source_evidence':{'D_manifest':ref(D/'source_manifest.json'),'D_summary':ref(D/'audit_summary.json'),'D_chunk_schemas':ref(D/'chunk_schema_evidence.json')},'repair_code':ref(Path(__file__)),'future_writer':ref(ROOT/'fixed_status_writer.py'),'scope':'serialization-only; original core cell strings/route preserved; 17 new CSV files, 175 read-only original paths','no_wealth_or_statistics_rerun':True,'no_original_files_modified':True}
  dump(out/'status_input_manifest.json',manifest);dump(ROOT/'status_input_manifest.json',manifest)
  dump(ROOT/'repair_manifest.json',{'status':manifest['status'],'status_input_manifest':ref(ROOT/'status_input_manifest.json'),'recovery_run':str(out),'files':[ref(p) for p in sorted(out.iterdir()) if p.is_file()],'commands':{'repair':f'{sys.executable} {Path(__file__)} --run-id {run_id}','writer_regressions':f'{sys.executable} {ROOT}/test_writer.py'},'unresolved_schema_rows':0,'original_chunk_columns_logs_available':False})
  print(json.dumps({'status':manifest['status'],'months':192,'rows':totals['rows'],'repaired_months':17,'route_nonempty':30,'unresolved_rows':0},ensure_ascii=False),flush=True)
 except Exception as exc:
  progress.update(status='STOP_UNPROVED_SCHEMA_OR_INVARIANT_FAILURE',error=repr(exc));dump(out/'repair_state.json',progress);(out/'failure_traceback.txt').write_text(traceback.format_exc());raise
 finally:
  if writer:writer.close()
  if connection:connection.close()
if __name__=='__main__':
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--run-id',default='repair_001');args=parser.parse_args();repair(args.run_id)
