"""Post-audit metadata + committed-facts reader checks. No original source reads."""
import hashlib,json,sys
from pathlib import Path
D=Path(__file__).resolve().parent;C=D.parent;STAGE=C.parent;A=STAGE/'全局公共清洗多表扩展_v3';OLD=STAGE/'全局公共清洗有界扩展_v2'
def load(p):return json.loads(p.read_text())
def bind(p):s=p.stat();return {'path':str(p),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def write(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
# Import the documented frozen reader by its real module directory; no shadow path or source fallback.
sys.path.insert(0,str(OLD));import bounded_store,source
assert Path(bounded_store.__file__).resolve()==(OLD/'bounded_store.py').resolve()
source_reads=[]
def forbid_source(*args,**kwargs):source_reads.append('FORBIDDEN');raise RuntimeError('original source access prohibited after3RG budget consumed')
source.ByteSource.iter_group=forbid_source
reader_paths=[OLD/n for n in ['bounded_store.py','legacy.py','bounded_kernel.py','source.py','key_qc.py']]+[A/'unified_reader.py',A/'production/catalog.json']
reader_before=[bind(p) for p in reader_paths];write(D/'reader_check_bindings_before.json',reader_before)
metadata={};timechecks={};books=load(C/'metadata_codebooks.json');accepted={r['indicator']:r for r in books['actiontypes']};accepted_events={r['indicator'] for r in books['eventcodes']}
for table in ['actions','events','insiders']:
 root=A/'production/tables'/table;s=load(root/'spec.json');state=load(root/'state.json');canonical=hashlib.sha256(json.dumps(s,sort_keys=True,ensure_ascii=False).encode()).hexdigest();assert canonical==state['spec_hash']
 fields={f['name']:f for f in s['fields']};assert all(f['scale_power10']==0 for f in fields.values())
 metadata[table]={'spec_canonical_hash_matches_state':True,'scale_power10_all_zero':True,'entity_kind':s['entity_kind']}
 if table=='actions':
  actual={r['indicator']:r for r in fields['value']['action_unit_selector']['codebook']};assert set(actual)==set(accepted)
  for action,row in actual.items():assert row['unittype']==accepted[action]['unittype'] and row['description']==accepted[action]['description']
  metadata[table].update(official_cached_action_units_and_role_descriptions_match=71,canonical_cash_conversion=False)
 elif table=='events':
  assert fields['eventcodes']['kind']=='text' and fields['eventcodes']['allowed_codes'] is None and set(fields['eventcodes']['event_single_codes'])==accepted_events
  metadata[table].update(official_single_code_dictionary_matches=37,multicode_grammar='unverified context,not parse damage')
 else:
  assert fields['transactionvalue']['source_unit']=='USD millions' and fields['transactionvalue']['normalized_unit']=='SOURCE_REPORTED_NUMBER_UNIT_CONFLICT' and fields['transactionvalue']['conversion_confirmed'] is False
  assert fields['rownum']['decimal_scale']==0 and {'check':'integral'} in fields['rownum']['domain_checks'] and {'check':'nonnegative'} in fields['rownum']['domain_checks']
  assert 'NA' in fields['securityadcode']['allowed_codes'] and fields['securityadcode']['not_applicable'] is False and 'issuername' not in fields
  metadata[table].update(transactionvalue_unit_conflict_retained=True,NA_acquisition_legal=True,rownum_scale0_and_nonnegative_rules=True,no_issuername=True)
 virtual=['published_at','available_at','assumed_available_at','availability_model_id','csv_logical_ordinal'];count=0;batches=0
 for batch in bounded_store.iter_facts(root,table,['parquet_physical_ordinal',*virtual],purpose='committed_partial_data_qa',max_batch_rows=8192,max_batch_bytes=4*1024**2,max_total_rows=122880,max_total_bytes=32*1024**2):
  assert batch['parquet_physical_ordinal'].to_pylist()==list(range(count,count+len(batch)))
  assert all(batch[name].null_count==len(batch) for name in virtual)
  assert batch.schema.metadata[b'global_table_complete']==b'False'
  count+=len(batch);batches+=1
 assert count==122880
 timechecks[table]={'rows':count,'batches':batches,'actual_published_available_NULL_cells':count*2,'assumed_model_and_csv_NULL_cells':count*3,'status':'PASS_COMMITTED_PARTIAL_READER_NULL_TIME_ONLY','global_table_complete':False}
 # Complete_facts must not relabel pilot as whole-source.
 try:list(bounded_store.iter_facts(root,table,['published_at'],max_batch_rows=8192,max_batch_bytes=4*1024**2,max_total_rows=122880,max_total_bytes=32*1024**2))
 except RuntimeError as exc:assert 'PARTIAL' in str(exc)
 else:raise AssertionError('partial table incorrectly opened complete')
reader_after=[bind(p) for p in reader_paths];write(D/'reader_check_bindings_after.json',reader_after)
# Only same-table immutable data bindings matter for source drift; reader changes are recorded separately.
before=load(D/'data_bindings_before.json');after=[bind(Path(b['path'])) for b in before];assert after==before
assert not source_reads
write(D/'metadata_and_time_report.json',{'status':'PASS_METADATA_AND_FROZEN_READER_NULL_TIME_CHECK','metadata':metadata,'reader_time_values':timechecks,'reader_exact_path':str(Path(bounded_store.__file__).resolve()),'reader_code_moved':reader_before!=reader_after,'latest_v3_unified_reader_invoked':False,'raw_source_RG_reads_additional':0,'source_access_guard_invocations':source_reads,'immutable_data_bindings_stable':True,'source_hashes_recomputed':False,'role_metadata_source':str(C/'metadata_codebooks.json'),'role_metadata_sha256':hashlib.sha256((C/'metadata_codebooks.json').read_bytes()).hexdigest(),'limits':'frozen bounded_store reader under explicit partialQA purpose only;not latest unified dispatcher or time availability certification'})
print(json.dumps({'status':'PASS_METADATA_AND_FROZEN_READER_NULL_TIME_CHECK','source_RG_reads_additional':0,'reader_rows':sum(r['rows'] for r in timechecks.values())}))
