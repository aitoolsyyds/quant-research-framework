"""Independent reader: check all original/view cells and every lineage row, never write old data."""
from pathlib import Path
from collections import Counter
import csv,hashlib,json,sys
import pyarrow.parquet as pq,pandas as pd
from fixed_status_writer import CORE_COLUMNS,STATUS_COLUMNS,BOOL_COLUMNS,INT_COLUMNS,FLOAT_COLUMNS
from status_view import read_status_view
ROOT=Path(__file__).resolve().parent

def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  while data:=f.read(1024*1024):h.update(data)
 return h.hexdigest()
def tokenhash(row):return hashlib.sha256(json.dumps(row,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
def source_rows(path):
 with Path(path).open(newline='') as stream:
  reader=csv.reader(stream);header=next(reader);last=reader.line_num;rows=[];lines=[]
  for row in reader:rows.append(row);lines.append((last+1,reader.line_num));last=reader.line_num
 return header,rows,lines

def main():
 manifest=json.loads((ROOT/'status_input_manifest.json').read_text());assert manifest['status']=='COMPLETE_STATUS_SCHEMA_REPAIR'
 source=Path(manifest['source_C_run']);out=Path(manifest['recovery_run'])
 assert sha(source/'state.json')==manifest['source_C_state_sha256']
 state=json.loads((source/'state.json').read_text());assert state['status']=='COMPLETED_FROZEN_RESEARCH'
 original=json.loads((out/'original_source_hashes.json').read_text());preserved=json.loads((out/'preserved_run_artifacts.json').read_text())
 schema=json.loads(Path(manifest['source_schema_mapping']['path']).read_text());assert schema['canonical_union_columns']==STATUS_COLUMNS
 lineage=pq.ParquetFile(manifest['all_rows_lineage']['path']);assert lineage.metadata.num_rows==1469646 and lineage.num_row_groups==810
 total=0;groups=0;changed=0;source_widths=Counter();route_values=Counter();values=Counter();period_results=[]
 for period,entry in sorted(manifest['months'].items()):
  assert Path(entry['path']).is_absolute() and Path(entry['path']).stat().st_size==entry['bytes'] and sha(entry['path'])==entry['sha256']
  original_path=source/period/'wealth_status.csv';assert sha(original_path)==original[period]['status']['sha256']
  assert sha(source/period/'labels.csv')==original[period]['labels']['sha256']
  src_header,src_rows,physical=source_rows(original_path);dst_header,dst_rows,_=source_rows(entry['path'])
  repaired=Path(entry['path'])!=original_path;changed+=int(repaired)
  assert src_header==CORE_COLUMNS and dst_header==(STATUS_COLUMNS if repaired else CORE_COLUMNS) and len(src_rows)==len(dst_rows)
  with (source/period/'labels.csv').open(newline='') as stream:labels=list(csv.DictReader(stream))
  assert len(labels)==len(src_rows)
  for start in range(0,len(src_rows),2048):
   proof=lineage.read_row_group(groups).to_pylist();groups+=1;block=src_rows[start:start+2048]
   assert len(proof)==len(block)
   for offset,(src,dst,row) in enumerate(zip(block,dst_rows[start:start+2048],proof)):
    index=start+offset;fields=CORE_COLUMNS if len(src)==30 else STATUS_COLUMNS
    assert len(src) in [30,31] and len(dst)==len(dst_header) and src[:30]==dst[:30]
    assert row['period_id']==period and row['source_data_row']==row['view_data_row']==index+1
    assert row['source_path']==str(original_path) and row['view_path']==entry['path']
    assert (row['source_physical_line_start'],row['source_physical_line_end'])==physical[index]
    assert row['source_chunk_index']==start//2048+1 and row['source_chunk_row']==offset+1
    assert row['source_width']==len(src) and row['source_fields_in_order']==fields
    assert schema['schemas'][row['source_schema_id']]['columns']==fields
    assert row['core30_tokens_sha256']==tokenhash(src[:30])==tokenhash(dst[:30]) and row['source_record_tokens_sha256']==tokenhash(src)
    assert row['route_column_was_present']==(len(src)==31) and row['route_value']==(src[30] if len(src)==31 else None)
    if repaired:assert dst[30]==(src[30] if len(src)==31 else '')
    else:assert dst==src
    assert [row['period_id'],row['security_id'],row['horizon_id']]==[labels[index]['period_id'],labels[index]['security_id'],labels[index]['horizon_id']]
    source_widths[len(src)]+=1;route_values[row['route_value']]+=1
  # Actual normalized consumer view reads strict CSV with explicit nullable types for every month.
  typed=read_status_view(period,ROOT/'status_input_manifest.json')
  assert typed.columns.tolist()==STATUS_COLUMNS and len(typed)==len(src_rows)
  for col in BOOL_COLUMNS:assert str(typed[col].dtype)=='boolean'
  for col in INT_COLUMNS:assert str(typed[col].dtype)=='Int64'
  for col in FLOAT_COLUMNS:assert str(typed[col].dtype)=='Float64'
  assert not typed.route.fillna('').isin(['0','False']).any()
  values.update(typed.valuation_status.value_counts().to_dict());total+=len(src_rows)
  period_results.append({'period_id':period,'rows':len(src_rows),'path':entry['path'],'repaired_file':repaired,'every_core_cell_and_route_equal':True,'every_source_physical_position_and_field_map_verified':True,'strict_typed_view_readable':True})
  if len(period_results)%48==0:print(json.dumps({'verified_months':len(period_results),'verified_rows':total}),flush=True)
 assert len(period_results)==192 and total==1469646 and changed==17 and groups==810
 assert source_widths==Counter({30:1432782,31:36864}) and route_values['verified_cash_right_held_to_fixed_horizon']==30
 assert values==Counter({'accepted_economic_wealth':1433655,'action_unresolved':33783,'missing_quote':2208})
 for path,h in preserved.items():assert sha(path)==h
 derivation=json.loads((out/'schema_derivation.json').read_text())
 for name,h in derivation['source_code'].items():assert sha(source.parents[1]/name)==h
 result={'status':'PASS_ALL_192_MONTHS_AND_ALL_ROW_LINEAGE','source_run':str(source),'months':192,'rows':total,'new_repaired_months':17,'unchanged_original_paths':175,'source_work_units':groups,'source_width_counts':dict(source_widths),'route_null_original_absent':route_values[None],'route_empty_original_materialized':route_values[''],'route_nonempty_original_preserved':30,'valuation_status_counts':dict(values),'every_source_core30_cell_preserved_exactly':True,'every_row_physical_location_and_source_header_map_verified':True,'same_width_order_verified_by_pinned_source_and_semantics':True,'original_chunk_columns_logs_available':False,'label_score_metric_source_files_unchanged':True,'no_new_labels_wealth_or_statistics_computed':True,'period_results':period_results,'command':f'{sys.executable} {Path(__file__)}','verification_code_sha256':sha(Path(__file__))}
 (ROOT/'verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items() if k not in ['period_results','command','verification_code_sha256']},ensure_ascii=False))
if __name__=='__main__':main()
