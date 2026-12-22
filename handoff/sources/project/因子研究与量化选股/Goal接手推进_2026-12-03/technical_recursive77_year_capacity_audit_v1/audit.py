"""Metadata/stat capacity proof. No table/quote payload reads or factor computation."""
from pathlib import Path
import json,hashlib,datetime,collections,sys
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';F=G/'technical_finite209_remaining_queue_v3'
def doc(p):return json.loads(Path(p).read_text())
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(Path(p).resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(n,v):
 with(H/n).open('x')as f:json.dump(v,f,ensure_ascii=False,indent=2)
def table_stats(result):
 refs=result['tables'];out={}
 for k,r in refs.items():assert Path(r['path']).stat().st_size==r['bytes'];out[k]=r['bytes']
 return out

def main():
 idx=doc(R/'SCOPE_INDEX.json');roots=[R,G/'technical_recursive77_remaining_queue_v2',G/'technical_recursive77_remaining_queue_v1',F,G/'technical_recursive_block248_three_dates_v1',G/'technical_block248_composite_assembly_v1',G/'technical_recursive_20240102_preparation_v1',G/'technical_finite_remaining_queue_v1',G/'technical_finite188_20240103_candidate_v1',G/'technical_finite_date_queue_v1',G/'technical_finite_first8_preparation_v1']
 files={};byroot={}
 for root in roots:
  found={str(p.resolve()):p.stat().st_size for p in root.rglob('*')if p.is_file()and'__pycache__'not in p.parts};before=len(files);fresh={p:n for p,n in found.items()if p not in files};files.update(found);byroot[root.name]=dict(unique_new_files=len(fresh),unique_new_bytes=sum(fresh.values()))
 for ref in idx['adopted_payloads']:assert Path(ref['path']).stat().st_size==ref['bytes'];files[ref['path']]=ref['bytes']
 current=sum(files.values());finite=[];finite_table_totals=collections.Counter();windows={}
 for row in idx['scopes']:
  p=doc(F/'scopes'/row['id']/'STORAGE_RESULT.json');cm=doc(p['commit']['path']);assert cm['tables']==p['tables'];sizes=table_stats(p);finite_table_totals.update(sizes);windows[cm['window']['path']]=cm['window']['bytes'];finite.append(dict(id=row['id'],keys=p['keys'],days=len(p['days']),tables=sizes,commit=pin(p['commit']['path']),storage=pin(F/'scopes'/row['id']/'STORAGE_RESULT.json')))
 assert len(finite)==62 and sum(x['keys']for x in finite)==51414 and sum(x['days']for x in finite)==246
 pilot=doc(R/'scopes/block_244/STORAGE_RESULT.json');recursive_tables=collections.Counter();group_sizes=[]
 for group in pilot['groups']:
  cm=doc(group['commit']['path']);sizes=table_stats(cm);recursive_tables.update(sizes);group_sizes.append(dict(commit=group['commit'],source_group=cm['source_group'],keys=cm['keys'],tables=sizes))
 assert len(group_sizes)==308 and sum(x['keys']for x in group_sizes)==428
 # Final retained lower bound excludes every unaccepted live block and all mutable new controls.
 # Old roots/old failures are retained by the authorized lifecycle. Closed pilot/frozen source refs stay.
 retained={p:n for p,n in files.items()if not Path(p).is_relative_to(R)}
 for p,n in files.items():
  path=Path(p)
  if path.is_relative_to(R/'scopes/block_244')or path in[R/'SCOPE_INDEX.json',R/'CANONICAL_INSPECTION.json',R/'RELEASE.json']or path.suffix=='.py'or path.name=='PLAN_REF.json':retained[p]=n
 # No post-pilot new canonical gzip is included in final retained basis.
 retained={p:n for p,n in retained.items()if not(Path(p).is_relative_to(R)and Path(p).suffix=='.gz')}
 minimal=[];remaining_groups=0;needed_commits=0;needed_storage=0
 template=doc(pilot['groups'][0]['commit']['path']);table_names=list(template['tables'])
 for row in idx['scopes'][1:]:
  plan=doc(row['source_scope_plan']['path']);groups=[];scope=R/'scopes'/row['id'];group_index=0
  # Two unavoidable frozen-schema metadata documents only; future Parquet/gzip/READY/log bytes omitted.
  for day in plan['days']:
   for sid in plan['sources']:
    folder=scope/'stored'/('group_%03d'%group_index);dest=folder/'COMMIT.json';tables={k:dict(path=str(folder/(k+'.parquet')),bytes=0,sha256='0'*64)for k in table_names}
    cm=dict(keys=1,canonical='0'*64,states={'HELD':1},tables=tables,window=plan['window'],partial_recursive_scope=True,source_group=dict(day=day,source_id=sid));size=len(json.dumps(cm,indent=2).encode())
    # Original storage always emits nonempty group and seven exact fixed member refs.
    # Values1/0 and shortest legal state deliberately undercount all real documents.
    needed_commits+=size;minimal.append(dict(path=str(dest),minimum_bytes=size,kind='UNAVOIDABLE_ORIGINAL_COMMIT_SCHEMA'))
    canonical=scope/'canonical'/day/(day+'_'+hashlib.sha256(sid.encode()).hexdigest()+'.jsonl.gz');groups.append(dict(commit=dict(path=str(dest),bytes=0,sha256='0'*64),canonical_source=dict(path=str(canonical),bytes=0,sha256='0'*64)));group_index+=1
  remaining_groups+=group_index;size=len(json.dumps(dict(groups=groups),indent=2).encode());needed_storage+=size;minimal.append(dict(path=str(scope/'STORAGE_RESULT.json'),minimum_bytes=size,kind='UNAVOIDABLE_ORIGINAL_STORAGE_RESULT_GROUP_REFS'))
 final_lower=sum(retained.values())+needed_commits+needed_storage;cap=idx['annual_cap'];pilot_encoded=sum(recursive_tables.values());future_dates=sum(len(x['days'])for x in idx['scopes'][1:]);extrapolated=pilot_encoded/4*future_dates
 save('CAPACITY.json',dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='READONLY_METADATA_STAT_AND_FIXED_SCHEMA_LOWER_BOUND_NOT_FACTOR_QA',cap=cap,current_observed_guard_bytes=current,current_observed_guard_byroot=byroot,current_mutable_files_included_in_observation=True,finite62=dict(keys=51414,days=246,table_bytes=dict(finite_table_totals),total_table_bytes=sum(finite_table_totals.values()),coordinate_window_unique_paths=windows,windows_physically_not_per_group=True),pilot_recursive=dict(keys=428,days=4,groups=308,table_bytes=dict(recursive_tables),total_table_bytes=pilot_encoded,reported_union_budget=pilot['recursive_union_budget'],accepted_closed_storage=pin(R/'scopes/block_244/STORAGE_RESULT.json')),retained_basis=dict(bytes=sum(retained.values()),files=len(retained),excluded='all unaccepted new blocks and mutable new controls; new gzip removed under existing authorized lifecycle'),unavoidable_future_metadata=dict(groups=remaining_groups,commit_bytes_minimum=needed_commits,storage_group_reference_bytes_minimum=needed_storage,parquet_payload_minimum_counted=0,canonical_minimum_counted=0,ready_and_logs_minimum_counted=0),final_layout_lower_bound=final_lower,proven_excess=max(0,final_lower-cap),lower_bound_exceeds_cap=final_lower>cap,extrapolation_only=dict(remaining_dates=future_dates,pilot_table_bytes_per_date=pilot_encoded/4,estimated_remaining_table_bytes=extrapolated,not_proof=True),no_payload_reads=True,no_math=True,no_deletions=True,formal_credit=0))
 save('FINITE62.json',finite);save('PILOT_GROUPS.json',group_sizes);save('CURRENT_FILES_STAT.json',dict(files=files,retained_basis=retained));save('MINIMUM_FUTURE_METADATA.json',minimal)
 print(dict(current=current,finite_tables=sum(finite_table_totals.values()),pilot_recursive_tables=pilot_encoded,retained_basis=sum(retained.values()),future_commit_min=needed_commits,future_storage_group_refs_min=needed_storage,final_lower_bound=final_lower,cap=cap,excess=final_lower-cap))
if __name__=='__main__':main()
