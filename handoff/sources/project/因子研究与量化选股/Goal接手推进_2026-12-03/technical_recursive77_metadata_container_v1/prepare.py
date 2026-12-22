from pathlib import Path
import json
import container as C
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';S=R/'scopes/block_244'
def main():
 p=json.loads((R/'ROOT_PILOT_ADOPTION.json').read_text());C.checked(p['pilot']);C.checked(p['independent_root_cold_check']);storage=json.loads((S/'STORAGE_RESULT.json').read_text());assert storage['keys']==428 and len(storage['groups'])==308
 docs={'STORAGE_RESULT.json':dict(original_json=C.pin(S/'STORAGE_RESULT.json'))}
 for group in storage['groups']:
  source=C.checked(group['commit']);name=str(source.relative_to(S));C.safe(name);docs[name]=dict(original_json=group['commit'])
 plan=dict(status='ACTUAL_ROOT_ADOPTED_PILOT_METADATA_ONLY_NO_ROW_CHANGE',source_root=str(S),documents=docs,source_root_adoption=C.pin(R/'ROOT_PILOT_ADOPTION.json'),accepted=C.pin(S/'ACCEPTED_BLOCK.json'),reader_source=C.pin(G/'technical_daily_compact_assembly_candidate_v4/bounded_reader.py'),source_window=json.loads(C.checked(storage['groups'][0]['commit']).read_text())['window'],keys=428,groups=308,table_schema_unchanged=True,table_bytes_unchanged=True,old_sources_deleted=False,formal_credit=0)
 with(H/'PLAN.json').open('x')as f:json.dump(plan,f,ensure_ascii=False,indent=2)
 print(dict(metadata_documents=len(docs),raw_bytes=sum(x['original_json']['bytes']for x in docs.values()),plan=C.pin(H/'PLAN.json')))
if __name__=='__main__':main()
