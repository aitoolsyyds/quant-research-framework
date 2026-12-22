"""Only own new intermediates after real cold0; exact source bytes retained in typed container."""
from pathlib import Path
import json
import api

def archive_and_cleanup(scope,stage_result,extra_docs=None,remove_tables=None):
 V=api.G/'technical_recursive77_metadata_container_v1';C=api.load(V/'container.py','_block_queue_private_metadata_container');C.MAX_MEMBERS=400
 documents=dict(stage_result.get('producer_metadata_refs',{}));documents.update(extra_docs or{})
 for name in ['SOURCE_EVENTS.jsonl']:
  if(scope/name).exists():documents[name]=api.pin(scope/name)
 assert documents and len(documents)<=400
 plan=dict(documents={name:dict(original_json=ref)for name,ref in documents.items()},source_root=str(scope),container_profile='BLOCK_PRODUCER_METADATA_V2_MAX400_EXACT_BYTES',not_an_original_physical_file_pin=True)
 ref=api.save(scope/'PRODUCER_METADATA_PLAN.json',plan);container=C.pack(plan,scope/'PRODUCER_METADATA.tar.gz');loaded=C.Metadata(container,plan)
 for name,value in documents.items():assert loaded.raw(name)==api.checked(value).read_bytes()
 raw=stage_result.get('raw_refs',[]);remove=[];keep=[]
 for value in raw:
  api.checked(value)
  if Path(value['path']).is_relative_to(scope):remove.append(value)
  else:keep.append(value)
 for value in (remove_tables or[]):api.checked(value);assert Path(value['path']).is_relative_to(scope);remove.append(value)
 for name,value in documents.items():api.checked(value);assert Path(value['path']).is_relative_to(scope);remove.append(value)
 intent=dict(status='EXACT_BYTES_ARCHIVED_AFTER_REAL_COLD0_BEFORE_ONLY_NEW_INTERMEDIATE_REMOVAL',container=container,metadata_plan=ref,removed_new=remove,retained_old_raw=keep,typed_member_sources=[loaded.source(name)for name in documents],source_files_physically_retained=False,old_failed_files_removed=False)
 api.save(scope/'CLEANUP_INTENT.json',intent)
 for value in remove:Path(value['path']).unlink()
 intent['status']='ONLY_NEW_INTERMEDIATES_LOSSLESSLY_ARCHIVED_OR_CONSOLIDATED_AFTER_NATIVE0';return api.save(scope/'CLEANUP.json',intent)
