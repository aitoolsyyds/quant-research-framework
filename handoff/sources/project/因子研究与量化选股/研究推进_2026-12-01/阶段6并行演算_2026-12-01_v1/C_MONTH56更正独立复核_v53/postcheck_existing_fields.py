"""Disambiguate changed existing fields vs appended audit fields.
New A53 part is NOT reopened. Reuses prior result's exact wire diff counts plus
one C51-owned original-part checkpoint to prove all five names were absent.
"""
from pathlib import Path
import json,gzip,hashlib,os,resource,sys,time
H=Path(__file__).resolve().parent;C=H.parent/'C_统一REAL结果对照_v51'
def main():
 started=time.monotonic();reads=[]
 def read(p):
  b=p.read_bytes();reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'opens':1});return b
 result=json.loads(read(H/'result.json'))
 ledger=json.loads(read(H/'read_ledger.json'))
 p=C/'actual_two_v2/verified_buffers/0273.gz';pin=next(x for x in ledger['reads']if x['path']==str(p))
 b=read(p)
 assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256']
 part=gzip.decompress(b)
 assert hashlib.sha256(part).hexdigest()==result['parent_part_sha256']
 originalwire=[json.loads(x)for x in gzip.decompress(part).splitlines()]
 added={'native_component_project_version','native_component_unit','input_role_units','metadata_overlay_version','approved_math_project_version'}
 assert len(originalwire)==179 and all(not(set(row)&added)for row in originalwire)
 counts=result['changed_field_counts']
 assert set(counts)==added|{'unit_basis','project_version'}
 assert counts['unit_basis']==179 and counts['project_version']==3
 assert {k:counts[k]for k in added}=={'native_component_project_version':179,'native_component_unit':179,'input_role_units':179,'metadata_overlay_version':179,'approved_math_project_version':3}
 # Actual full-wire comparison already enumerated every changed field. Since all
 # five extra names were absent in ALL parent rows, their differences are additions,
 # not changes/deletions of original fields. No old field other than unit/project changed.
 report={'status':'PASS_EXISTING_FIELD_INVARIANCE_WITH_EXPLICIT_AUDIT_ADDITIONS','pid':os.getpid(),'native_exit':0,'original_existing_fields_changed':{'unit_basis':179,'project_version':3},'all_other_original_fields_unchanged':True,'added_field_row_counts':{k:counts[k]for k in sorted(added)},'parent_rows_all_five_names_absent':179,'parent_buffer_sha_verified':True,'new_part_reopened':0,'old_originals_read':0,'math_calls':0,'reference_full179':result['reference_comparison'],'strict_first_run_exit2_retained':True,'strict_two_fields_total_only_claim':False,'scope_interpretation':'A53 public correct_once.py explicitly declares added_allowed five audit fields. This proof distinguishes existing-field invariance from additions; controller decides acceptance of these explicit appended fields.','reads':reads,'additional_self_and_checkpoint_read_bytes':sum(x['bytes']for x in reads),'elapsed_s':time.monotonic()-started,'rss_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)}
 (H/'existing_fields_addendum.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False),flush=True)
if __name__=='__main__':main()
