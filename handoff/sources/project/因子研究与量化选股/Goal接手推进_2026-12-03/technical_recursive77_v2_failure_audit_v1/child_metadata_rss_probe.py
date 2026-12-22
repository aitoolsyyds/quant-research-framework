from pathlib import Path
import sys,gc,json,resource,os
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_remaining_queue_v2';sys.path.insert(0,str(V2));import api
observe=api.load(G/'technical_27_2024_memory_candidate_v1/observe.py','_child_metadata_scalar_rss')
rows=[]
def snap(label):rows.append(dict(stage=label,current_rss_bytes=observe.current_rss(),pid=os.getpid()))
snap('api_import_before_original_child_preflight');p=api.preflight(V2/'scopes/block_244');snap('after_actual_child_preflight_scope_retained');ns,proof=api.bound(V2/'scopes/block_244');snap('after_actual_freeze_and_private_bound');gc.collect();snap('after_gc_original_scope_functions_retained')
out=dict(status='CHILD_METADATA_PATH_ACTUAL_RSS_NO_RUNTIME_FORMULAS',samples=rows,preflight_resident_increment=rows[1]['current_rss_bytes']-rows[0]['current_rss_bytes'],bound_resident_increment=rows[2]['current_rss_bytes']-rows[0]['current_rss_bytes'],post_gc_increment=rows[3]['current_rss_bytes']-rows[0]['current_rss_bytes'],peak_process_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,master_retained_in_budget_snapshot=False,factor_calls=0,quote_rows_loaded=False)
(H/'CHILD_METADATA_RSS_PROBE.json').write_text(json.dumps(out,indent=2));print(json.dumps(out))
