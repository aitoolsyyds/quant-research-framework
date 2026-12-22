"""Read-only reproduction of original parent master retention; no runtime/formulas."""
from pathlib import Path
import sys,gc,json,os,resource,importlib.util,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_remaining_queue_v2';sys.path.insert(0,str(V2));import api
R=api.load(V2/'run.py','_actual_parent_module_metadata_probe');observe=api.load(G/'technical_27_2024_memory_candidate_v1/observe.py','_actual_scalar_current_rss_probe')
def rss():return observe.current_rss()
def snapshot(stage):return dict(stage=stage,current_rss_bytes=rss(),pid=os.getpid())
rows=[snapshot('same_parent_imports_before_master')]
master=api.control();rows.append(snapshot('after_original_api_control_full_master'))
selected=master['blocks'][:1];rows.append(snapshot('pilot_selected_master_still_references_all62'))
ids=tuple(p['id']for p in selected);count=len(master['blocks']);del selected,master;collected=gc.collect();rows.append(snapshot('after_delete_master_keep_only_scope_ids_gc'))
out=dict(status='ACTUAL_CURRENT_RSS_METADATA_ONLY_REPRODUCTION_NOT_OLD_PARENT_TELEMETRY',master_bytes=(V2/'PLAN.json').stat().st_size,total_master_scopes=count,selected_ids=ids,gc_collected=collected,samples=rows,master_retained_increment_bytes=rows[1]['current_rss_bytes']-rows[0]['current_rss_bytes'],release_drop_bytes=rows[2]['current_rss_bytes']-rows[3]['current_rss_bytes'],remaining_allocator_increment_bytes=rows[3]['current_rss_bytes']-rows[0]['current_rss_bytes'],peak_process_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,factor_calls=0,input_payloads_read=False)
(H/'METADATA_RSS_PROBE.json').write_text(json.dumps(out,indent=2));print(json.dumps(out))
