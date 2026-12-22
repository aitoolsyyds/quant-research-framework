"""Metadata/fullqualification read only; never collect or decode final row streams."""
from final_common import *
plan=verify();masks,refs,axis,arrays=F.fullmasks();need(len(axis)==21052 and len(masks)==192,'COMPLETE_FULLMASK_METADATA')
progress=doc(Q/'PROGRESS.json');owner=doc(Q/'LAUNCH.json')
need(owner['pid']==66390,'EXACT_QUEUE_OWNER');terminal=Q/'attempts/1796331771034266000_66390/TERMINAL.json'
save(H/'PREFLIGHT.json',dict(status='METADATA_AND192_REAL_FULLMASKS_CHECKED_NO_COLLECTION_OR_FINAL_ROWS',planned_keys=489677,planned_buckets=64,planned_batches=sum(len(r['batch_counts'])for r in plan['buckets']),full_namespace=21052,months=192,unknown_min=min(r['unknown']for r in masks.values()),unknown_max=max(r['unknown']for r in masks.values()),complete_reference_months=[m for m,r in masks.items()if r['unknown']==0],mask_pins=refs,queue_owner=owner,queue_terminal_present=terminal.exists(),observed_queue_completed_batches=progress['completed_batches'],observed_queue_keys=progress['keys'],historical_extension=dict(project_version=PV,context_version=CV,scope_version=SCOPE_VERSION,status='PREPARED_FOR_ROOT_REVIEW_NOT_AUTOMATIC_202012_AUTHORITY'),formal_credit=0,final_rows_generated=False,official_write=False))
print('PASS metadata525 batches/489677keys and192 full21052 qualification masks; no final computation')
