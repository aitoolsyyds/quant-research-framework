"""Adopt the exact 2017 separate independent receipt, retaining failed native check001."""
from pathlib import Path
import json,hashlib,importlib.util,sys
HERE=Path(__file__).resolve().parent
PIPE=HERE.parent/'本地自动流水线_2026-12-03'
source=PIPE/'validation/month61_annual_posting_v2/post.py'
assert hashlib.sha256(source.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
spec=importlib.util.spec_from_file_location('_annual_post_v2_sidecar',source);v=importlib.util.module_from_spec(spec);spec.loader.exec_module(v)
S=v.shared;need=v.need

def verify():
 p=PIPE/'month61_execution_E_v1/native_state/attempts/month61.14.2017/check-003-sidecar/independent_receipt.json'
 r,rp=S.doc(p,'0254dd383a613432c5e4664befd20aab337672c3fcef71413809295349478013')
 inv,ip=S.doc(S.INVENTORY,S.INV_SHA);axis,=[x for x in inv['rows'] if (x['bucket'],x['year'])==(14,2017)]
 counts=dict(structure=dict(mode='full',checked=axis['keys'],expected=axis['keys'],differences=0),numeric=dict(mode='prespecified_sample',checked=axis['source_expectation_keys'],expected=axis['source_expectation_keys'],differences=0))
 need(axis['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and not axis['official_receipts'],'EXACT_UNBOOKED_SCOPE')
 need(r['status']=='passed' and r['complete'] is True and r['task_id']=='month61.14.2017' and r['task_identity']=='3f7caf7ab87ca83e312f79884ef576ca74e3819dd9bb122dbe5169ee26f2da90','EXACT_SIDECAR_RECEIPT')
 scope=r['scope'];need(scope['family']=='MONTH61' and scope['bucket']==14 and scope['year']==2017 and scope['stage']=='calculation_correctness_only' and scope['efficacy_authorized'] is False,'EXACT_SCOPE')
 need(scope['full_key_sha256']==axis['full_key_sha256'] and scope['sample_key_sha256']==axis['source_expectation_keys_sha256'] and r['observed']['counts']==counts,'EXACT_AXES_AND_COVERAGE')
 need(r['comparison']['passed'] is True and r['comparison']['abs']==1e-12 and r['comparison']['rel']==1e-10,'ORIGINAL_TOLERANCES')
 for pin in r['observed']['pins']+r['artifacts']:
  raw,got=S.bounded(Path(pin['path']),pin['sha256']);need('bytes' not in pin or pin['bytes']==got['bytes'],'PIN_SIZE')
 folder=p.parent.parent;cp=folder/'compute-001/exit.json';op=folder/'check-001/exit.json'
 c,cr=S.doc(cp,hashlib.sha256(cp.read_bytes()).hexdigest());old,orr=S.doc(op,hashlib.sha256(op.read_bytes()).hexdigest())
 need(c['phase']=='compute' and c['attempt']==1 and c['native_exit']==c['supervisor_exit']==0 and c['reason'] is None,'ORIGINAL_COMPUTE_SUCCESS')
 need(old['phase']=='check' and old['attempt']==1 and old['native_exit']==-15,'ORIGINAL_INTERRUPTION_PRESERVED')
 return dict(scope='month61.14.2017',formal_keys=axis['keys'],independent_samples=axis['source_expectation_keys'],acceptance=rp,inventory=ip,receipt=rp,native=dict(compute=cr,original_interrupted_check=orr),check_kind='SEPARATE_INDEPENDENT_SIDECAR_RECEIPT_NOT_SCHEDULER_EXIT',full_key_sha256=scope['full_key_sha256'],sample_key_sha256=scope['sample_key_sha256'],all_keys_independent_arithmetic=False,effects=False)

def tests(record):
 state=S.snapshot(S.CTL);added,after=v.changes(S.CTL,state,[record]);need(added==[record['scope']],'NEW_SCOPE_ONCE')
 need(v.changes(S.CTL,{'raw':after},[record])==([],{}),'IDEMPOTENT_REPEAT')
 try:v.changes(S.CTL,{'raw':after},[record|{'formal_keys':record['formal_keys']+1}])
 except ValueError:pass
 else:raise ValueError('EVIDENCE_CONFLICT_NOT_REJECTED')
 return dict(new_scope_once=True,duplicate_noop=True,conflicting_evidence_rejected=True,official_write=False)
if __name__=='__main__':
 record=verify();action=sys.argv[1]
 if action=='test':result=tests(record)
 elif action=='plan':result=dict(eligible=v.changes(S.CTL,S.snapshot(S.CTL),[record])[0],official_write=False)
 elif action=='post':result=v.publish(S.CTL,[record])
 else:raise ValueError('UNKNOWN_ACTION')
 print(json.dumps(result,ensure_ascii=False,sort_keys=True))
