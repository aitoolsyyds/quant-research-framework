"""Reuse original accepted qualification gates, never invent Stage5 role labels."""
from pathlib import Path
import hashlib,json,sys
from api import H,checked
from new8_components import load,bound_components,N

def _require(group,source_ids):
 c=bound_components(group);allowed={r['source_id']for r in c['records']}
 if not set(source_ids)<=allowed:raise ValueError('EXACT_ADOPTED_NEW8_GROUP_SOURCE_IDS')
 if group=='D24_SHARED_NATIVE_COHORT_INDEX':
  folder=N/'D_收入研发真实计算runner_v24';sys.path.insert(0,str(folder));gate=load('_B15_original_D24_gate',folder/'gate.py');out=gate.require(json.loads((folder/'run_contract.json').read_text()));return dict(group=group,original_gate=out,data_opened=False)
 if group=='D26_SHARED_MONTHLY_TARGET_CONTEXT':
  folder=N/'D_市场共享投影与消费runner_v26';sys.path.insert(0,str(folder));gate=load('_B15_original_D26_gate',folder/'monthly_gate.py');m=json.loads((folder/'monthly_contract.json').read_text());p=folder/'CODE_READY.json';out=gate.preflight_monthly(m['authority']['path'],m['authority']['sha256'],hashlib.sha256(p.read_bytes()).hexdigest());return dict(group=group,status=out['status'],original_stage5_decisions=out['original_stage5_decisions'],source_monthly_authority=m['authority'],data_opened=False)
 if group=='HT_MAMA_SHARED_FULL_STATE_V19':
  from worker_binding import current_worker
  worker=current_worker('_B15_exact_current_role_worker')
  entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(entry.parent));rd=worker.module('_B15_HT_actual_Stage5',entry).Stage5Reader();worker.GUARDS.clear()
  for sid in source_ids:worker.guards(dict(_sid=sid,role_bindings=[dict(input='inReal',actual_fields=['stocks.close'])]),rd)
  return dict(group=group,stage5_identity=rd.guard_identity(),guards=worker.GUARDS,current_worker_binding=worker.__B_WORKER_BINDING__,data_opened=False)
 raise ValueError('UNKNOWN_NEW8_GROUP')


def require(group,source_ids):
 prior=list(sys.path)
 try:return _require(group,source_ids)
 finally:sys.path[:]=prior
