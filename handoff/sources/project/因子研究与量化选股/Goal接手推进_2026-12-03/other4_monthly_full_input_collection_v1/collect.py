"""One-shot completion collector for64disjoint monthly-input buckets; never factor acceptance."""
from pathlib import Path
import json,hashlib,time,sys
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PIPE=BASE.parent/'本地自动流水线_2026-12-03';sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity

def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def doc(p):return json.loads(p.read_bytes())
def save(p,x):
 with p.open('x') as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
def main():
 ordinary=BASE/'other4_monthly_remaining61_input_v1';special=BASE/'other4_monthly_special2_input_v1';launch=doc(ordinary/'LAUNCH.json');identity=process_identity(launch['pid']);save(HERE/'WAIT.json',dict(pid=launch['pid'],identity=identity,launch=pin(ordinary/'LAUNCH.json'),effects=False))
 while not (ordinary/'TERMINAL.json').exists():
  assert not (ordinary/'FAILURE.json').exists(),'ORDINARY_INPUT_PREPARATION_FAILED';assert identity is not None and process_identity(launch['pid'])==identity,'ORDINARY_INPUT_PROCESS_MISSING_WITHOUT_TERMINAL';time.sleep(2)
 assert doc(ordinary/'TERMINAL.json')['buckets']==61 and doc(special/'TERMINAL.json')['buckets']==2
 with np.load(BASE/'other4_monthly_preparation_v1/MONTHLY_QUALIFICATION.npz',allow_pickle=False) as z:native=z['native'].copy();active=(z['state']==1).any(axis=0)
 records=[]
 for bucket in range(64):
  task=f'bucket{bucket:02d}';package=BASE/'other4_monthly_bucket00_input_v1' if bucket==0 else special if bucket in {27,30} else ordinary;root=package if bucket==0 else package/'runs'/task;ready=doc(root/'INPUT_READY.json');check=doc(root/'ROOT_INPUT_ACCEPTANCE.json');assert check['input']==pin(root/'INPUT_READY.json');assert ready['selected_natives']==int(((native%64==bucket)&active).sum());assert ready['extension_rows']==check['extension_rows'] and ready['volume_rows']==check['volume_rows'];assert ready['factor_formula_calls']==0 and not ready['efficacy_authorized'];refs=[]
  for phase in (['prepare'] if bucket==0 else ['prepare','check']):
   a=package/'native'/task/(phase+'.launch.json');e=package/'native'/task/(phase+'.exit.json');l=doc(a);x=doc(e);assert x['native_exit']==0 and x['reason'] is None and x['pid']==l['pid'] and x['identity']==l['identity'];assert x['peak_sampled_rss']<=l['rss_cap'];refs.extend([pin(a),pin(e)])
  for key in ['prefix','monthly_extension','monthly_volume']:assert pin(Path(ready[key]['path']))==ready[key]
  records.append(dict(bucket=bucket,ready=pin(root/'INPUT_READY.json'),check=pin(root/'ROOT_INPUT_ACCEPTANCE.json'),native=refs,selected_natives=ready['selected_natives'],prefix_rows=ready['prefix_rows'],extension_rows=ready['extension_rows'],volume_rows=ready['volume_rows'],volume_states=ready['volume_states'],finite_monthly_return_cases=check['finite_monthly_return_cases'],finite_volume_cases=check['finite_volume_cases'],prototype_check_evidence='Completed root exec readback;no separate check subprocess receipt' if bucket==0 else 'Bounded native check exit0'))
 assert len(records)==64 and {r['bucket'] for r in records}==set(range(64))
 result=dict(status='ALL64_BUCKET_FOUR_MONTHLY_SOURCE_SHARED_INPUTS_PREPARED_AND_READ_BACK_NOT_FACTOR_PRODUCTION',buckets=64,selected_native_union=sum(r['selected_natives'] for r in records),reused_prefix_rows=sum(r['prefix_rows'] for r in records),new_extension_rows=sum(r['extension_rows'] for r in records),monthly_volume_rows=sum(r['volume_rows'] for r in records),finite_monthly_return_input_cases=sum(r['finite_monthly_return_cases'] for r in records),finite_volume_input_cases=sum(r['finite_volume_cases'] for r in records),records=records,qualification_scope=pin(BASE/'other4_monthly_preparation_v1/SCOPE_READY.json'),factor_values_computed=0,formal_factor_ledger_updated=False,full_reference_unknowns_preserved=True,efficacy_authorized=False,effects=False);save(HERE/'FINAL_INPUT_ACCEPTANCE.json',result);print(json.dumps({k:v for k,v in result.items() if k!='records'}))
if __name__=='__main__':
 try:main()
 except BaseException as e:save(HERE/'FAILURE.json',dict(exception=repr(e),effects=False));raise
