"""Actual pair validation entry; invoke only under ROOT bounded native supervision after original exit."""
import gzip,hashlib,importlib.util,json,os,sys
from collections import Counter
from pathlib import Path
from adapter import checked,pin,offsets,partial_checker
from receipts import program_contract,failure_contract,output_contract,PROGRAM,RELEASE
from runtime_binding import assert_runtime,snapshot
HERE=Path(__file__).absolute().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03'

def need(ok,why):
 if not ok:raise ValueError(why)

def doc(ref):return json.loads(checked(ref).read_text())

def module(path,name):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def bound(plan):
 # All supplied boundary refs were frozen before validation; no Boolean-only acceptance.
 for ref in plan['source_pins']:checked(ref)
 r=doc(plan['request']);gold=doc(plan['gold']);capsule=doc(plan['shared_manifest'])
 need(r['scope']==plan['scope'] and gold['request']==plan['request'] and gold['scope']==r['scope'] and capsule['request']==plan['request'],'FULL_REQUEST_GOLD_CAPSULE_BINDING')
 launch=doc(plan['launch']);exit=doc(plan['exit'])
 need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['pid']==launch['pid'] and exit['identity']==launch['identity'] and launch['argv']==plan['original_argv'] and launch['rss_cap']==1<<30,'EXACT_ORIGINAL_OWNER_NATIVE_EVIDENCE')
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
 need(process_identity(launch['pid'])!=tuple(launch['identity']),'OWNER_STILL_ACTIVE')
 if plan['kind']=='FAILED_ORIGINAL_PREFIX':
  need(exit['native_exit']!=0,'EXPECTED_REAL_FAILURE');failure_contract(plan,launch,exit)
 elif plan['kind']=='NEW_NATIVE_SEGMENT':
  ready=doc(plan['segment_ready']);need(exit['native_exit']==0 and exit['reason'] is None and ready['native_pid']==exit['pid'] and ready['request']==plan['request'] and ready['offsets']==plan['offsets'],'NEW_SEGMENT_ACTUAL_NATIVE0')
 else:raise ValueError('EXPLICIT_EVIDENCE_CATEGORY')
 output_contract(plan,launch,exit)
 # Original metadata/source closure pins, not quote bytes, are reread here. Original Market hash verification is separately inherited from the pinned execution path.
 for group in [r['code'],r.get('source_bindings',{})]:
  def walk(value):
   if isinstance(value,dict):
    if {'path','sha256','bytes'}<=value.keys():checked(value)
    else:
     for v in value.values():walk(v)
   elif isinstance(value,list):
    for v in value:walk(v)
  walk(group)
 return r,gold,capsule,launch,exit

def inventory(r,selected):
 import numpy as np
 with np.load(checked(r['input']['output_mask']),allow_pickle=False) as mask:
  axis=mask['native'];b=r['scope']['bucket'];all_dates=[str(d) for d,row in zip(mask['observations'].tolist(),mask['state'],strict=True) if any(int(n)%64==b and s==1 for n,s in zip(axis,row,strict=True))]
 valid=offsets(selected,len(all_dates),8,maximum=32)
 return {i:all_dates[i:i+8] for i in valid},len(all_dates)

def validate(plan,target,plan_ref,actual_argv):
 argv=program_contract(plan,plan_ref);runtime=assert_runtime(argv,actual_argv,plan['validation_invocation']);need(str(target)==plan['validation_invocation']['target'],'ACTUAL_VALIDATION_TARGET')
 r,g,capsule,launch,exit=bound(plan);blocks,total=inventory(r,plan['offsets']);out=Path(plan['pair_directory']);need(out.is_absolute(),'ABSOLUTE_PAIR_OWNER')
 files=[];counts=Counter();digest=hashlib.sha256();keys=0
 for i,days in blocks.items():
  p=out/f'part{i:03d}.jsonl.gz';t=out/f'ranks{i:03d}.json.gz'
  # Missing pair/truncation raises and is never removed or repaired.
  pair=[pin(p),pin(t)];need(pair==plan['pairs'][str(i)],'POST_TERMINAL_EXACT_FROZEN_PAIR_PINS')
  previous=None
  with gzip.open(p,'rb') as f:
   for line in f:
    row=json.loads(line);key=[row['period'],row['native'],row['source_id'],row['component']]
    need(row['period'] in days and (previous is None or previous<key),'PER_BLOCK_EXACT_DATES_AND_SORT_ORDER')
    previous=key;counts[row['state']]+=1;keys+=1;digest.update(json.dumps(key,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()+b'\n')
  files.extend(pair)
 ready=dict(request=plan['request'],shared_manifest=plan['shared_manifest'],origin=capsule['origin'],output_scope=r['scope'],states=dict(counts),keys=keys,key_sha256=digest.hexdigest(),files=files,sources=26,effects=False,status='VIRTUAL_PARTIAL_METADATA_NOT_ORIGINAL_COMPUTE',provenance_category=plan['kind'])
 sys.path.insert(0,str(PIPE/'other39_cross26'));import check as original
 sys.path.insert(0,str(GOAL/'cross26_check_stream_v3'));from check_entry import source_function;from stream_trace import stream_trace
 original_ready=out/'RESULT_READY.json';virtual_ref=dict(path=str(original_ready),bytes=-1,sha256='VIRTUAL_PARTIAL_METADATA_ONLY')
 real_pin=original.pin;real_doc=original.doc
 code,extra=partial_checker(source_function((PIPE/'other39_cross26/check.py').read_text()),[d for ds in blocks.values() for d in ds])
 ns=vars(original)|extra|dict(pin=lambda p:virtual_ref if p==original_ready else real_pin(p),doc=lambda ref:ready if ref==virtual_ref else real_doc(ref),STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,original.read))
 exec(code,ns);receipt=ns['compare'](plan['request'],plan['gold'],out,target/'PARTIAL_CHECK.json')
 proof=dict(validation_launch_argv=argv,validation_runtime_argv=runtime,validation_runtime_identity=snapshot(),validation_plan=plan_ref,validation_program=pin(PROGRAM),validation_release=pin(RELEASE),validation_argv=argv,original_failure_binding=plan.get('original_failure_binding'),owner_output_binding=plan.get('owner_output_binding'),segment_execution_binding=plan.get('segment_execution_binding'),segment_execution=plan.get('segment_execution'),segment_ready=plan.get('segment_ready'),status='ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS',kind=plan['kind'],scope=r['scope'],request=plan['request'],gold=plan['gold'],launch=plan['launch'],exit=plan['exit'],offsets=list(blocks),full_output_endpoints=total,keys=keys,states=dict(counts),pairs=files,partial_check=receipt,validation_pid=os.getpid(),full_year_pass=False,formal_credit=0,all_key_arithmetic=False)
 (target/'PAIR_VALIDATION.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2));return proof

if __name__=='__main__':
 need(len(sys.argv)==3,'PLAN_REF_JSON_AND_FRESH_TARGET');ref=json.loads(Path(sys.argv[1]).read_text());p=doc(ref);target=Path(sys.argv[2]).absolute();target.mkdir(exist_ok=False);print(json.dumps(validate(p,target,ref,sys.orig_argv),ensure_ascii=False))
