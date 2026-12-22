"""One authorized compare-only run. No old source or formula execution."""
from pathlib import Path
import sys,json,hashlib,argparse,time,os,signal,resource
from boundary import load,authority_check,meter_class,real_stage5_lineage_guard
from compare_engine import run_comparison,decode
HERE=Path(__file__).resolve().parent;PROJECT=HERE.parents[3];CTL=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def main():
 ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--run-id',required=True);a=ap.parse_args();started=time.monotonic()
 rp=Path(a.receipt).resolve()
 if rp.parent!=CTL:raise ValueError('CONTROLLER_RECEIPT_PATH')
 raw=rp.read_bytes()
 if hashlib.sha256(raw).hexdigest()!=a.receipt_sha256:raise ValueError('CONTROLLER_RECEIPT_SHA')
 auth=decode(raw);cfgraw=(HERE/'config.json').read_bytes();cfg=decode(cfgraw);readyraw=(HERE/'CODE_READY.json').read_bytes();ready=decode(readyraw);authority_check(auth,cfg,ready,hashlib.sha256(cfgraw).hexdigest())
 if not a.run_id or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for c in a.run_id):raise ValueError('RUN_ID')
 if auth.get('run_id')!=a.run_id:raise ValueError('EXACT_AUTHORIZED_RUN_ID')
 if not(HERE/'runs').resolve().is_relative_to(HERE.resolve()):raise ValueError('RUN_ROOT_SYMLINK_OUTSIDE_COMPONENT')
 root=HERE/'runs'/a.run_id
 if root.exists():raise ValueError('EXISTING_RUN_NO_AUTOMATIC_REPLAY')
 root.mkdir(parents=True,exist_ok=False)
 runtime=load(cfg['runtime'],'_frozen_v4_compare_runtime');wraw=runtime.read_pin(cfg['payload_whitelist']);white=decode(wraw);ctrlraw=runtime.read_pin(cfg['stage5_controls']);ctrl=decode(ctrlraw);bindingraw=runtime.read_pin(cfg['metadata_bindings']);bindings=decode(bindingraw)
 if len(white['files'])!=430 or sum(q['bytes']for q in white['files'])!=184404242:raise ValueError('EXACT430_SCOPE')
 M=meter_class(runtime);meter=M(cfg['caps'],root,[q['path']for q in white['files']],ctrl['calendar']['path']);meter.output_storage_cap=cfg['output_storage'];meter.set_boundaries(cfg['forbidden_source_roots'],[q['path']for q in bindings['files']+bindings['D_commit_receipt_pins']+ctrl['support_pins']]+[ctrl['source_contract']['path']])
 # Explicit pre-audit control bytes plus conservative loadedmodulefile-size reserve.
 meter.charge('control',len(raw)+len(cfgraw)+len(readyraw)+len(wraw)+len(ctrlraw)+len(bindingraw)+cfg['runtime']['bytes']*2,rp,'explicit_bootstrap')
 seenfiles=set()
 for m in list(sys.modules.values()):
  f=getattr(m,'__file__',None)
  if f and Path(f).is_file():seenfiles.add(str(Path(f).resolve()))
 for f in seenfiles:meter.charge('control',Path(f).stat().st_size,f,'preloaded_module_file_size_reserve')
 sys.addaudithook(meter.audit);exitcode=1
 def stop(*_):raise TimeoutError('COMPARISON_TIME_LIMIT_NO_REPLAY')
 signal.signal(signal.SIGALRM,stop);signal.setitimer(signal.ITIMER_REAL,max(.001,cfg['seconds']-(time.monotonic()-started)))
 try:
  for q in decode(runtime.read_pin(ready['manifest']))['files']:runtime.read_pin(q)
  for q in bindings['files']:runtime.read_pin(q)
  # These only establish frozen payload tuple closure, never open payloads.
  qapi=decode(runtime.read_pin(cfg['D28_qa_interface']));out=decode(runtime.read_pin(cfg['D28_output_manifest']));c=decode(runtime.read_pin(cfg['independent_answer_manifest']));accepted={q['path']:(q['bytes'],q['sha256'])for q in out['files']+c['files']}
  for q in white['files']:
   if accepted.get(q['path'])!=(q['bytes'],q['sha256'])or Path(q['path']).stat().st_size!=q['bytes']:raise ValueError('PAYLOAD_TUPLE_CLOSURE_OR_STAT')
  proof=real_stage5_lineage_guard(ctrl,runtime,cfg['source_id']);runtime.put(root/'guard.json',proof,meter)
  pure=load(cfg['pure_comparator'],'_accepted_frozen_pure_compare');typed=load(cfg['typed_helper'],'_accepted_frozen_typed_details');meter.authorized=True
  runtime.put(root/'started.json',dict(PID=os.getpid(),command=sys.argv,receipt_sha256=a.receipt_sha256,code_manifest=ready['manifest'],independent_answers_fixed_before_producer_read=True),meter);print('COMPARE_GUARDS_PASS_PID',os.getpid(),flush=True)
  result=run_comparison(white,root,meter,cfg,pure,typed,runtime.read_pin,runtime.put)
  result.update(PID=os.getpid(),seconds=time.monotonic()-started,phase_IO_before_finalreports=meter.used.copy(),prior_phase_upper=cfg['prior_phase_upper'],project_cumulative_before_finalreports={k:cfg['prior_phase_upper'][k]+meter.used[k]for k in meter.used});runtime.put(root/'result.json',result,meter);exitcode=0 if result['status']=='PASS_FULL_FIXED_COMPARISON'else 2
 except BaseException as e:
  try:runtime.put(root/'FAILED_RETAINED.json',dict(error=repr(e),PID=os.getpid(),automatic_replay=False),meter)
  except BaseException:pass
  raise
 finally:
  signal.setitimer(signal.ITIMER_REAL,0)
  try:
   runtime.put(root/'terminal_resources.json',dict(PID=os.getpid(),exit_code=exitcode,seconds=time.monotonic()-started,RSS_highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,scope='wholeprocess imports/bootstrap+comparison, not simultaneoustreeRSS'),meter);final=runtime.finish_report(root,meter);print('COMPARE_FINAL_IO',json.dumps(final),flush=True)
  finally:meter.active=False
 if exitcode:raise SystemExit(exitcode)
if __name__=='__main__':main()
