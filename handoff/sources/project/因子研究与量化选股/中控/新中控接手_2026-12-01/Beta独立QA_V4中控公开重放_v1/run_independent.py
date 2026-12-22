"""REAL answers CLI: requires a NEW exact controller authority. Never compares producer values."""
from pathlib import Path
import argparse,json,sys,os,time,signal,hashlib,gzip,csv,importlib.util
from dataclasses import asdict
from qa_runtime import Meter,Boundary,put,read_pin,StopQA,sample_memory,sha,finish_report
HERE=Path(__file__).resolve().parent;PROJECT=HERE.parents[4];CTL=PROJECT/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def gate(authority,expected_code):
 if authority.get('status')!='CONTROLLER_AUTHORIZE_C_BETA_INDEPENDENT_ANSWERS_V4':raise StopQA('PREPARATION_NOT_REAL_AUTHORITY')
 if authority.get('code_manifest')!=expected_code:raise StopQA('EXACT_CODE_MANIFEST_BINDING')
 return True

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--receipt',required=True);ap.add_argument('--receipt-sha256',required=True);ap.add_argument('--run-id',required=True);ap.add_argument('--resume',action='store_true');a=ap.parse_args();t0=time.monotonic()
 rp=Path(a.receipt).resolve()
 if rp.parent!=CTL:raise StopQA('CONTROLLER_RECEIPT_PATH')
 raw=rp.read_bytes()
 if sha(raw)!=a.receipt_sha256:raise StopQA('CONTROLLER_RECEIPT_HASH')
 auth=json.loads(raw);configraw=(HERE/'run_config.json').read_bytes();config=json.loads(configraw);wlraw=read_pin(config['input_whitelist']);w=json.loads(wlraw);controls=json.loads(read_pin(config['controls']))
 ready=json.loads((HERE/'CODE_READY.json').read_bytes());gate(auth,ready['manifest'])
 if auth.get('input_whitelist')!=config['input_whitelist']or auth.get('config_sha256')!=sha(configraw)or auth.get('caps')!=config['io_caps']:raise StopQA('EXACT_INPUT_SCOPE_AND_CAPS')
 if auth.get('scope')!={k:config[k]for k in ['source_id','project_version','daily_rows','namespace','targets','monthly_rows','decision']}:raise StopQA('EXACT_REAL_SCOPE')
 if not a.run_id or any(c not in 'abcdefghijklmnopqrstuvwxyz0123456789_-'for c in a.run_id):raise StopQA('RUN_ID')
 root=HERE/'runs'/a.run_id
 if root.exists()and not a.resume:raise StopQA('EXISTING_RUN_NO_AUTOREPLAY')
 root.mkdir(parents=True,exist_ok=True);meter=Meter(config['io_caps'],root,[q['path']for q in w['files']],controls['calendar']['path'])
 # All pre-audit metadata conservatively charged explicitly, no data bytes opened.
 meter.charge('control',len(raw)+len(configraw)+len(wlraw)+config['controls']['bytes']+(HERE/'CODE_READY.json').stat().st_size,rp,'bootstrap')
 loaded={str(Path(getattr(m,'__file__','')).resolve())for m in list(sys.modules.values())if getattr(m,'__file__',None)}
 for f in loaded:
  p=Path(f)
  if p.is_file():meter.charge('control',p.stat().st_size,p,'conservative_pre_audit_loaded_module')
 meter.output_storage_cap=config['output_storage'];sys.addaudithook(meter.audit)
 try:
  for q in json.loads(read_pin(ready['manifest']))['files']:read_pin(q)
  for q in controls['support_pins']:read_pin(q)
  # Reuse only the actual adopted boundary API and original role metadata.
  contract=json.loads(read_pin(controls['source_contract']));old=json.loads(Path(contract['v16_contract']).read_bytes());entry=Path(old['stage5_reader']);sys.path.insert(0,str(entry.parent));sp=importlib.util.spec_from_file_location('_c_beta_actual_stage5',entry);module=importlib.util.module_from_spec(sp);sp.loader.exec_module(module);reader=module.Stage5Reader();identity=reader.guard_identity();decisions=[]
  for sid,role,fields in old['original_qualifications']:
   if sid!=config['source_id']:continue
   d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=old['stage5_approval']);decisions.append(asdict(d))
   if not d.allowed:raise StopQA('STAGE5_ROLE_DENIED')
  if len(decisions)!=1:raise StopQA('EXPECTED_ONE_BETA_ROLE')
  del reader,module
  put(root/'guard.json',dict(decisions=decisions,paid_body_before_guard=0),meter);sample_memory(config['RSS']);meter.authorized=True
  raw=read_pin(controls['calendar']);calendar=list(csv.DictReader(gzip.decompress(raw).decode().splitlines()))
  identity=dict(authority_sha=a.receipt_sha256,code_manifest=ready['manifest'],whitelist=config['input_whitelist'],config_sha=sha(configraw));boundary=Boundary(root,identity,meter,a.resume)
  # Carry last checkpoint self-write upper bound separately, never hide it.
  if a.resume:meter.charge('checkpoint',65536,root/'checkpoint.json','conservative_checkpoint_last_selfwrite_carry')
  def timeout(*_):raise StopQA('QA_TIME_LIMIT_NO_AUTOREPLAY')
  signal.signal(signal.SIGALRM,timeout);signal.setitimer(signal.ITIMER_REAL,max(.001,config['seconds']-(time.monotonic()-t0)))
  from qa_engine import run_answers,oracle_module
  math=oracle_module(config['independent_math']);print('C_REAL_GUARDS_PASS_PID',os.getpid(),flush=True)
  put(root/'start.json',dict(PID=os.getpid(),command=sys.argv,producer_result_opens=0),meter)
  result=run_answers(w,root,meter,config,calendar,math,boundary);put(root/'actual_result.json',dict(status='INDEPENDENT_ANSWERS_COMPLETE_WAIT_COMPARISON',answers=result,PID=os.getpid(),seconds=time.monotonic()-t0,producer_result_opens=0),meter)
 except BaseException as e:
  # If budget disallows a final diagnostic, retain earlier checkpoint and stderr.
  try:put(root/'FAILED_RETAINED.json',dict(error=repr(e),PID=os.getpid(),automatic_replay=False),meter)
  except BaseException:pass
  raise
 finally:
  signal.setitimer(signal.ITIMER_REAL,0)
  try:
   io_end=finish_report(root,meter);print('C_QA_IO_END',json.dumps(io_end),flush=True)
  finally:meter.active=False
if __name__=='__main__':main()
