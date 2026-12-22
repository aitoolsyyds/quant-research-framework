"""Reuse D111 execute(prior=...) and preserve every original bucket in place."""
from pathlib import Path
import argparse,json,hashlib,sys,os
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'adapters'));import entry
sys.path.insert(0,str(PIPE/'adapters/author_rule_v2'));import versioned

def checked(ref):
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'];return json.loads(raw)
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def context(task):
 ctl=json.loads((HERE/'RECOVERY_PLAN.json').read_bytes());record=ctl['tasks'][task];policy=checked(ctl['policy']);checked(ctl['inventory']);checked(record['source_attempt']);old_policy=checked(record['source_policy'])
 periods=record['periods'];parts=entry.fiscal_context(policy,periods,execution=True);old=entry.fiscal_context(old_policy,periods)
 assert parts[-1]['calculation_plan']==old[-1]['calculation_plan']==record['calculation_plan']
 frozen=versioned.replace_ready(entry.read_ref(policy['adapter_controls']['author_rule_v2_expectations']),periods,parts[-1],entry.read_ref)
 assert frozen['independent_ready']==record['versioned_expectations']
 return ctl,record,policy,(*parts[:-1],frozen)

def compute(task):
 ctl,record,policy,parts=context(task);batch,old,runtime,plans,inputs,frozen=parts
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 out=Path(record['new_output']);assert out==HERE/'runs'/('recovery.'+task) and not out.exists()
 source=Path(record['source_attempt']['path']).parent
 bodies=set()
 for refs in [record['versioned_expectations'],entry.fiscal_context(checked(record['source_policy']),record['periods'])[-1]['independent_ready']]:
  for period,ref in refs.items():bodies.add(Path(checked(ref)['months'][period]['expected_rows']['path']))
 def audit(event,args):
  if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
  path=Path(os.fsdecode(args[0])).absolute();mode=args[1];flags=args[2]
  if path in bodies:raise PermissionError('independent numerical expectation prohibited in production')
  writes=(isinstance(mode,str) and any(c in mode for c in 'wax+')) or (isinstance(flags,int) and flags&(os.O_WRONLY|os.O_RDWR|os.O_TRUNC|os.O_CREAT))
  if path.is_relative_to(source) and writes:raise PermissionError('original producer output is read-only')
 sys.addaudithook(audit)
 prior={}
 for period,refs in record['retained'].items():
  runtime.samples=runtime.sample_by_month[period];prior[period]={}
  for bucket,ref in refs.items():
   checked(ref);batch.verified_commit(old,runtime,ref,plans[period],'REAL',True,expected_dir=source/('period='+period));prior[period][int(bucket)]=ref
 out.parent.mkdir(exist_ok=True);out.mkdir()
 with (out/'native_events.jsonl').open('x') as log:
  def event(row):log.write(json.dumps(row,ensure_ascii=False)+'\n');log.flush()
  reader=runtime.provider.d92.PreparedReader(runtime.pins,event,old.CAPS['prepared_bytes'])
  result=batch.execute(old,runtime,plans,reader,'REAL',out,event,prior)
 for period,row in result.items():
  assert row['retained_buckets']==len(prior[period]) and row['new_buckets']==len(record['missing'][period]) and len(row['buckets'])==64
  for ref in record['retained'][period].values():checked(ref)
 assert len(reader.seen)==709 and reader.bytes==350760923
 (out/'RECOVERY_PRODUCED.json').write_text(json.dumps(dict(status='MIXED_ORIGINAL_NEW_PRODUCED_PENDING_INDEPENDENT_CHECK',pid=os.getpid(),task=task,policy=ctl['policy'],source_attempt=record['source_attempt'],result=pin(out/'result.json'),retained=record['retained'],effects=False),ensure_ascii=False,indent=2))

def independent(task):
 ctl,record,policy,parts=context(task)
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 from mixed_compare import compare
 out=Path(record['new_output']);made=json.loads((out/'RECOVERY_PRODUCED.json').read_bytes())
 assert made['task']==task and made['source_attempt']==record['source_attempt'] and made['policy']==ctl['policy']
 result=checked(made['result']);reports=[]
 source=Path(record['source_attempt']['path']).parent
 for period in record['periods']:
  produced=result['months'][period];commits={v['bucket']:v['commit'] for v in produced['buckets']}
  assert len(commits)==64 and produced['retained_buckets']==len(record['retained'][period])
  for bucket,ref in record['retained'][period].items():assert commits[int(bucket)]==ref
  for bucket in record['missing'][period]:assert Path(commits[bucket]['path']).parent.parent==out/('period='+period)
  reports.append(compare(policy,period,record['calculation_plan']['months'][period],record['versioned_expectations'][period],commits,[source/('period='+period),out/('period='+period)]))
 with (out/'RECOVERY_INDEPENDENT_CHECK.json').open('x') as f:json.dump(dict(status='MIXED_INDEPENDENT_CHECK_PASSED_NOT_FORMALLY_POSTED',pid=os.getpid(),producer_pid=made['pid'],task=task,result=made['result'],reports=reports,effects=False,all_keys_independent_arithmetic=False),f,ensure_ascii=False,indent=2)

if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('action',choices=['plan','compute','check']);p.add_argument('task');a=p.parse_args()
 if a.action=='compute':compute(a.task)
 elif a.action=='check':independent(a.task)
 else:
  ctl,r,_,_=context(a.task);print(json.dumps(dict(task=a.task,missing=r['missing'],retained={m:len(v) for m,v in r['retained'].items()},production_started=False,effects=False)))
