"""One source scope, explicit failed-prefix retention; no generic common/support module."""
from pathlib import Path
from hashlib import sha256
from types import FunctionType
from collections import Counter
import ast,copy,gzip,importlib.util,json,os,sys
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'other6_native_50_2020_v1';PIPE=G.parent/'本地自动流水线_2026-12-03';TASK='other39-daily6.50.2020';OUT=H/'outputs/merged'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r and Path(r['path']).resolve()==Path(r['path']),'PIN_OR_PATH_DRIFT';return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def failed_prefix():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 root=OLD/'state/attempts'/TASK/'compute-001';e,l,ad,c=[doc(root/n)for n in['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json']]
 assert e['native_exit']==c['native_exit']==-15 and e['reason'].startswith('OUTPUT_MEASUREMENT_ERROR NONCANONICAL_PATH ')and e['pid']==e['adapter_pid']==ad['adapter_pid']==66469 and e['supervisor_pid']==l['pid']==66467
 for k in['pid','pgid','start_identity','claim_token','argv_sha256']:assert l[k]==ad[k]==c[k]
 assert e['claim_token']==l['claim_token']and e['adapter_start_identity']==ad['adapter_start_identity']and not(OLD/'outputs/real_first/RESULT_READY.json').exists(),'REAL_FAILED_NOT_FULL_SCOPE'
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 assert process_identity(e['pid'])!=(l['pgid'],ad['adapter_start_identity'])and process_identity(l['pid'])!=(l['pgid'],l['start_identity'])and l['pgid']not in group_rss()
 return [pin(root/n)for n in['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json']]

def bound():
 p=doc(H/'PLAN.json');failed_prefix();entry=load(OLD/'entry.py','_frozen_ordinary_daily6_binding');runner,checker=entry.bind();ns=runner.request.__globals__|dict(OWN_REQUEST=H/'REQUEST.json',OWN_OUTPUT=OUT);runner.request=FunctionType(runner.request.__code__,ns)
 return runner,checker

def prefix_check():
 runner,checker=bound();p=doc(H/'PLAN.json');retained={x['native']for x in p['retained']};source=(PIPE/'other39_production/check.py').read_text();tree=ast.parse(source);fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='compare');changes=[]
 for n in list(fn.body):
  if isinstance(n,ast.Expr)and 'oracle_covers_each_definition'in ast.unparse(n):fn.body.insert(fn.body.index(n)+1,ast.parse('know={k:v for k,v in know.items()if k[1]in RETAINED_IDS}').body[0]);changes.append('gold_projection_after_original_coverage')
  if isinstance(n,ast.With)and 'owned ='in ast.unparse(n):
   # Project after original qualification axis construction, not the source/qualification policy.
   fn.body.insert(fn.body.index(n)+1,ast.parse('owned={k for k in owned if k[1]in RETAINED_IDS}').body[0]);changes.append('eligible_key_projection')
 for n in ast.walk(fn):
  if isinstance(n,ast.If)and ast.unparse(n.test)=="'PIPELINE_TASK_ID' in os.environ":n.test=ast.Constant(False);changes.append('prefix_receipt_not_scheduler_final_receipt')
  if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='prior_proof'for t in n.targets):n.value=ast.Call(func=ast.Name('VERIFY_FAILED_PREFIX',ast.Load()),args=[],keywords=[]);changes.append('actual_failed_prefix_not_fake_producer0')
  if isinstance(n,ast.keyword)and n.arg=='complete'and isinstance(n.value,ast.Constant)and n.value.value is True:n.value=ast.Constant(False);changes.append('partial_not_full')
  if isinstance(n,ast.keyword)and n.arg=='status'and isinstance(n.value,ast.Constant)and n.value.value=='passed':n.value=ast.Constant('ORIGINAL_FAILED_PREFIX_ASSERTIONS_PASSED_NOT_FULL_NATIVE0');changes.append('explicit_partial_status')
 assert len(changes)==len(set(changes))==6,changes;ast.fix_missing_locations(fn)
 parts=[];counts=Counter();digest=sha256()
 for item in p['retained']:
  ref=item['source'];rows=0
  with gzip.open(checked(ref),'rb')as f:
   for line in f:
    row=json.loads(line);digest.update(checker.wire(checker.key(row))+b'\n');counts[row['state']]+=1;rows+=1
  assert rows==item['keys'];parts.append(dict(pin=ref,native=item['native'],keys=rows))
 req=doc(OLD/'REQUEST.json');carrier=doc(req['plan']['path']);ready=dict(request=pin(OLD/'REQUEST.json'),origin=req['origin'],version=runner.VERSION,scope=carrier['scope'],effects=False,keys=20208,partitions=parts,states=dict(counts),canonical_key_sha256=digest.hexdigest(),pid=66469,status='ACTUAL_FAILED_NATIVE_PREFIX_NOT_FULL_READY')
 oldout=OLD/'outputs/real_first';virtual=dict(path=str(oldout/'RESULT_READY.json'),bytes=-1,sha256='EXPLICIT_PARTIAL_METADATA_NOT_A_REAL_FILE');oldpin=checker.pin;olddoc=checker.document;ns=vars(checker)|dict(RETAINED_IDS=retained,VERIFY_FAILED_PREFIX=failed_prefix,pin=lambda f:virtual if f==oldout/'RESULT_READY.json'else oldpin(f),document=lambda r:ready if r==virtual else olddoc(r));exec(compile(ast.Module(body=[fn],type_ignores=[]),'<original_daily6_failed_prefix_assertions_only>','exec'),ns)
 (H/'prefix_check').mkdir(exist_ok=False);receipt,report=ns['compare'](pin(OLD/'REQUEST.json'),pin(OLD/'EXPECTED_READY.json'),oldout,H/'prefix_check/receipt.json');assert report['complete']is False and report['observed']['counts']['structure']==dict(mode='full',checked=20208,expected=20208,differences=0)
 return save(H/'prefix_check/METHOD.json',dict(status='FAILED_PREFIX_STRUCTURE_AND_PROJECTED_ORIGINAL_SAMPLES_PASSED_NOT_FULL_SCOPE',receipt=receipt,changes=changes,source_count=6,retained_native_count=14,keys=20208,actual_failed_native=p['failed_exit'],producer_native0_claimed=False))

def produce():
 p=doc(H/'PLAN.json');qa=prefix_check();runner,checker=bound();ref,body,carrier=runner.request(H/'REQUEST.json',pin(H/'REQUEST.json')['sha256'],OUT);retained={x['native']:x for x in p['retained']};reused=[]
 def reuse(native,obs,out,observed,counters,pins,bytes_written):
  item=retained[native];src=checked(item['source']);destination=out/src.name;assert not destination.exists();expected=((d,native,sid,'raw')for d in obs for sid in runner.SOURCES);n=0
  os.link(src,destination)
  with gzip.open(src,'rb')as f:
   for line in f:
    row=json.loads(line);k=tuple(runner.key(row));assert k==next(expected);observed.update(runner.wire(list(k))+b'\n');counters[row['state']]+=1;n+=1
  assert next(expected,None)is None and n==item['keys']==len(obs)*6 and pin(src)==item['source']and pin(destination)['sha256']==item['source']['sha256'];assert bytes_written+item['source']['bytes']+(1<<20)<=runner.CAPS['output_bytes']and runner.peak()<=runner.CAPS['rss_bytes'];pins.append(dict(pin=pin(destination),native=native,keys=n));reused.append(native);return bytes_written+item['source']['bytes']
 tree=ast.parse((PIPE/'other39_production/run.py').read_text());fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='compute');before=ast.dump(fn);loops=[n for n in ast.walk(fn)if isinstance(n,ast.For)and ast.unparse(n.iter)=='sorted(targets.items())'];assert len(loops)==1
 injected=ast.parse('if native in RETAINED_IDS:\n bytes_written=REUSE_PARTITION(native,obs,out,observed,counters,pins,bytes_written)\n continue').body[0];loops[0].body.insert(0,injected);ret=fn.body[-1];assert isinstance(ret,ast.Return);footer=ast.parse("ready['recovery']=RECOVERY_PROVENANCE").body[0];fn.body.insert(len(fn.body)-1,footer)
 restored=copy.deepcopy(fn);l=[n for n in ast.walk(restored)if isinstance(n,ast.For)and ast.unparse(n.iter)=='sorted(targets.items())'][0];l.body.pop(0);restored.body.pop(-2);assert ast.dump(restored)==before,'ORIGINAL_MATH_BODY_REVERSE_AST';ast.fix_missing_locations(fn)
 provenance=dict(retained_native_count=14,retained_keys=20208,new_native_count=24,new_keys=36432,old_failed_exit=p['failed_exit'],old_source_release=p['old_release'],prefix_check=qa,retained_source_pins=[x['source']for x in p['retained']],private_code_release=pin(H/'CODE_RELEASE.json'),new_runtime_scope=pin(H/'REQUEST.json'),old_failed_status_unchanged=True)
 ns=vars(runner)|dict(RETAINED_IDS=set(retained),REUSE_PARTITION=reuse,RECOVERY_PROVENANCE=provenance);exec(compile(ast.Module(body=[fn],type_ignores=[]),'<original_daily6_compute_retain14_skip_before_frames_native>','exec'),ns);result,ready=ns['compute'](ref,body,carrier,OUT);assert sorted(reused)==sorted(retained)and ready['keys']==56640 and len(ready['partitions'])==38;return result
