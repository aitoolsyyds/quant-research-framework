"""Exact original16-day/26-source segment; independent new native evidence, no fabricated prior success."""
from pathlib import Path
import ast,copy,json,os,sys,gc
from types import FunctionType
import integration as I
H=I.HERE;T=I.tx;OLD=I.OLD

def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return T.pin(p)
def metadata():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']+p['seed_pins']:T.checked(r)
 e=doc(p['failed_native_exit']['path']);l=doc(p['failed_native_launch']['path']);assert e['native_exit']==-15 and e['reason']=='RESOURCE_OR_TIME_LIMIT'and e['pid']==l['pid']==37708 and e['identity']==l['identity']
 sys.path.insert(0,str(I.PIPE/'scheduler_v2'));from processes import process_identity,group_rss
 assert process_identity(e['pid'])is None and e['identity'][0]not in group_rss()
 assert not(OLD/'COMPUTE_METHOD.json').exists()and not any((OLD/'production_output').glob('*.gz')),'FAILED_NO_COMMITTED_PAIRS'
 for r in p['readonly_mapping']:assert T.pin(r['original']['path'])==r['original']and T.pin(r['mirror']['path'])==r['mirror']and r['original']['sha256']==r['mirror']['sha256']
 return p

def retained_events(records,p):
 for x in p['readonly_mapping']:
  got=[r for r in records if(r['label'],r['period'])==(x['label'],x['period'])];assert len(got)==1
  r=got[0];assert r['kind']=='COLD_FULL_MISS_REPLAY'and r['readonly_seed']is True and r['cache']==x['mirror']and r['original_miss_seconds']==0,'RETAINED_NODE_WAS_RECOMPUTED'

def assemble():
 original=I.load(OLD/'recover.py','_037_original_recovery');ns=vars(original)|dict(HERE=H,T=T,integration=I,metadata=metadata)
 # Add only retained-event proof and account original partial cache bytes in the same256MiB cap.
 fn=next(x for x in ast.parse((OLD/'recover.py').read_text()).body if isinstance(x,ast.FunctionDef)and x.name=='compute');before=ast.dump(fn)
 site=next(x for x in fn.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='records'for t in x.targets));add=ast.parse('VERIFY_RETAINED_EVENTS(records,p)').body[0];fn.body.insert(fn.body.index(site)+1,add)
 total=next(x for x in fn.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='total'for t in x.targets));oldvalue=copy.deepcopy(total.value);total.value=ast.BinOp(left=total.value,op=ast.Add(),right=ast.Constant(94364793))
 restored=copy.deepcopy(fn);restored.body.pop(restored.body.index(next(x for x in restored.body if isinstance(x,ast.Expr)and isinstance(x.value,ast.Call)and isinstance(x.value.func,ast.Name)and x.value.func.id=='VERIFY_RETAINED_EVENTS')));next(x for x in restored.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='total'for t in x.targets)).value=oldvalue;assert ast.dump(restored)==before
 ns['VERIFY_RETAINED_EVENTS']=retained_events;ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(OLD/'recover.py')+':private_source_cache_recovery_only','exec'),ns)
 return ns['compute'],FunctionType(original.check.__code__,ns),dict(original_compute_reverse_ast_exact=True,compute_additions=['exact9readonly_replay_proof','count_retained7bytes_in256MiB'],original_check_code_unchanged=True)

def prepare():
 p=metadata();reference=doc(I._source.BASELINE/'baseline/RESULT.json')['contract'];proofs=[]
 for x in p['readonly_mapping']:
  d=doc(T.checked(x['mirror']));assert T.digest(d['key'])==Path(x['mirror']['path']).stem and T.semantic(d['creator_contract'])==T.semantic(reference)
  T.validate_document(d,d['key'],d['before'],reference);k=T.unpack(d['key']);assert k['period']['period_id']==x['period']and k['label']==x['label']and k['contract']==T.semantic(reference)
  proofs.append(dict(source=x['original'],mirror=x['mirror'],label=x['label'],period=x['period'],creator=d.get('creator'),legacy_creator_missing='creator'not in d));del d,k;gc.collect()
 code,extra,proof=I.compiled_segment(p);assert proof==doc(H/'AST_PROOF.json');_,_,assembly=assemble()
 return save(H/'PREPARED.json',dict(status='PREPARED_NO_FACTOR',readonly_full_contract_checks=proofs,nodes=9,partial_nodes=7,jan3_nodes=2,mathematical_contract_unchanged=True,source_pins_not_rewritten=True,runtime_adapter_bound_separately= T.pin(H/'CODE_RELEASE.json'),assembly=assembly,real_factor_calls=0))
def main():
 kind,task=sys.argv[1:];p=metadata();assert task==p['task']and kind in ['prepare','compute','check'];a,b,_=assemble();print(json.dumps(prepare()if kind=='prepare'else a()if kind=='compute'else b(),ensure_ascii=False))
if __name__=='__main__':main()
