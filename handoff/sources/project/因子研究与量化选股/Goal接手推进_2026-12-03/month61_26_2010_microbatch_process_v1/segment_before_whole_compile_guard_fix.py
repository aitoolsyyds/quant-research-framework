"""Exactly one original new microbatch per process; normal partial return, never fake year READY."""
from pathlib import Path
from types import FunctionType,CodeType
import ast,copy,json,os,hashlib
H=Path(__file__).resolve().parent

def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def parts(plan):return [(f'{label}_{n["sequence"]:02d}',n)for label,group in plan['phase_keys'].items()for n in group['microbatches']]
def existing(out,plan):
 expected=dict(parts(plan));result=[]
 for p in sorted((out/'baseline').glob('*/commit.json')):
  r=json.loads(p.read_bytes());tag=p.parent.name;assert tag in expected and r['keys']==expected[tag]['keys']and r['key_sha256']==expected[tag]['expected_canonical_key_sha256']and r['complete_wire_match']is True
  result.append(dict(part=tag,keys=r['keys'],commit=pin(p),identity=r['identity']))
 assert [x['part']for x in result]==[x[0]for x in parts(plan)][:len(result)],'ONLY_EXACT_ORIGINAL_PREFIX'
 return result

def partial(runner,out,attempt,stamp,scope,env,adoption,plan,plan_ref,prepared,chooser,note,*,before):
 after=existing(out,plan);old={x['part']:x for x in before};new=[x for x in after if x['part']not in old];assert all(x==old[x['part']]for x in after if x['part']in old),'OLD_COMMIT_PINS_UNCHANGED'
 if not new and len(after)==len(parts(plan)):
  assert note['counts'].get('new_keys',0)==0 and note['counts'].get('skipped_existing_keys',0)==plan['exact_scope']['keys'] and note['pid']==os.getpid(),'COMPLETE_SET_METADATA_ONLY_NOTE'
  return False
 assert len(new)==1,'EXACT_ONE_NEW_COMMIT'
 assert note['counts']['new_keys']==new[0]['keys']and note['counts'].get('skipped_existing_keys',0)==sum(x['keys']for x in before)and note['pid']==os.getpid()and len({x['identity']for x in after})==1 and new[0]['identity']==note['identity'],'EXACT_PARTIAL_NOTE_AND_PREFIX'
 if len(after)==len(parts(plan)):return False
 result=dict(schema='MONTH61_ORIGINAL_MICROBATCH_NATIVE_PARTIAL_V1',status='PARTIAL_COMPUTE_NOT_FULL_SCOPE_READY',scope=scope,task_identity=env['identity'],pid=os.getpid(),attempt=stamp,plan=plan_ref,adoption=adoption,prepared=prepared,expected_ready=chooser['expected_ready'],before=before,commits=after,new_commits=new,key_count=sum(x['keys']for x in after),full_key_count=plan['exact_scope']['keys'],input_io=note,new_formula=False,full_scope_complete=False,formal_credit=0)
 runner.save(attempt/'SEGMENT_READY.json',result);return True

def transform(fn,kind):
 source=Path(fn.__code__.co_filename);raw=source.read_text();original=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name==fn.__name__);expected=next(x for x in compile(ast.Module(body=[copy.deepcopy(original)],type_ignores=[]),str(source),'exec').co_consts if isinstance(x,CodeType)and x.co_name==fn.__name__);assert fn.__code__==expected,'EXACT_ORIGINAL_FUNCTION_CODE_REQUIRED';node=copy.deepcopy(original)
 if kind=='phase':
  loops=[n for n in ast.walk(node)if isinstance(n,ast.For)and ast.unparse(n.iter)=="plan['phase_keys'][label]['microbatches']"];assert len(loops)==1
  hook=ast.parse("if len(progress.get('committed',())) >= SEGMENT_MAX_NEW: break").body[0];loops[0].body.insert(0,hook);restored=copy.deepcopy(node);next(n for n in ast.walk(restored)if isinstance(n,ast.For)and ast.unparse(n.iter)=="plan['phase_keys'][label]['microbatches']").body.pop(0)
 elif kind=='produce':
  target=next(n for n in ast.walk(node)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='commits'for t in n.targets));parent=next(n for n in ast.walk(node)if isinstance(n,ast.With)and target in n.body);hook=ast.parse('if SEGMENT_PARTIAL(runner,out,attempt,stamp,scope,env,adoption,plan,plan_ref,prepared,chooser,note): return').body[0];parent.body.insert(parent.body.index(target),hook)
  restored=copy.deepcopy(node)
  for n in ast.walk(restored):
   if hasattr(n,'body')and isinstance(n.body,list):n.body=[x for x in n.body if ast.dump(x)!=ast.dump(hook)]
 else:raise ValueError('EXACT_KIND')
 assert ast.dump(restored)==ast.dump(original),'ORIGINAL_BODY_REVERSE_AST_EXACT';ast.fix_missing_locations(node);return node,dict(kind=kind,source=pin(source),function=fn.__name__,reverse_ast_exact=True,one_control_hook=True)

def install(annual,runner,out,plan):
 before=existing(out,plan);phase,proof1=transform(runner.run_phase,'phase');produce,proof2=transform(annual.produce,'produce');ns=runner.run_phase.__globals__|dict(SEGMENT_MAX_NEW=1);exec(compile(ast.Module(body=[phase],type_ignores=[]),runner.run_phase.__code__.co_filename+':one_original_part','exec'),ns);runner.run_phase=ns['run_phase']
 ns=annual.produce.__globals__|dict(SEGMENT_PARTIAL=lambda *a:partial(*a,before=before));exec(compile(ast.Module(body=[produce],type_ignores=[]),annual.produce.__code__.co_filename+':normal_partial_return','exec'),ns);annual.produce=ns['produce'];return dict(before=before,proofs=[proof1,proof2],max_new_original_parts=1,math_unchanged=True)
