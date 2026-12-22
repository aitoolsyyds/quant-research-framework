"""Original V6 ns1 segment/validation/collector services with exact adopted source pointers."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';YEARS=tuple(map(str,range(2013,2024)))
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
C=load(G/'cross26_2011_segmented_controller_candidate_v1/controller.py','_original_scope_services_for11years');V=G/'cross26_block_continuation_candidate_v6';pin,checked,doc,need=C.pin,C.checked,C.doc,C.need
E=load(P/'entry.py','_original_ns1_scope_context11');ORPHAN=G/'cross26_2023_orphan_input_check_v1'
def save(p,r):return C.save(p,r)
def own(y):need(y in YEARS,'EXACT_SUPPORTED11_NS1_YEARS');return P/y/'bucket_00'
def task(y):own(y);return f'cross26.00.{y}'
def receipt(y):
 root=G/('cross26_2023_orphan_expected_execution_v2'if y=='2023'else'cross26_2013_2023_expected_composite_queue_v1');return root/'years'/y/'ACCEPTED_EXPECTED.json'
def root_ref(y):return pin(G/('cross26_2023_orphan_expected_execution_v2/ROOT_EXPECTED_ACCEPTANCE.json'if y=='2023'else'cross26_2013_2023_expected_composite_queue_v1/ROOT_EXPECTED_FIRST10_ACCEPTANCE.json'))
def verify():
 for r in doc(pin(H/'RELEASE.json'))['pins']:checked(r)

def native_pair(refs,expected_argv):
 l=doc(refs['launch']);e=doc(refs['exit']);need(l['argv']==expected_argv and l['rss_cap']==1<<30 and e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and e['peak_sampled_rss']<=1<<30,'EXACT_EXISTING_EXPECTED_NATIVE0')

def adoption(y):
 r,b=E.context(own(y));accept=doc(root_ref(y));ref=pin(receipt(y));record=doc(ref);a=record['input_mapping'];cp=doc(a['capsule']);qa=doc(a['input_qa']);gold=doc(record['gold']);candidate=doc(record['candidate']);samples=doc(pin(own(y)/'PRESPECIFIED_SAMPLES.json'))
 if y=='2023':
  need(accept['status']=='ROOT_ORPHAN2023_ORIGINAL_ORACLE_AND_PROMOTION_NATIVE0_ACCEPTED_NOT_FACTOR'and accept['receipt']==ref and accept['original_prepare_exit']is None,'EXACT2023_ORPHAN_EXPECTED_ROOT')
  m=a['mapping'];root=doc(m['root_adoption']);need(m['kind']=='ROOT_ORPHAN_INPUT_NEW_ARRAY_CHECK0_ORIGINAL_PREPARE_EXIT_UNKNOWN'and m['original_prepare_exit']is None and root['status']=='ROOT_ORPHAN2023_INPUT_ADOPTED_BY_NEW_ARRAY_CHECK0_ORIGINAL_PREPARE_EXIT_UNKNOWN'and root['original_prepare_exit']is None and root['result']['capsule']==a['capsule']and root['result']['input_qa']==a['input_qa'],'ORIGINAL_PREPARE_UNKNOWN_REMAINS_UNKNOWN')
  l=doc(m['check_launch']);e=doc(m['check_exit']);need(e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==root['result']['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(ORPHAN/'recover.py'),'check','cross26.2023.orphan.input.check'],'NEW_ARRAY_CHECK0_NOT_PREPARE0')
  provenance='ROOT_ORPHAN_ARRAY_CHECK0_PREPARE_EXIT_UNKNOWN';original_prepare_exit=None
 else:
  need(accept['status']=='ROOT2013_2022_ORIGINAL_ORACLE_INPUT_NATIVE_PROMOTION_ACCEPTED_NOT_FACTOR'and next(x for x in accept['years']if x['year']==y)['receipt']==ref,'EXACT_FIRST10_EXPECTED_ROOT')
  m=a['mapping'];provenance='ROOT_ADOPTED_ORIGINAL_NATIVE_INPUT'
  proofs=m.get('native') or m['source']['native']
  for phase in ['prepare','input_qa']:
   refs=proofs[phase];l=doc(refs['launch']);e=doc(refs['exit']);d=Path(refs['launch']['path']).parent;expected=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(d.parents[1]/'recover.py'),phase,d.name];native_pair(refs,expected)
  original_prepare_exit=proofs['prepare']['exit']
 need(cp['request']==pin(own(y)/'REQUEST.json')and cp['model']==r['input']and cp['shape']==b['shape']and cp['native_columns']==b['native_columns']and qa['capsule']==a['capsule']and len(cp['files'])==3 and b['reference_candidate_axis']==21052 and b['namespace2_required']is False,'EXACT_ORIGINAL_FULL_REFERENCE_INPUT_POINTERS')
 for f in cp['files']:
  p=Path(f['path']);need(p.parent==Path(a['capsule']['path']).parent and p.stat().st_size==f['bytes']and not p.is_symlink(),'REUSED_INPUT_BUFFER_METADATA_NO_PAYLOAD_READ')
 need(gold['request']==pin(own(y)/'REQUEST.json')and gold['scope']==r['scope']and gold['input_capsule']==a['capsule']and gold['input_qa']==a['input_qa']and gold['sample_plan']==pin(own(y)/'PRESPECIFIED_SAMPLES.json')and gold['sample_count']==len(gold['values'])==samples['sample_count']==record['sample_count']and {tuple(x['key'])for x in gold['values']}=={tuple(x['key'])for x in samples['samples']}and gold['values']==candidate['values']and gold['finite_arithmetic_cases']==0,'EXACT_ADOPTED_GOLD_FULL_SAMPLE_SET')
 d=Path(record['native']['expected']['launch']['path']).parent
 native_pair(record['native']['expected'],[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(Path(record['gold']['path']).parent/'build_expected.py')])
 for phase in ['expected','promotion']:
  refs=record['native'][phase];expected=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(Path(record['gold']['path']).parent/'build_expected.py')]if phase=='expected'else[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(receipt(y).parents[2]/'recover.py'),'promotion',y];native_pair(refs,expected)
 need(gold['independent_launch']==record['native']['expected']['launch']and gold['independent_exit']==record['native']['expected']['exit'],'GOLD_EXPECTED_NATIVE_CHAIN')
 return dict(year=y,scope=task(y),scope_source=str(own(y)),request=pin(own(y)/'REQUEST.json'),gold=record['gold'],input_qa=a['input_qa'],capsule=a['capsule'],root_expected=root_ref(y),expected_receipt=ref,input_mapping=a,input_provenance_kind=provenance,original_prepare_exit=original_prepare_exit,keys=record['planned_keys'],sample_count=record['sample_count'],source_scope_release=pin(own(y)/'SCOPE_RELEASE.json'),new_prepare_calls=0,new_oracle_calls=0,formal_credit=0)

def job(scope):
 need(scope in [task(y)for y in YEARS],'EXACT_PLANNED_YEAR_BUCKET00');y=scope.split('.')[-1];a=adoption(y);return dict(scope=scope,year=y,bucket=0,owner=str(own(y)),keys=a['keys'])

def plans(y,target):
 verify();a=adoption(y);binding=pin(H/'sources'/y/'INPUT_SOURCE_BINDING.json');need(doc(binding)==a,'EXACT_FROZEN_YEAR_ADOPTION')
 raw=Path(C.__file__).read_text();f=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='segment_plans');text=ast.get_source_segment(raw,f)
 substitutions=[("own/'GOLD_READY.json'",'GOLD'),("own/'INPUT_QA.json'",'INPUT_QA'),("own/'shared_market/INPUT_READY.json'",'CAPSULE')]
 for old,new in substitutions:need(old in text,'EXACT_PLANNER_ADDRESS_SITE');text=text.replace(old,new)
 need(text.count("pin(H/'RELEASE.json')")==1,'ONE_CODE_RELEASE_CLOSURE_SITE');text=text.replace("pin(H/'RELEASE.json')","pin(H/'CODE_RELEASE.json')")
 f=ast.parse(text).body[0];edits=[]
 class Native(ast.NodeTransformer):
  def visit_Call(self,n):
   self.generic_visit(n)
   if isinstance(n.func,ast.Name)and n.func.id=='dict'and any(k.arg=='year_input_reuse'for k in n.keywords):
    names={k.arg for k in n.keywords};n.keywords=[k for k in n.keywords if k.arg!='year_input_reuse'];n.keywords.append(ast.keyword(arg='input_source_binding',value=ast.Name(id='SOURCE_BINDING',ctx=ast.Load())));edits.append('closure'if'declared_shared_files'in names else'queue')
    if 'full_output_endpoints'in names:n.keywords.append(ast.keyword(arg='input_provenance_kind',value=ast.Name(id='PROVENANCE',ctx=ast.Load())))
   return n
 f=Native().visit(f);need(edits==['closure','queue'],'ORIGINAL_NATIVE_PROVENANCE_TWO_SITES');ast.fix_missing_locations(f)
 facade=SimpleNamespace(job=job,entry=lambda:SimpleNamespace(context=E.context));ns=vars(C)|dict(H=H,original=facade,verify_release=verify,GOLD=Path(a['gold']['path']),INPUT_QA=Path(a['input_qa']['path']),CAPSULE=Path(a['capsule']['path']),SOURCE_BINDING=binding,PROVENANCE=a['input_provenance_kind']);exec(compile(ast.Module(body=[f],type_ignores=[]),str(C.__file__)+':composite_input_gold_addresses_only','exec'),ns);return ns['segment_plans'](task(y),Path(target))

make_validation=C.make_validation;validated_job=C.validated_job;full_collect_plan=C.full_collect_plan

def runner(y):
 owner=H/'years'/y;fn=C.run_segments;run=FunctionType(fn.__code__,fn.__globals__|dict(H=owner,original=SimpleNamespace(job=job)),fn.__name__,fn.__defaults__,fn.__closure__);factory=C.supervisor_factory;sup=FunctionType(factory.__code__,factory.__globals__|dict(H=owner),factory.__name__,factory.__defaults__,factory.__closure__)(G/'fiscal_partial_recovery/supervise.py');return run,sup
