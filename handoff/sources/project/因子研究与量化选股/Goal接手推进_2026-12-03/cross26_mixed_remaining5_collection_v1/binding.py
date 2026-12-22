"""Five exact metadata bindings of frozen2012 mixed collector; retain NS2 private contexts/receipts."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G/'cross26_2012_mixed_full_collection_v1'
def load(path,name):
 if name in sys.modules:assert Path(sys.modules[name].__file__)==Path(path);return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def clone_namespace(module,extra):
 ns=dict(vars(module),**extra)
 for name,value in vars(module).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(module):
   fn=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);fn.__kwdefaults__=value.__kwdefaults__;ns[name]=fn
 return ns

def change(ns,module,names,replacements):
 source=Path(module.__file__).read_text();tree=ast.parse(source);proof={}
 for name in names:
  node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);original=ast.get_source_segment(source,node);text=original;edits=[]
  for old,new,required in replacements:
   count=text.count(old)
   if required is not None:assert count==required,(name,old,count)
   if count:text=text.replace(old,new);edits.append((old,new,count))
  inverse=text
  for old,new,count in reversed(edits):assert inverse.count(new)==count;inverse=inverse.replace(new,old)
  assert ast.dump(ast.parse(inverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
  exec(compile(text,str(module.__file__)+':scope_metadata_parameters_only','exec'),ns);proof[name]=dict(reverse_AST_exact=True,sites=sum(n for _,_,n in edits))
 return proof

def bind(scope):
 scope=Path(scope);cfg=json.loads((scope/'BINDING.json').read_text());base=load(SOURCE/'api.py','_remaining5_original2012_api');V=base.V
 def services():
  expected={name:V/(name+'.py')for name in ['adapter','pair_validation','receipts','runtime_binding','execution']};expected|={'check':base.PIPE/'other39_cross26/check.py','common':base.PIPE/'other39_cross26/common.py','check_entry':G/'cross26_check_stream_v3/check_entry.py','stream_trace':G/'cross26_check_stream_v3/stream_trace.py'}
  for name,path in expected.items():
   if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==path,'ORIGINAL_IMPORT_POLLUTION:'+name
  A=load(Path(cfg['continuation'])/'run.py','_remaining5_exact_artifact_'+cfg['key']);B=A.B
  if cfg['ns2']:
   assert B.H==Path(cfg['original_owner'])and B.collect.__globals__['context']is B.context and B.collect.__globals__['collect_receipt']is B.R.collect_receipt,'PRESERVE_NS2_PRIVATE_CONTEXT_AND_RECEIPTS'
   E=SimpleNamespace(**(B.collect.__globals__|dict(collect=B.collect)))
   assert B.segment.__globals__['module']is B.source_module,'PRESERVE_NS2_ADOPTED_PRODUCTION_LOADER'
  else:E=load(V/'execution.py','_remaining5_original_full_execution')
  return B,A,E
 extra=dict(H=scope,G=G,CONT=Path(cfg['continuation']),SID=cfg['orphan_job'],TASK=cfg['task'],NATIVE_TASK=cfg['task']+'.mixed_full_collection_v1',EXPECTED_KEYS=cfg['keys'],FULL_ENDPOINTS=cfg['full_endpoints'],QUEUE_PIN=cfg['queue'],services=services)
 api=clone_namespace(base,extra);api['services']=services
 proof=change(api,base,['preflight','admit','verify_union'],[("G/'cross26_2012_bucket00_segments_v2/QUEUE.json'","Path(QUEUE_PIN['path'])",None),('279162','EXPECTED_KEYS',None),('250','FULL_ENDPOINTS',None)])
 # PLAN queue is already pinned, so even original doc(pin(path)) retains its full checks.
 obj=SimpleNamespace(**api)
 runmod=load(SOURCE/'run.py','_remaining5_original2012_run');run=clone_namespace(runmod,dict(H=scope,a=obj));proof['run']=change(run,runmod,['main'],[('ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK',1)])
 formalmod=load(SOURCE/'formal.py','_remaining5_original2012_formal');formal=clone_namespace(formalmod,dict(H=scope,a=obj,EXPECTED_KEYS=cfg['keys'],ROOT_SCOPE=dict(bucket=cfg['bucket'],year=cfg['year']),CANDIDATE_RELEASE=H/'RELEASE.json'))
 proof['formal']=change(formal,formalmod,['base','collect','plan'],[("H.parent/'cross26_composite_adoption_candidate_v1/formal.py'","a.G/'cross26_composite_adoption_candidate_v1/formal.py'",None),("dict(bucket=0,year='2012')","(ROOT_SCOPE)",None),('279162','EXPECTED_KEYS',None),('READ_ONLY_MIXED_CROSS2012_ORIGINAL_TRANSACTION_PLAN','READ_ONLY_MIXED_CROSS_SCOPE_ORIGINAL_TRANSACTION_PLAN',None),("a.pin(H/'RELEASE.json')","a.pin(CANDIDATE_RELEASE)",None)])
 source=(SOURCE/'recover.py').read_text();tree=ast.parse(source);main=next(n for n in tree.body if isinstance(n,ast.If)and ast.unparse(n.test)=="__name__ == '__main__'");text=ast.get_source_segment(source,main)
 changed=text.replace('ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK').replace('279162','EXPECTED_KEYS');assert ast.dump(ast.parse(changed.replace('ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK').replace('EXPECTED_KEYS','279162')),include_attributes=False)==ast.dump(ast.parse(text),include_attributes=False)
 def recover_main():
  assert sys.argv[1:]==['check',obj.NATIVE_TASK],'PRODUCTION_CHECK_ONLY_NO_2012_FIXTURE_ROUTE';ns=dict(__name__='__main__',H=scope,a=obj,sys=sys,EXPECTED_KEYS=cfg['keys']);exec(compile(changed,str(SOURCE/'recover.py')+':scope_arguments_only','exec'),ns)
 return dict(api=obj,run=run,formal=formal,recover_main=recover_main,proof=proof,cfg=cfg)
