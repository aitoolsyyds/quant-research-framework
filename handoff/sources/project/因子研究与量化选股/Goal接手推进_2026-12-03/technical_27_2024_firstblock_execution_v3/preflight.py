"""Metadata generation and compile-only real builder closure; no compute or publication."""
from pathlib import Path
from types import SimpleNamespace
import ast,json,hashlib,sys,subprocess,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03';PYTHON='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(Path(p).resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,indent=2);f.write('\n')
 return pin(p)
if __name__=='__main__':
 old=G/'technical_27_2024_firstblock_execution_v2';plan=json.loads((old/'PLAN.json').read_text());plan['status']='PREPARE_GATE_ONLY_COMPUTE_REQUIRES_ROOT_ACTUAL_PUBLICATION_FIXTURE_ADOPTION';plan['prepare_command']=[PYTHON,'-B','-u',str(H/'run.py'),'prepare'];plan['factor_command_not_yet_authorized_to_start_here']=[PYTHON,'-B','-u',str(H/'run.py'),'run'];plan['stream_encode_applied']=True;plan['tail_delete_fix_applied']=True;plan['publisher_applied']=False;plan['actual_publication_fixture_status']='WAIT_ROOT_REVIEW_NOT_ADOPTED_HERE'
 additions=[G/'ROOT_STREAM_V2_STORAGE_ACCEPTANCE_V1.json',G/'ROOT_DAILY_TAIL_DELETE_PATCH_SOURCE_REVIEW_V1.json']
 for sub,names in [('technical_stream_encode_candidate_v2',['stream_encode.py','FINAL_RELEASE.json']),('technical_daily_tail_delete_fix_v1',['patch.py','RELEASE.json']),('technical_27_2024_firstblock_execution_v2',['run.py','recover.py','PLAN.json','native/'+plan['task']+'/compute.launch.json','native/'+plan['task']+'/compute.exit.json'])]:
  additions += [G/sub/name for name in names]
 merged={r['path']:r for r in plan['source_pins']}
 for path in additions:merged[str(path.resolve())]=pin(path)
 plan['source_pins']=list(merged.values());save(H/'PLAN.json',plan)
 probe=subprocess.run([PYTHON,'-B','-u',str(H/'probe.py')],capture_output=True,text=True,check=True);probeobj=json.loads(probe.stdout);probeobj.update(launch_python=PYTHON,runtime_python=probeobj['orig_argv'][0],probe_launch_argv=[PYTHON,'-B','-u',str(H/'probe.py')]);save(H/'INTERPRETER_PROBE.json',probeobj)
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'))
 from private_binding import binding,load
 frozen=load(G/'technical_daily_compact_assembly_candidate_v4/firstblock_binding.py','_v3_metadata_frozen_firstblock');annual=PIPE/'technical_adapter/price265_full_native_adapter_v1/annual.py';node=next(n for n in ast.parse(annual.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');namespace=dict(PRODUCER=SimpleNamespace(frozen_base=lambda:None),MATCH=SimpleNamespace(candidate=SimpleNamespace(using_reuse=lambda *a:None)))
 exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual),'exec'),namespace)
 class Monitor:
  def event(self,*args,**kwargs):raise AssertionError('NO_RUNTIME_EVENTS_IN_PREFLIGHT')
 monitor=Monitor();first,readers=binding(frozen,monitor);generated=first._private_bind_with_monitor(namespace['run'],monitor)
 assert generated._tail_delete_fix_proof['reverse_ast_exact']and len(readers)==1 and generated.__globals__['read_committed']is readers[0]
 assert first._stream_class.__mro__[1].add.__code__.co_filename==str(G/'technical_stream_encode_candidate_v2/stream_encode.py')
 assert not(H/'ROOT_COMPUTE_ADOPTION.json').exists()and not(H/'FIRSTBLOCK_RESULT.json').exists()
 result=dict(status='V3_REAL_FROZEN_DAILY_TAIL_AND_STREAM_PRIVATE_GLUE_COMPILE_CLOSURE_PASS_NO_FACTOR',tail_proof=generated._tail_delete_fix_proof,readers=len(readers),stream_add_code_source=pin(G/'technical_stream_encode_candidate_v2/stream_encode.py'),original_annual_calls=0,factor_calls=0,actual_publication_fixture_pass_not_claimed=True)
 save(H/'METADATA_PREFLIGHT.json',result)
 save(H/'CODE_RELEASE.json',dict(status='FROZEN_PREPARE_GATE_AND_ROOT_ONLY_FUTURE_COMPUTE_CODE',pins=[pin(p)for p in sorted(H.glob('*.py'))]))
 print(json.dumps(dict(status=result['status'],pins=len(plan['source_pins']),factor_calls=0)))
