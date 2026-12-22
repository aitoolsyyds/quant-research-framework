"""No numeric engines: real supervisor fixtures and original94 wire readback."""
from pathlib import Path
from types import SimpleNamespace
import importlib.util,json,os,sys,shutil,time
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H));import bridge as B
s=importlib.util.spec_from_file_location('_controlled_v2_phase_fixture',H/'run.py');M=importlib.util.module_from_spec(s);s.loader.exec_module(M)
ROOT=H/'fixtures';ROOT.mkdir(exist_ok=False);cfg,p=B.config();assert p['days']==['2024-12-12']and p['keys']==107 and len(p['sources'])==77
assert not(Path(cfg['original_day'])/'native').exists()
proof=B.bound('partial69')[3];assert proof['compute']['numerical_sink_book_calls_exact']
# Actual original phase executes only tiny metadata workers, never original recursive run.
records=[]
for name in ['normal','failure','interrupted']:
 scope=ROOT/name;scope.mkdir();task='fixture.'+name
 (scope/'recover.py').write_text("from pathlib import Path\nimport os,json,sys,time\n"+("time.sleep(2)\n"if name=='interrupted'else"")+("raise SystemExit(7)\n"if name=='failure'else"Path(__file__).with_name('FIXTURE_RESULT.json').write_text(json.dumps(dict(pid=os.getpid(),fixture_only=True)))\n"))
 facade=SimpleNamespace(**vars(B.B));facade.total_bytes=lambda p:0;oldload=facade.load
 if name=='interrupted':
  def loader(path,module_name):
   if Path(path).name=='observe.py':
    def stop():raise KeyboardInterrupt('FIXTURE_PAUSE_BEFORE_NATIVE_EXIT_RECEIPT')
    return SimpleNamespace(current_rss=stop)
   return oldload(path,module_name)
  facade.load=loader
 allocation=lambda scope,p,kind:dict(original_block='block_236',lane='compute',original_limit_seconds=7200.0,already_used_seconds=30.0,remaining_seconds=7170.0,charged_sources=[])
 fn=M.make_phase(facade,allocation)
 try:fn(scope,dict(task=task,id='block_236'),'compute')
 except (AssertionError,KeyboardInterrupt):assert name!='normal'
 else:assert name=='normal'
 root=scope/'native'/task;charge=B.doc(root/'compute.time_charge.json');assert charge['seconds']>=0 and charge['lane']=='compute'
 if name=='interrupted':
  assert charge['native_exit']is None and charge['source']=='OBSERVED_SUPERVISOR_WALL_NATIVE_EXIT_UNKNOWN'and not(root/'compute.exit.json').exists()
  l=B.doc(root/'compute.launch.json');sys.path.insert(0,str(B.G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
  assert process_identity(l['pid'])is None,'FIXTURE_CHILD_MUST_NOT_REMAIN_ORPHAN'
 else:
  e=B.doc(B.checked(charge['native_exit']));assert e['seconds']==charge['seconds']and e['native_exit']==(0 if name=='normal'else 7)
 records.append(dict(case=name,charge=B.pin(root/'compute.time_charge.json'),source=charge['source'],charged_seconds=charge['seconds']))
# The original94 body is truly run against old accepted fixture wires, never claimed as new day partial.
i=B.doc(B.G/'technical_recursive77_recovery_queue_v3/CANONICAL_INSPECTION.json');oldplan=B.doc(B.checked(i['plan']));oldscope=Path(i['plan']['path']).parent;day=i['groups'][0]['keys'][0][0];fixture=ROOT/'old94_readonly_payload_fixture';canonical=fixture/'canonical'/day;canonical.mkdir(parents=True)
events=[json.loads(x)for x in(oldscope/'SOURCE_EVENTS.jsonl').read_text().splitlines()];stop=max(k for k,x in enumerate(events)if x['stage']=='source_released'and x['source_id']==oldplan['sources'][68]);(fixture/'SOURCE_EVENTS.jsonl').write_text(''.join(json.dumps(x)+'\n'for x in events[:stop+1]))
for group in i['groups']:shutil.copyfile(B.checked(group['ready']),canonical/Path(group['ready']['path']).name)
r=B.audit_body(fixture,day,oldplan);assert len(r['groups'])==69 and sum(g['rows']for g in r['groups'])==94 and r['scopes']=={i['candidate_scope_sha256']}
# Synthetic in-memory lineage envelope only: old fixture wires are NOT adopted as Dec12 native0.
synthetic=i|dict(status='INDEPENDENT_CONTROLLED_PARTIAL69_NATIVE0_94_NOT_FULL107',partial_native_exit=0,producer_success=False,partial_compute_exit=dict(fixture_only=True));synthetic.pop('old_compute_exit')
ns=B.R.controlled(synthetic);Fake=type('FakeSink',(),dict(__init__=lambda self,c,root,expected:(setattr(self,'root',Path(root)),setattr(self,'expected',set(expected)),setattr(self,'seen',set()),setattr(self,'entries',[]))and None))
keys={tuple(k)for g in i['groups']for k in g['keys']};sink=ns['sink_class'](Fake,synthetic)(None,Path(day),keys);assert len(sink.entries)==69 and all(x['lineage'].startswith('CONTROLLED_PARTIAL_NATIVE0')and 'original_compute_exit'not in x and x['partial_compute_exit']==dict(fixture_only=True)for x in sink.entries)
neg=0
def bad(fn):
 global neg
 try:fn()
 except (AssertionError,FileNotFoundError):neg+=1
 else:raise AssertionError('NEGATIVE_ACCEPTED')
bad(lambda:B.R.controlled(i));bad(lambda:B.remaining(H/'wrong_owner',p,'compute'));bad(lambda:B.C.add_charges(dict(original_block='block_236',lane='compute',already_used_seconds=0),[dict(original_block='block_240',lane='compute',id='wrong',seconds=1)]))
bad(lambda:M.phase('partial69')) # No ROOT_SELECTION exists: actual formula frontdoor rejects before creating attempts.
assert not(H/'attempts').exists()
out=dict(status='NO_FORMULA_SUPERVISOR_FINALLY_FAILURE_INTERRUPTION_BUDGET_AND94_READER_FIXTURES0',pid=os.getpid(),native_phase_fixtures=records,old94_fixture_only_not_new_partial=True,independent94_original_body_passed=True,controlled_lineage_no_failed_exit_claim=True,negative_cases=neg,original_day=cfg['original_day'],original_day_unchanged_no_native=True,formula_calls=0)
B.save(H/'TEST_RESULT.json',out);print(json.dumps({k:v for k,v in out.items()if k!='native_phase_fixtures'}))
