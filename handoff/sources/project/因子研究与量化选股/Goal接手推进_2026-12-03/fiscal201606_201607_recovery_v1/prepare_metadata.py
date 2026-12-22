"""Bind existing17 commit hashes/axes and exact56 historical path rows; no production or expected-body reads."""
from pathlib import Path
from hashlib import sha256
import json,sys,sqlite3,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;PIPE=H.parents[1]/'本地自动流水线_2026-12-03';TASK='fiscal162.201606.201607';REC=G/'fiscal_partial_recovery'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
b.guard_original_imports()
sys.path.insert(0,str(PIPE/'adapters'));import entry
sys.path.insert(0,str(PIPE/'adapters/author_rule_v2'));import versioned
sys.path.insert(0,str(PIPE/'scheduler_v2'));from contracts import load_plan

def pin(p):
 p=Path(p);b=p.read_bytes();assert p.resolve()==p;return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def save(p,j):
 with p.open('x')as f:json.dump(j,f,indent=2);f.write('\n')
if __name__=='__main__':
 source=PIPE/'adapters/runs'/TASK;policy_path=PIPE/'adapters/author_rule_v2/queue_adoption.json';policy_ref=pin(policy_path);policy=json.loads(policy_path.read_text());attempt=json.loads((source/'attempt.json').read_text());assert attempt['plan']==attempt['release']==policy_ref and attempt['origin']=='REAL'
 batch,old,rt,plans,inputs,frozen=entry.fiscal_context(policy,['201606','201607']);mapped=versioned.replace_ready(entry.read_ref(policy['adapter_controls']['author_rule_v2_expectations']),['201606','201607'],frozen,entry.read_ref)
 refs={};missing={};report={};payloads=[]
 for month in ['201606','201607']:
  rt.samples=rt.sample_by_month[month];layout=rt.provider.bucket.layout(plans[month]);refs[month]={};keys=0
  for cp in sorted(source.glob('period='+month+'/bucket=*/commit.json')):
   ref=pin(cp);c=batch.verified_commit(old,rt,ref,plans[month],'REAL',False,expected_dir=source/('period='+month));assert str(c['bucket'])not in refs[month];refs[month][str(c['bucket'])]=ref;keys+=c['keys']
   for payload in c['files'].values():assert pin(payload['path'])==payload;payloads.append(payload)
  missing[month]=sorted(set(layout)-set(map(int,refs[month])));report[month]=dict(retained_buckets=len(refs[month]),retained_keys=keys,missing=missing[month],missing_keys=sum(len(rt.provider.bucket.keys_for(plans[month],layout[b]))for b in missing[month]),expected_keys=plans[month]['expected_keys'])
 assert list(map(int,refs['201606']))==list(range(17))and not refs['201607']and sum(r['missing_keys']for r in report.values())==663876
 inv=H/'INVENTORY.json';save(inv,dict(status='METADATA_KEY_AXIS_AND_ALL_PAYLOAD_SHA_VERIFIED_NOT_NEW_NUMERIC_ACCEPTANCE',tasks={TASK:report},payloads=payloads,formula_calls=0))
 config=G/'fiscal_queue_v2/config.json';registry=G/'fiscal_queue_v2/registry.json';state_root,limits,nodes,versions=load_plan(config,registry,verify_inputs=False)
 with sqlite3.connect((state_root/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:
  db.row_factory=sqlite3.Row;rows=[dict(r)for r in db.execute('SELECT * FROM tasks')]
 original=next(r for r in rows if r['id']==TASK);assert original['state']=='failed'and original['identity']==nodes[TASK]['identity']
 selected=[r for r in rows if r['state']=='blocked'and r['reason'].startswith('NONCANONICAL_PATH ')]
 assert len(selected)==56
 for r in selected:
  assert r['identity']==nodes[r['id']]['identity']and r['phase']=='compute'and r['compute_attempts']==0 and r['pid']is r['pgid']is r['start_identity']is None
  for path in json.loads(r['outputs']):assert Path(path).resolve()==Path(path)and not Path(path).exists()
 stateplan=dict(status='EXACT56_PATH_ROWS_DRY_RUN_CANDIDATES_RECOVERY_FIRST',root=str(state_root),config=pin(config),registry=pin(registry),versions=versions,candidates=selected,protected_rows=[r for r in rows if r not in selected],release_dependency='RECOVERY_COMPUTE_CHECK_NATIVE0_AND_ROOT_ADOPTION_REQUIRED',apply_started=False)
 save(H/'STATE_RESTORE_PLAN.json',stateplan)
 record=dict(periods=['201606','201607'],source_attempt=pin(source/'attempt.json'),source_policy=policy_ref,calculation_plan=mapped['calculation_plan'],versioned_expectations=mapped['independent_ready'],retained=refs,missing=missing,new_output=str(H/'runs'/('recovery.'+TASK)),source_native_exit=pin(PIPE/'runtime/state/attempts'/TASK/'compute-001/exit.json'))
 paths=[REC/'recover.py',REC/'mixed_compare.py',REC/'supervise.py',REC/'CODE_PINS.json',PIPE/'adapters/entry.py',PIPE/'adapters/check_fiscal.py',PIPE/'adapters/inventory.py',PIPE/'adapters/author_rule_v2/versioned.py',policy_path,Path(policy['adapter_controls']['author_rule_v2_expectations']['path']),source/'attempt.json',Path(record['source_native_exit']['path']),config,registry,H/'STATE_RESTORE_PLAN.json']
 paths += [G/'fiscal_recovery_posting/posting.py',G/'fiscal_recovery_posting/prepare.py']
 paths += [Path(r['path'])for r in policy['adapter_controls'].values()]+[Path(r['path'])for r in mapped['independent_ready'].values()]
 source_pins={str(p):pin(p)for p in paths};oldcodes=json.loads((REC/'CODE_PINS.json').read_text())
 for name,digest in oldcodes.items():p=Path(name);r=pin(p);assert r['sha256']==digest;source_pins[str(p)]=r
 save(H/'RECOVERY_PLAN.json',dict(status='METADATA_BOUND_17_RETAIN_111_MISSING_NOT_COMPUTED',policy=policy_ref,inventory=pin(inv),tasks={TASK:record},source_pins=list(source_pins.values()),failed_exit=record['source_native_exit'],original_task_identity=original['identity'],compute_before_future56=True,effects=False))
 print(json.dumps(dict(status='METADATA_BOUND_NOT_EXECUTED',retained=17,retained_keys=101574,missing=111,new_keys=663876,total_keys=765450,state_dryrun_candidates=56,factor_calls=0)))
