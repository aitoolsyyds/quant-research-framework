"""Preserve original missing compute wait; accept only real original independent check."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,json,hashlib,sys,copy
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;TASK='fiscal162.201208.201209';REC=GOAL/'fiscal_partial_recovery'
sys.path.insert(0,str(GOAL/'fiscal_recovery_posting'));import posting as old

def pin(p):return old.pin(p)
def checked(ref):return old.checked(ref)
def verify_native(made,proof):
 native={};folder=REC/'native'/TASK;obs_path=GOAL/'fiscal_orphan_adoption_2026-12-04/ORPHAN_OBSERVATION.json';obs=json.loads(obs_path.read_bytes());launch=checked(pin(folder/'compute.launch.json'))
 assert obs['pid']==made['pid']==launch['pid']==1718 and obs['identity']==launch['identity'] and obs['native_exit'] is None and obs['reason'] is None
 assert obs['source']=='ORPHAN_DISAPPEARANCE_OBSERVED_NO_WAIT' and checked(obs['produced'])==made
 assert launch['argv']==[str(GOAL.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(REC/'recover.py'),'compute',TASK] and launch['rss_cap']==3*2**30
 native['compute']=dict(launch=pin(folder/'compute.launch.json'),observation=pin(obs_path),native_exit=None,exit_observed=False)
 l=checked(pin(folder/'check.launch.json'));e=checked(pin(folder/'check.exit.json'))
 assert l['pid']==e['pid']==proof['pid'] and l['identity']==e['identity'] and l['argv']==[str(GOAL.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(REC/'recover.py'),'check',TASK]
 assert type(e['native_exit']) is int and e['native_exit']==0 and e['reason'] is None and e['source']=='OWN_SUBPROCESS_WAIT' and l['rss_cap']==2*2**30 and e['peak_sampled_rss']<=l['rss_cap']
 native['check']=dict(launch=pin(folder/'check.launch.json'),exit=pin(folder/'check.exit.json'))
 return native

def recovery(base):
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:assert pin(Path(ref['path']))==ref,'ADOPTION_SOURCE_DRIFT'
 raw=(GOAL/'fiscal_recovery_posting/posting.py').read_bytes();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='verify_recovery'];source=ast.get_source_segment(raw.decode(),node)
 start=source.index(' native={}\n');end=source.index(" need(proof['producer_pid']",start);source=source[:start]+' native=VERIFY_NATIVE(made,proof)\n'+source[end:]
 assert source.count("{'201204','201205'}")==1;source=source.replace("{'201204','201205'}","{'201208','201209'}")
 namespace=old.__dict__|dict(HERE=HERE,TASK=TASK,VERIFY_NATIVE=verify_native);exec(compile(source,str(GOAL/'fiscal_recovery_posting/posting.py')+':explicit_orphan08_evidence','exec'),namespace)
 r=namespace['verify_recovery'](base);r['recovery']['compute_exit_observed']=False;r['recovery']['compute_native_exit']=None;r['recovery']['kind']='orphan_compute_marker_original_independent_check';return r

def collect():
 holder={}
 def load():
  context,official=old.lc.load();holder.update(context=context,official=official)
  # Exclude only08 from the ordinary pass-only collector;04 retains its existing verifier.
  filtered=context|{'base':context['base']|{'nodes':{k:v for k,v in context['base']['nodes'].items() if k!=TASK}}};view=copy.deepcopy(official);view['index']['pairs'].pop(TASK,None);return filtered,view
 proxy=SimpleNamespace(load=load,archive=old.lc.archive)
 found=FunctionType(old.collect.__code__,old.collect.__globals__|dict(lc=proxy))();found['context']=holder['context'];found['official']=holder['official'];record=recovery(holder['context']['base'])
 prior=holder['official']['index']['pairs'].get(TASK)
 assert prior is None or prior==record,'PRIOR_RECOVERY08_DRIFT'
 assert TASK not in {r['task_id'] for r in found['report']['verified']}
 found['report']['verified'].append(record);found['recovery']=record;return found

def read_ledger(ctl,base):
 state=old.read_ledger(ctl,base);entry=state['index']['pairs'].get(TASK)
 if entry:
  events=[json.loads(line) for line in state['raw'][old.L.EVENTS].splitlines()];event,=[e for e in events if e.get('event')==old.L.EVENT and e.get('task_id')==TASK]
  assert event['standalone_recovery']==entry['recovery'] and entry['recovery']['compute_native_exit'] is None and entry['recovery']['compute_exit_observed'] is False
 return state
changes_for=FunctionType(old.changes_for.__code__,old.changes_for.__globals__|dict(TASK=TASK))
export=FunctionType(old.export_for_controller.__code__,old.export_for_controller.__globals__|dict(collect=collect,read_ledger=read_ledger,changes_for=changes_for))
def plan():
 f=collect();added,after=changes_for(f['recovery'])(old.v1.evidence.CTL,copy.deepcopy(f['official']),f['report']['verified']);return dict(eligible=added,keys=f['recovery']['structure_keys'],samples=f['recovery']['prespecified_numeric_cases'],exceptions=f['report']['exceptions'],original_compute_exit=None,official_write=False)
if __name__=='__main__':
 assert sys.argv[1:]==['plan'];print(json.dumps(plan(),ensure_ascii=False))
