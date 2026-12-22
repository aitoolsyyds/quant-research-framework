"""One adopted pair only; reverify prior official immutable sources, preserve unrelated unaccepted diagnostics."""
from pathlib import Path
from types import FunctionType
from copy import deepcopy
from hashlib import sha256
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent;TASK='fiscal162.201606.201607';ORPHAN=G/'fiscal201606_201607_orphan_readback_v1'
def load(p,name):
 if name in sys.modules:assert Path(sys.modules[name].__file__)==p,'MODULE_COLLISION';return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
P=load(ORPHAN/'posting.py','_fiscal_target_original_orphan_post');N=P.namespace();lc=N['lc'];v1=N['v1'];L=N['L'];pin=N['pin']
def doc(p):return json.loads(Path(p).read_bytes())
def closure(value,stats):
 if isinstance(value,list):
  for x in value:closure(x,stats)
 elif isinstance(value,dict):
  if isinstance(value.get('path'),str)and isinstance(value.get('sha256'),str)and len(value['sha256'])==64:
   p=Path(value['path']);assert p.resolve()==p and not any('dependency_windows'in part for part in p.parts),'CANONICAL_ALLOWED_SOURCE_ONLY';before=p.stat();digest=sha256()
   with p.open('rb')as f:
    while chunk:=f.read(1<<20):digest.update(chunk)
    assert v1.evidence.file_id(os.fstat(f.fileno()))==v1.evidence.file_id(before)
   assert digest.hexdigest()==value['sha256']and('bytes'not in value or before.st_size==value['bytes']);assert v1.evidence.file_id(p.stat())==v1.evidence.file_id(before);stats[p]=v1.evidence.file_id(before)
  for x in value.values():closure(x,stats)
def recheck(stats):
 for p,expected in stats.items():assert v1.evidence.file_id(p.stat())==expected,'IMMUTABLE_SOURCE_DRIFT_BEFORE_REPLACE:'+str(p)
def same_record(expected,fresh):assert expected==fresh,'PRIOR_OFFICIAL_RECORD_OR_SOURCE_DRIFT'
def helpers():
 expected={'prepare':G/'fiscal_recovery_posting/prepare.py','posting':G/'fiscal_recovery_posting/posting.py','posting08':G/'fiscal_recovery08_posting/posting08.py'}
 for name,path in expected.items():
  if name in sys.modules:assert Path(sys.modules[name].__file__)==path,'PRIOR_IMPORT_POLLUTION'
 sys.path.insert(0,str(G/'fiscal_recovery08_posting'));sys.path.insert(0,str(G/'fiscal_recovery_posting'))
 old08=load(expected['posting08'],'posting08');old06=load(G/'fiscal0607_native_recheck_v1/verify.py','_target_prior06_verify')
 return old08.old.verify_recovery,old08.recovery,old06.verify

def verify_prior(context,official,target):
 base=context['base'];rows,_=v1.previous.snapshot(base);records=official['index']['pairs'];prior={};stats={};routes={};f04,f08,f06=helpers();special={'fiscal162.201204.201205':f04,'fiscal162.201208.201209':f08,'fiscal162.201206.201207':f06}
 for key,record in records.items():
  if key==TASK:fresh=target;route='SAME_ADOPTED_TARGET_REPLAY'
  elif record.get('result_origin')=='ARCHIVE_RECOVERY':fresh,archive_stats=v1.verify_archive(context,v1.snapshot(context['state']),verify_body=v1.verify_payloads);stats.update(archive_stats);route='ORIGINAL_ARCHIVE_VERIFIER'
  elif key in special:fresh=special[key](base);route='ORIGINAL_INDEPENDENT_RECOVERY_VERIFIER'
  else:fresh=N['evidence_v2'].verify(base,base['nodes'][key],rows[key]);route='ORIGINAL_VERSIONED_ORDINARY_VERIFIER'
  same_record(record,fresh);closure(fresh,stats);prior[key]=fresh;routes[key]=route
  if route=='ORIGINAL_VERSIONED_ORDINARY_VERIFIER':
   node=base['nodes'][key];_,fingerprint=N['evidence_v2'].old.payload_inventory(Path(node['task']['outputs'][0]),node['work_resource']['output_bytes'],{},base['core'].encoded,metadata_only=True);assert fingerprint==fresh['output_stat_fingerprint']
 return prior,stats,routes

def project_issues(issues,prior,rows):
 kept=[]
 for issue in issues:
  key=issue['task_id'];assert key!=TASK and issue['code']=='TASK_NOT_ACCEPTED','UNEXPECTED_OR_TARGET_DIAGNOSTIC_REJECTS_PROJECTION'
  if key in prior:category='PRIOR_OFFICIAL_REVERIFIED_WITH_ITS_ORIGINAL_SOURCE_CONTRACT'
  else:assert key in rows;category='HISTORICAL_UNACCEPTED_DIAGNOSTIC_PRESERVED_FRESH_STATE_NOT_PROJECTED'
  kept.append(dict(original_issue=issue,classification=category,current_state=rows[key]['state'],formal_keys_added=0,issue_closed=False))
 return kept

def prior_fingerprints(f):
 base=f['context']['base']
 for key,route in f['routes'].items():
  if route=='ORIGINAL_VERSIONED_ORDINARY_VERIFIER':
   node=base['nodes'][key];_,fingerprint=N['evidence_v2'].old.payload_inventory(Path(node['task']['outputs'][0]),node['work_resource']['output_bytes'],{},base['core'].encoded,metadata_only=True);assert fingerprint==f['prior'][key]['output_stat_fingerprint'],'PRIOR_PAYLOAD_METADATA_DRIFT'

def projected_changes(approved):
 original=N['changes_for'](approved)
 def changes(ctl,state,records):
  assert len(records)<=1 and all(r['task_id']==TASK and r==approved for r in records),'ONLY_EXACT_ADOPTED_TARGET_PAIR'
  return original(ctl,state,records)
 return changes

def difference(before,after,added,record):
 if not added:assert after=={};return dict(new_pairs=0,new_keys=0)
 assert added==[TASK]and set(after)==set(L.NAMES)
 index=doc_bytes(after[L.INDEX]);old=before['index'];assert index['pairs']==old['pairs']|{TASK:record}
 for k in old:
  if k not in ['pairs','updated_at']:assert index[k]==old[k]
 assert after[L.EVENTS].startswith(before['raw'][L.EVENTS]);suffix=after[L.EVENTS][len(before['raw'][L.EVENTS]):];events=[json.loads(x)for x in suffix.splitlines()];assert len(events)==1 and events[0]['task_id']==TASK and events[0]['standalone_recovery']==record['recovery']
 progress=doc_bytes(after[L.PROGRESS]);oldp=before['progress'];assert{ k:v for k,v in progress.items()if k not in [L.AXIS,'at']}=={k:v for k,v in oldp.items()if k not in [L.AXIS,'at']}
 axis=progress[L.AXIS];previous=oldp[L.AXIS];assert axis['accepted_keys']==previous['accepted_keys']+765450 and axis['accepted_periods']==previous['accepted_periods']+['201606','201607']
 for k in previous:
  if k not in ['accepted_keys','accepted_periods','percent','scope','latest_receipt']:assert axis[k]==previous[k]
 return dict(new_pairs=1,new_keys=765450,new_periods=['201606','201607'],prior_pairs_unchanged=len(old['pairs']),unrelated_progress_axes_unchanged=True)
def doc_bytes(b):return json.loads(b)

def collect_target():
 for r in doc(H/'CODE_RELEASE.json')['pins']:assert pin(Path(r['path']))==r
 context,official=lc.load();record=N['verify_recovery'](context['base']);assert record['task_id']==TASK and record['structure_keys']==765450 and record['prespecified_numeric_cases']==5832 and record['recovery']['compute_native_exit']is None
 prior,stats,routes=verify_prior(context,official,record);closure(record,stats);rows,_=v1.previous.snapshot(context['base']);issues=project_issues(doc(ORPHAN/'ROOT_POST_PLAN.json')['exceptions'],prior,rows)
 latest=N['read_ledger'](v1.evidence.CTL,context['base']);assert latest['raw']==official['raw'],'LEDGER_MOVED_DURING_READONLY_COLLECTION';recheck(stats)
 return dict(context=context,official=latest,target=record,prior=prior,stats=stats,routes=routes,unrelated_issues=issues)

def plan():
 f=collect_target();changes=projected_changes(f['target']);added,after=changes(v1.evidence.CTL,deepcopy(f['official']),[f['target']]);delta=difference(f['official'],after,added,f['target'])
 if added:
  replay=deepcopy(f['official']);replay['raw']=after;replay['index']=doc_bytes(after[L.INDEX]);replay['progress']=doc_bytes(after[L.PROGRESS]);replay['official']|={p:r['keys']for p,r in f['target']['months'].items()};assert changes(v1.evidence.CTL,replay,[f['target']])==([],{})
 return dict(status='EXACT_TARGET_PAIR_TRANSACTION_PLAN_PRIOR_SOURCES_REVERIFIED',eligible=added,delta=delta,prior_verifiers=f['routes'],unrelated_issues=f['unrelated_issues'],current_periods=len(f['official']['official']),after_periods=len(f['official']['official'])+(2 if added else 0),target_compute_exit=None,target_check_native0=True,official_write=False)

def export_for_controller():
 work=v1.previous.WORK;ctl=v1.evidence.CTL
 with L.writer(work):
  replay=L.recover(ctl,work);f=collect_target();changes=projected_changes(f['target']);before=f['official'];added0,after0=changes(ctl,deepcopy(before),[f['target']]);difference(before,after0,added0,f['target'])
  def before_replace(name):recheck(f['stats']);prior_fingerprints(f)
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|dict(changes=changes));added=tx(ctl,work,before,[f['target']],before_replace=before_replace);final=N['read_ledger'](ctl,f['context']['base']);assert final['index']['pairs']==f['prior']|{TASK:f['target']}and changes(ctl,deepcopy(final),[f['target']])==([],{})
  return dict(status='EXACT_TARGET_PAIR_ORIGINAL_TRANSACTION_RETURNED',added=added,replayed=replay or [],accepted_periods=len(final['official']),accepted_keys=sum(final['official'].values()),unrelated_issues=f['unrelated_issues'],original_failed_preserved=True,compute_native_exit=None)
if __name__=='__main__':
 assert sys.argv[1:]==['plan'];result=plan();(H/'PLAN_RESULT.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(dict(status=result['status'],eligible=result['eligible'],delta=result['delta'],prior_count=len(result['prior_verifiers']),issues_preserved=len(result['unrelated_issues']),official_write=False)))
