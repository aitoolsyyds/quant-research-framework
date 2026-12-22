"""New-owner ordinary pair selection; original prior verifiers and shared atomic transaction."""
from pathlib import Path
from types import FunctionType
from copy import deepcopy
import importlib.util,json,sys,sqlite3,os,subprocess
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'fiscal_queue_v2';OLD=G/'fiscal201606_201607_target_post_v1'
s=importlib.util.spec_from_file_location('_future56_original_target',OLD/'target.py');T=importlib.util.module_from_spec(s);sys.modules[s.name]=T;s.loader.exec_module(T);N=T.N;L=T.L
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
import fiscal_recovery_201706 as mixed
pin,doc=T.pin,T.doc

def binding():
 b=doc(H/'OWNER_BINDING.json')
 for ref in b['pins']+[b['historical_issues_source']]:assert pin(Path(ref['path']))==ref,'OWNER_CONFIG_OR_RELEASE_DRIFT'
 return b

def small_state(b):
 with sqlite3.connect(Path(b['database']).as_uri()+'?mode=ro',uri=True)as db:
  db.row_factory=sqlite3.Row;rows={r['id']:dict(r)for r in db.execute('select * from tasks')}
 for k,identity in b['selected56'].items():assert rows[k]['identity']==identity,'FROZEN56_IDENTITY_DRIFT'
 owner=process_identity(b['pid']);assert owner is None or owner==tuple(b['identity']),'SCHEDULER_PID_REUSED'
 return rows,owner

def eligible(b,rows,official):
 return sorted(k for k in b['selected56']if rows[k]['state']=='passed'and k not in official)

def verify_prior(context, official, orphan):
 return mixed.verify_prior(T, context, official, orphan)

def read_ledger(base):
 return mixed.read_ledger(T, T.v1.evidence.CTL, base)

def collect(selected):
 b=binding();rows,owner=small_state(b);context,official=T.lc.load();base=context['base'];want=eligible(b,rows,official['index']['pairs']);assert selected==sorted(set(selected)) and selected and set(selected)<=set(want),'ONLY_ACTUAL_NEW_PASSED_ORDINARY_PAIRS'
 # All prior official pairs retain their own source contract, including archive and orphan.
 orphan=N['verify_recovery'](base);prior,stats,routes=verify_prior(context,official,orphan);new=[]
 for key in selected:
  assert key!=T.TASK and key in base['nodes'];node=base['nodes'][key];base['core'].recheck_inputs(node,'compute');base['core'].recheck_inputs(node,'check')
  record=N['evidence_v2'].verify(base,node,rows[key]);assert record['task_id']==key and record['prespecified_numeric_cases']==5832 and record['all_keys_independent_arithmetic']is False
  T.closure(record,stats);T.closure(node['task']['inputs'],stats);T.closure(doc(rows[key]['receipt'])['observed']['pins'],stats);new.append(record)
 latest,_=small_state(b);assert all(latest[k]==rows[k]for k in selected),'NEW_PASSED_ROW_CHANGED_DURING_VERIFY'
 current=read_ledger(base);assert current['raw']==official['raw'],'LEDGER_MOVED_DURING_READONLY_COLLECTION';T.recheck(stats)
 historical=doc(G/'fiscal201606_201607_orphan_readback_v1/ROOT_POST_PLAN.json')['exceptions']
 # Retain source diagnostics verbatim. Never clear or project a failed prior source as valid.
 return dict(context=context,official=current,prior=prior,stats=stats,routes=routes,new=new,orphan=orphan,rows=rows,historical_issues=historical,owner=owner,binding=b)

def compare(before,after,added,records):
 if not added:assert not after;return
 by={r['task_id']:r for r in records};assert set(added)==set(by)and set(after)==set(L.NAMES)
 index=json.loads(after[L.INDEX]);assert index['pairs']==before['index']['pairs']|by
 for k in before['index']:
  if k not in ['pairs','updated_at']:assert index[k]==before['index'][k]
 assert after[L.EVENTS].startswith(before['raw'][L.EVENTS]);events=[json.loads(x)for x in after[L.EVENTS][len(before['raw'][L.EVENTS]):].splitlines()];assert len(events)==len(added)and {e['task_id']for e in events}==set(added)
 for event in events:assert event['added_keys']==by[event['task_id']]['structure_keys']and event['prespecified_numeric_cases']==5832
 progress=json.loads(after[L.PROGRESS]);old=before['progress'];assert {k:v for k,v in progress.items()if k not in[L.AXIS,'at']}=={k:v for k,v in old.items()if k not in[L.AXIS,'at']}
 axis=progress[L.AXIS];previous=old[L.AXIS];assert axis['accepted_keys']==previous['accepted_keys']+sum(by[k]['structure_keys']for k in added)and axis['planned_keys']==79327674 and axis['planned_periods']==192
 assert axis['accepted_periods']==previous['accepted_periods']+[p for k in added for p in by[k]['months']]
 for k in previous:
  if k not in ['accepted_keys','accepted_periods','percent','scope','latest_receipt']:assert axis[k]==previous[k]

def plan(selected):
 f=collect(selected);changes=N['changes_for'](f['orphan']);added,after=changes(T.v1.evidence.CTL,deepcopy(f['official']),f['new']);compare(f['official'],after,added,f['new'])
 return dict(status='READONLY_NEW_ORDINARY_PAIR_PLAN_PRIOR_SOURCE_CONTRACTS_REVERIFIED',eligible=added,keys=sum(r['structure_keys']for r in f['new']),prior_routes=f['routes'],historical_issues=f['historical_issues'],official_write=False)

def source_recheck(f):
 T.recheck(f['stats']);T.prior_fingerprints(f);rows,_=small_state(f['binding'])
 for record in f['new']:
  k=record['task_id'];assert rows[k]==f['rows'][k];node=f['context']['base']['nodes'][k]
  for phase in ['compute','check']:f['context']['base']['core'].recheck_inputs(node,phase)
  _,fingerprint=N['evidence_v2'].old.payload_inventory(Path(node['task']['outputs'][0]),node['work_resource']['output_bytes'],{},f['context']['base']['core'].encoded,metadata_only=True);assert fingerprint==record['output_stat_fingerprint'],'NEW_PAYLOAD_DRIFT_BEFORE_REPLACE'

def export_for_controller(selected):
 authority=doc(H/'ROOT_EXECUTION_RELEASE.json');assert authority['status']=='ROOT_REVIEWED_NEW_OWNER56_ORDINARY_EXPORT_RELEASE'and authority['release']==pin(H/'RELEASE.json')and authority['owner_binding']==pin(H/'OWNER_BINDING.json'),'EXACT_ROOT_CODE_EXECUTION_RELEASE'
 work=T.v1.previous.WORK;ctl=T.v1.evidence.CTL
 with L.writer(work):
  replay=L.recover(ctl,work);f=collect(selected);changes=N['changes_for'](f['orphan']);added0,after0=changes(ctl,deepcopy(f['official']),f['new']);compare(f['official'],after0,added0,f['new'])
  tx=FunctionType(L.commit.__code__,L.commit.__globals__|dict(changes=changes));added=tx(ctl,work,f['official'],f['new'],before_replace=lambda name:source_recheck(f));final=read_ledger(f['context']['base']);assert final['index']['pairs']==f['prior']|{r['task_id']:r for r in f['new']}
  assert changes(ctl,deepcopy(final),f['new'])==([],{}),'REPLAY_MUST_BE_IDEMPOTENT'
  return dict(status='NEW_ORDINARY_PAIRS_ORIGINAL_SHARED_TRANSACTION_RETURNED',added=added,replayed=replay or[],accepted_periods=len(final['official']),accepted_keys=sum(final['official'].values()),historical_issues=f['historical_issues'],prior_verifiers=f['routes'],old_failures_preserved=True)
