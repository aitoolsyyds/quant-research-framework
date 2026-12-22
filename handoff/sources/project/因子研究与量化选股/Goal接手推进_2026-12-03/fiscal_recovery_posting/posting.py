"""Standalone recovery evidence projected through the original archive-aware transaction."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
from copy import deepcopy
import json,hashlib,sys
from prepare import HERE,GOAL,REC,TASK,pin
sys.path.insert(0,str(GOAL/'fiscal_queue_v2'))
import ledger_context as lc
import evidence_v2
v1=lc.archive.v1;L=v1.ledger

def need(ok,reason):
 if not ok:raise ValueError(reason)
def checked(ref):
 p=Path(ref['path']);need(p.is_absolute() and p.resolve()==p,'CANONICAL_EVIDENCE');need(pin(p)==ref,'EVIDENCE_PIN_DRIFT:'+p.name);return json.loads(p.read_bytes())
def sha(x):return hashlib.sha256(json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def verify_recovery(base):
 evidence=json.loads((HERE/'EVIDENCE.json').read_bytes());need(evidence['task']==TASK,'EXACT_SUPPORTED_RECOVERY')
 for ref in evidence['pins'].values():
  p=Path(ref['path']);need(pin(p)==ref,'FROZEN_PROOF_OR_CODE_DRIFT:'+p.name)
 ctl=json.loads((REC/'RECOVERY_PLAN.json').read_bytes());spec=ctl['tasks'][TASK];policy=checked(ctl['policy']);checked(ctl['inventory']);checked(spec['source_attempt']);checked(spec['source_policy'])
 for name,digest in json.loads((REC/'CODE_PINS.json').read_bytes()).items():need(hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest,'RECOVERY_SOURCE_DRIFT')
 # Reuse original metadata/context adoption to independently bind unchanged calculation plan and new expectations.
 sys.path.insert(0,str(REC));import recover
 _,actual,_,parts=recover.context(TASK);need(actual==spec,'BOUND_RECOVERY_PLAN')
 out=Path(spec['new_output']);made=json.loads((out/'RECOVERY_PRODUCED.json').read_bytes());proof=json.loads((out/'RECOVERY_INDEPENDENT_CHECK.json').read_bytes())
 need(made['task']==proof['task']==TASK and made['policy']==ctl['policy'] and made['source_attempt']==spec['source_attempt'],'RECOVERY_PROVENANCE')
 need(proof['status']=='MIXED_INDEPENDENT_CHECK_PASSED_NOT_FORMALLY_POSTED' and proof['effects'] is False and proof['all_keys_independent_arithmetic'] is False,'SCOPED_INDEPENDENT_PASS_REQUIRED')
 native={}
 for phase,pid in [('compute',made['pid']),('check',proof['pid'])]:
  path=REC/'native'/TASK;launch=json.loads((path/(phase+'.launch.json')).read_bytes());exit=json.loads((path/(phase+'.exit.json')).read_bytes())
  expected=[str(GOAL.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(REC/'recover.py'),phase,TASK]
  need(launch['pid']==exit['pid']==pid and launch['identity']==exit['identity'] and launch['argv']==expected,'REAL_NATIVE_LAUNCH_IDENTITY')
  need(type(exit['native_exit']) is int and exit['native_exit']==0 and exit['source']=='OWN_SUBPROCESS_WAIT' and exit['reason'] is None,'ACTUAL_NATIVE_WAIT_ZERO')
  need(launch['rss_cap']==(3 if phase=='compute' else 2)*2**30 and exit['peak_sampled_rss']<=launch['rss_cap'],'ORIGINAL_RESOURCE_CAP')
  native[phase]=dict(launch=pin(path/(phase+'.launch.json')),exit=pin(path/(phase+'.exit.json')))
 need(proof['producer_pid']==made['pid'] and proof['result']==made['result'],'PRODUCER_CHECK_BINDING');result=checked(made['result'])
 comparator=policy['adapter_controls']['fiscal_comparator'];need(pin(Path(comparator['path']))==comparator,'FROZEN_ORIGINAL_COMPARATOR_TOLERANCE')
 months={};source=Path(spec['source_attempt']['path']).parent;payload_pins=[]
 reports={r['period']:r for r in proof['reports']};need(set(reports)==set(spec['periods'])=={'201204','201205'},'EXACT_TWO_MONTHS')
 for period in spec['periods']:
  month=spec['calculation_plan']['months'][period];expected=checked(spec['versioned_expectations'][period])['months'][period]
  need(expected['keys']==2916 and expected['source_count']==162 and expected['decision_at']==month['decision_at'],'NEW_EXPECTATION_SCOPE')
  expected_rows=expected['expected_rows'];need(pin(Path(expected_rows['path']))==expected_rows,'NEW_EXPECTATION_BODY_HASH')
  production=result['months'][period];entries={r['bucket']:r for r in production['buckets']};need(set(entries)==set(range(64)) and len(production['buckets'])==64,'EXACT_MIXED64_REFS')
  need(production['retained_buckets']==len(spec['retained'][period]) and production['new_buckets']==len(spec['missing'][period]),'RETAINED_MISSING_COUNTS')
  total=0
  for bucket,row in entries.items():
   ref=row['commit'];commit=checked(ref);path=Path(ref['path'])
   if str(bucket) in spec['retained'][period]:need(ref==spec['retained'][period][str(bucket)],'ORIGINAL_COMMIT_REUSED_UNCHANGED');root=source
   else:need(bucket in spec['missing'][period],'ONLY_DECLARED_MISSING_BUCKETS');root=out
   need(path==root/('period='+period)/f'bucket={bucket:02d}'/'commit.json','EXACT_MIXED_COMMIT_PATH')
   need(commit['period']==period and commit['bucket']==bucket and commit['decision_at']==month['decision_at'] and commit['origin']=='REAL' and commit['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED','COMMIT_SCOPE')
   need(row['keys']==commit['keys'] and row['typed_rows_sha256']==commit['typed_rows_sha256'],'RESULT_COMMIT_CANONICAL_IDENTITY')
   total+=commit['keys']
   for payload in commit['files'].values():
    body=Path(payload['path']);need(body.parent==path.parent and pin(body)==payload,'MIXED_PAYLOAD_HASH');payload_pins.append(payload)
  report=reports[period];need(report['status']=='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES' and report['keys']==total==month['total_keys'] and report['independent_cases']==2916 and report['difference_count']==0 and report['effects'] is False and report['all_keys_independent_arithmetic'] is False,'ORIGINAL_FULL_STRUCTURE_AND_SAMPLE_CHECK')
  need(report['states']==production['states'] and production['keys']==total,'RESULT_REPORT_STATE_COUNTS')
  months[period]=dict(keys=total,independent_cases=2916,states=report['states'])
 rows,paused=v1.previous.snapshot(base);row=rows[TASK];need(row['identity']==base['nodes'][TASK]['identity'] and row['state'] in {'blocked','failed'},'ORIGINAL_FAILURE_RETAINED')
 recovery=dict(schema_version=1,kind='standalone_mixed_original_new_native_recovery',source_task_state=row['state'],original_sqlite_result_identity=row['result_identity'],independent_recovery_identity=sha(dict(proof=pin(out/'RECOVERY_INDEPENDENT_CHECK.json'),native=native,policy=ctl['policy'])),evidence=pin(HERE/'EVIDENCE.json'),independent_check=pin(out/'RECOVERY_INDEPENDENT_CHECK.json'),native=native,policy=ctl['policy'],versioned_expectations=spec['versioned_expectations'],comparator=comparator,payload_pins=payload_pins,all_keys_independent_arithmetic=False,effects=False)
 return dict(task_id=TASK,identity=row['identity'],sqlite_result_identity=row['result_identity'],result_origin='STANDALONE_MIXED_RECOVERY',months=months,structure_keys=sum(r['keys'] for r in months.values()),prespecified_numeric_cases=5832,all_keys_independent_arithmetic=False,recovery=recovery,effects=False)

def collect():
 context,official=lc.load();record=verify_recovery(context['base'])
 old=official['index']['pairs'].get(TASK)
 if old is not None:need(old==record,'POSTED_RECOVERY_EVIDENCE_DRIFT')
 ordinary=FunctionType(v1.previous.collect.__code__,v1.previous.collect.__globals__|{'verify':evidence_v2.verify})
 combined=FunctionType(v1.collect.__code__,v1.collect.__globals__|{'previous':SimpleNamespace(collect=ordinary)})
 # Exclude only the independently recovered original slot from ordinary scheduler-pass validation.
 filtered=context|{'base':context['base']|{'nodes':{k:v for k,v in context['base']['nodes'].items() if k!=TASK}}}
 existing={k:v for k,v in official['index']['pairs'].items() if k!=TASK}
 report,stats=combined(filtered,verify_body=v1.verify_payloads,existing=existing)
 report=lc.archive.isolate(report,existing)
 need(TASK not in {r['task_id'] for r in report['verified']},'NO_DOUBLE_RECOVERY_PROJECTION')
 report['verified'].append(record);report['standalone_recovery_original_state']=record['recovery']['source_task_state']
 return dict(context=context,official=official,report=report,archive_stats=stats,recovery=record,official_write=False)

def changes_for(approved):
 def changes(ctl,state,records):
  selected=[r for r in records if r['task_id']==TASK];need(len(selected)<=1,'DUPLICATE_RECOVERY_RECORD')
  for record in selected:
   need(record==approved,'ONLY_VERIFIED_RECOVERY_RECORD')
   old=state['index']['pairs'].get(TASK)
   if old is not None:need(old==record,'RECOVERY_RESULT_DRIFT')
  added,after=v1.changes(ctl,state,records)
  if TASK in added:
   rows=[json.loads(line) for line in after[L.EVENTS].splitlines()]
   events=[r for r in rows if r.get('event')==L.EVENT and r.get('task_id')==TASK];need(len(events)==1,'EXACT_RECOVERY_EVENT')
   events[0]['standalone_recovery']=approved['recovery']
   after[L.EVENTS]=b''.join((json.dumps(r,ensure_ascii=False,sort_keys=True)+'\n').encode() for r in rows)
   need(len(after[L.EVENTS])<=16<<20,'OFFICIAL_EVENT_CAP')
  return added,after
 return changes

def read_ledger(ctl,base):
 snapshot=v1.read_ledger(ctl,base);entry=snapshot['index']['pairs'].get(TASK)
 if entry is not None:
  events=[json.loads(line) for line in snapshot['raw'][L.EVENTS].splitlines() if json.loads(line).get('event')==L.EVENT and json.loads(line).get('task_id')==TASK]
  need(entry['result_origin']=='STANDALONE_MIXED_RECOVERY' and len(events)==1 and events[0].get('standalone_recovery')==entry['recovery'],'RECOVERY_INDEX_EVENT_BINDING')
 return snapshot

def export_for_controller():
 """Not called by this preparation; original lock/journal/atomic writer only."""
 work=v1.previous.WORK;ctl=v1.evidence.CTL
 with L.writer(work):
  replay=L.recover(ctl,work);found=collect();context=found['context'];report=found['report'];before=read_ledger(ctl,context['base'])
  need(not report['exceptions'],'UNRESOLVED_COLLECTION_EXCEPTION')
  verified={r['task_id']:r for r in report['verified']}
  need(all(k in verified and verified[k]==r for k,r in before['index']['pairs'].items()),'PRIOR_OFFICIAL_EVIDENCE_DRIFT')
  need(all(v1.evidence.file_id(p.stat())==signature for p,signature in found['archive_stats'].items()),'ARCHIVE_CHANGED_BEFORE_TRANSACTION')
  publish=FunctionType(L.commit.__code__,L.commit.__globals__|{'changes':changes_for(found['recovery'])})
  added=publish(ctl,work,before,report['verified'],before_replace=lambda _:None);final=read_ledger(ctl,context['base'])
  return dict(added=added,replayed=replay or [],accepted_periods=len(final['official']),accepted_keys=sum(final['official'].values()),original_scheduler_state_preserved=True)

def plan():
 found=collect();changes=changes_for(found['recovery']);state=deepcopy(found['official']);added,after=changes(v1.evidence.CTL,state,found['report']['verified'])
 return dict(status='READONLY_RECOVERY_TRANSACTION_PLAN',eligible=added,added_recovery_keys=found['recovery']['structure_keys'],current_periods=len(found['official']['official']),exceptions=found['report']['exceptions'],incomplete_pairs=found['report']['incomplete_pairs'],original_scheduler_state=found['recovery']['recovery']['source_task_state'],original_sqlite_result_identity=found['recovery']['sqlite_result_identity'],official_write=False,after_sha256={name:hashlib.sha256(raw).hexdigest() for name,raw in after.items()})
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'ONLY_READONLY_PLAN_CLI');result=plan();(HERE/'PLAN_RESULT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
