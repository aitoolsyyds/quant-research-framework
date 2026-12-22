from pathlib import Path
from collections import Counter
import json,hashlib,sqlite3,importlib.util,sys
H=Path(__file__).resolve().parent;G=H.parent;V3=G/'other6_CHNR_execution_v3';V2=G/'other6_CHNR_execution_v2';P=G/'other6_CHNR_delta_preparation_v1'
def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for chunk in iter(lambda:f.read(1<<20),b''):h.update(chunk);n+=len(chunk)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):assert pin(r['path'])==r;return Path(r['path'])
def build_collection():
 assert doc(V3/'TERMINAL.json')['keys']==24144;proofpath=G/'other6_CHNR_2010_plan_alias_review_v1/review.py';s=importlib.util.spec_from_file_location('_CHNR_exact_metadata_diff',proofpath);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);allstates=Counter();records=[];allkeys=0;allsamples=0;refs={}
 def record(ref):checked(ref);refs[ref['path']]=ref;return doc(ref['path'])
 for year in range(2010,2026):
  y=str(year);owner=(V2 if year==2010 else V3)/'years'/y;task='other39-daily6.CHNR.'+y;scope=doc(P/'years'/y/'TARGETS_DELTA.json');old=doc(P/'years'/y/'PLAN.json');new=doc(owner/'PLAN.json');m.check(old,new);expected=record(pin(owner/'EXPECTED_READY.json'));candidate=record(expected['candidate']);projection=record(candidate['input_projection']);assert candidate['production_operators_imported']is False and candidate['production_results_opened']is False and candidate['sample_count']==72;
  for key in ['plan','samples','source_specs','release']:record(candidate[key])
  for ref in projection['prepared_reads']:checked(ref);refs[ref['path']]=ref
  assert expected['original_expected_plan']==candidate['plan']==pin(P/'years'/y/'PLAN.json')and expected['plan']==pin(owner/'PLAN.json')and expected['values']==candidate['values'];assert old['qual_npz']==new['qual_npz']
  original_targets=record(scope['old_targets']);assert '119247'not in original_targets['targets'];req=record(pin(owner/'REQUEST.json'));assert req['plan']==expected['plan']and req['independent_ready']==pin(owner/'EXPECTED_READY.json');result=record(pin(owner/'outputs/real_first/RESULT_READY.json'));assert result['request']==pin(owner/'REQUEST.json')and result['keys']==scope['keys']==len(scope['dates'])*6 and [r['native']for r in result['partitions']]==[119247]
  with sqlite3.connect((owner/'state/pipeline.sqlite3').as_uri()+'?mode=ro',uri=True)as db:row=db.execute('select id,identity,state from tasks').fetchall()
  assert len(row)==1 and row[0][0]==task and row[0][2]=='passed';rpath=owner/'state/attempts'/task/'check-001/receipt.json';receipt=record(pin(rpath));assert receipt['task_id']==task and receipt['task_identity']==row[0][1]and receipt['status']=='passed'and receipt['complete']is True
  observed=receipt['observed'];assert observed['counts']['structure']==dict(checked=scope['keys'],differences=0,expected=scope['keys'],mode='full')and observed['counts']['numeric']==dict(checked=72,differences=0,expected=72,mode='prespecified_sample')and receipt['comparison']==dict(abs=1e-12,rel=1e-12,mode='tolerance',passed=True)
  for ref in observed['pins']:record(ref)if Path(ref['path']).suffix=='.json'else checked(ref)
  native={}
  for phase in ['compute','check']:
   base=owner/'state/attempts'/task/(phase+'-001');e=record(pin(base/'exit.json'));assert type(e['native_exit'])is int and e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['phase']==phase and e['peak_group_rss_sampled']<=1<<30 and set(e['proofs'])=={'worker_launched','adapter_launched','worker_completed'}
   for ref in e['proofs'].values():d=record(ref);assert d['claim_token']==e['claim_token']
   if phase=='compute':assert e['pid']==e['adapter_pid']==result['pid']
   native[phase]=pin(base/'exit.json')
  for part in result['partitions']:checked(part['pin']);refs[part['pin']['path']]=part['pin']
  for name in ['config.json','policy.json','RELEASE.json','ADOPTION.json','PLAN_CONTROL_ALIAS.json']:record(pin(owner/name))
  if year!=2010:alias=doc(owner/'PLAN_CONTROL_ALIAS.json');assert alias['old_plan']==pin(P/'years'/y/'PLAN.json')and alias['new_plan']==pin(owner/'PLAN.json')and alias['old_plan']!=alias['new_plan']
  allstates.update(result['states']);allkeys+=result['keys'];allsamples+=72;records.append(dict(year=y,native=119247,dates=len(scope['dates']),keys=result['keys'],samples=72,states=result['states'],owner=str(owner),request=pin(owner/'REQUEST.json'),result=pin(owner/'outputs/real_first/RESULT_READY.json'),receipt=pin(rpath),native_receipts=native,old_target_zero_overlap=scope['old_targets'],plan_old=pin(P/'years'/y/'PLAN.json'),plan_new=pin(owner/'PLAN.json')))
 assert allkeys==24144 and allsamples==1152
 out=dict(status='COLLECTED16_CHNR_NATIVEYEAR_DELTA_FULL_STRUCTURE_AND1152_FIXED_SAMPLES_WAIT_ROOT',native=119247,dates=4024,keys=allkeys,states=dict(allstates),samples=allsamples,native_years=16,not_new_bucket_years=True,original_base_axis_untouched=True,global_qualification_deployed=False,zero_overlap_old=True,records=records,pins=list(refs.values()),first_scope_supplement=pin(G/'other6_CHNR_2010_plan_alias_review_v1/REVIEW.json'),all_keys_independent_arithmetic=False,strict_historical_PIT=False,efficacy_authorized=False,formal_credit=0);return out
def main():
 out=build_collection()
 if sys.argv[1:]==['verify']:assert doc(H/'COLLECTION.json')==out
 else:assert not sys.argv[1:];(H/'COLLECTION.json').write_text(json.dumps(out,indent=2))
 print(json.dumps({k:v for k,v in out.items()if k not in ['records','pins','first_scope_supplement']}))
if __name__=='__main__':main()
