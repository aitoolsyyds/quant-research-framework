from pathlib import Path
import fcntl,json,sys
import parameter
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent
# Exact already-adopted native phase implementation; only output HERE is selected.
runner=parameter.load(parameter.OLD/'run.py','_accepted_date_phase');runner.HERE=HERE
base=parameter.load(parameter.OLD/'api.py','_date_metadata_helpers')
def check():
 plan=base.doc(HERE/'PLAN.json')
 for r in plan['pins']+base.doc(HERE/'CODE_RELEASE.json')['pins']:base.checked(r)
 for d in plan['days']:
  p=HERE/'days'/d;a=parameter.api_for(p);dp=a.doc(p/'PLAN.json');ids=[s for g in dp['groups']for s in g['sources']];pairs=[tuple(v)for g in dp['groups']for v in g['component_pairs']];assert len(ids)==len(set(ids))==188 and len(pairs)==len(set(pairs))==209
  for g in dp['groups']:a.bound(p/'scopes'/g['id'])
 return plan
def main():
 assert len(sys.argv)==2 and sys.argv[1]in['test','prepare','run'];mode=sys.argv[1];plan=check()
 if mode=='test':print('THREE_DATES75_GROUPS627_COMPONENT_KEYS_AST_AND_EXACT_UNION_OK_NO_FACTOR');return
 with (HERE/'QUEUE.lock').open('a')as f:
  fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
  for day in plan['days']:
   root=HERE/'days'/day;a=parameter.api_for(root);dp=a.doc(root/'PLAN.json')
   if mode=='prepare':
    assert not(root/'native/finite.queue.prepare/prepare.launch.json').exists(),'NO_RETRY';runner.phase(root,'finite.queue.prepare','prepare');continue
   prep=a.doc(root/'PREPARED.json');e=a.doc(root/'native/finite.queue.prepare/prepare.exit.json');assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==prep['pid']
   receipts=[]
   for g in dp['groups']:
    p=root/'scopes'/g['id']
    if not(p/'native'/g['task']/'compute.launch.json').exists():runner.phase(p,g['task'],'compute')
    receipts.append(a.phase_evidence(p,g));(root/'PROGRESS.json').write_text(json.dumps(dict(day=day,completed=len(receipts),receipts=receipts),ensure_ascii=False,indent=2)+'\n')
   if not(root/'native/finite.queue.aggregate/aggregate.launch.json').exists():runner.phase(root,'finite.queue.aggregate','aggregate')
   e=a.doc(root/'native/finite.queue.aggregate/aggregate.exit.json');assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT';a.checked(a.doc(root/'AGGREGATED.json')['commit'])
  if mode=='run':base.save(HERE/'TERMINAL.json',dict(status='THREE_DATES_FINITE188_ONLY_COMPLETE_NOT265',days=plan['days'],keys=627,formal_credit=0))
if __name__=='__main__':main()
