"""Fixed source index/date views; no quote or factor computation."""
from pathlib import Path
import json,sys
import api
H=api.H;G=api.G

def main():
 idx=api.index();records=[]
 for row in idx['scopes'][1:]:
  block=H/'scopes'/row['id'];block.mkdir(parents=True);api.save(block/'PLAN_REF.json',row['source_scope_plan']);p=api.doc(api.checked(row['source_scope_plan']))
  def stub(folder):
   (folder/'recover.py').write_text("from pathlib import Path\nimport sys\nsys.path.insert(0,"+repr(str(H))+ ")\nimport recover\nrecover.main(Path(__file__).resolve().parent)\n")
  stub(block)
  for day in p['days']:
   folder=block/'days'/day;folder.mkdir(parents=True);view=dict(frozen_block_plan=row['source_scope_plan'],day=day,task=p['task']+'.'+day.replace('-',''),keys=107,original_gold_keys=[k for k in p['original_gold_keys']if k[0]==day],original_full_seed_history=True);api.save(folder/'DAY_VIEW.json',view);stub(folder)
  records.append(dict(block=p['id'],days=p['days'],keys=p['keys'],original_gold_keys=p['original_gold_keys']))
 assert len(records)==61 and sum(x['keys']for x in records)==26001 and sum(len(x['original_gold_keys'])for x in records)==6
 audit=api.doc(api.AUDIT/'AUDIT_RESULT.json');assert audit['keys']==94 and audit['sources']==69;launch=api.doc(audit['old_compute_launch']['path']);exit=api.doc(audit['old_compute_exit']['path']);assert launch['pid']==exit['pid']==97942 and exit['native_exit']==-15 and exit['reason']is None
 scope=dict(status='TASK_AUTHORIZED_EXACT_DATE_UNITS_WITH_ACTUAL_ROOT_LAYOUT_EVIDENCE_NOT_NEW_HUMAN_APPROVAL',task_scope='ROOT task authorizes thin date-view implementation, tests and bounded production under unchanged original budgets; final independent ROOT acceptance remains separate',root_layout=api.pin(api.L/'ROOT_LAYOUT_PILOT_ACCEPTANCE.json'),source_index=api.pin(api.R/'SCOPE_INDEX.json'),partial_source_audit=api.pin(api.AUDIT/'AUDIT_RESULT.json'),partial_source_audit_native_exit=api.pin(api.AUDIT/'native/source94/audit.exit.json'),initial_layout=api.pin(api.L/'RESULT.json'),initial_cold=api.pin(G/'technical_recursive77_block_layout_cold_v1/RESULT.json'),allowed_blocks=[r['id']for r in idx['scopes'][1:]],original62_scope_keys=sum(r['keys']for r in idx['scopes']),reused_first_scope_keys=428,remaining61_keys=26001,original_gold_cases=6,records=records,full_history_seed_unchanged=True,full_reference_input_unchanged=True,daily_phase_key_count=107,original_full_block_keys_preserved=True,year_cap=256<<20,block_cap=128<<20,rss_cap=1<<30,threads=2,formal_credit=0)
 api.save(H/'EXECUTION_SCOPE.json',scope);print(dict(blocks=61,date_units=sum(len(x['days'])for x in records),keys=26001,samples=6))
if __name__=='__main__':main()
