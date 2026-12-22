"""Read back the adoption artifacts and seal the observer's result."""
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from rehearse import digests, guard, writer
from readback import HERE as w, need, pin, read, seal

sys.addaudithook(guard)
c=read(w/'CANDIDATE_B_RECORD.json')
v=read(w/'INDEPENDENT_READBACK.json')
n=read(w/'FIXED_NUMERIC_READBACK.json')
p=read(w/'FORMAL_PLAN_AFTER_DAILY58.json')
posted=read(w/'FORMAL_READBACK_AFTER_POST.json')
rebase=read(w/'DAILY58_REBASE_READBACK.json')
t=read(w/'current_after_daily58/COPY_REHEARSAL.json')
critical=[v[k] for k in ('candidate','joint','joint_parent_wait','joint_parent_launch','original_same_inode_release',
                          'ready','B_receipt','B_detail','fixed_selection','signed_slot')]
critical.extend([n['oracle'],t['original_publisher'],t['original_transaction']])
for ref in critical:
    need(pin(Path(ref['path']))==ref,'SOURCE_PIN_CHANGED')
need(v['full_unique_keys']==28365 and n['checked']==1464 and p['eligible']==[c['scope']]
     and p['all_other_axes_preserved'] and p['daily58_existing_events']==1
     and posted['eligible']==[] and posted['matching_formal_events']==1
     and rebase['status']=='PASS_ACTUAL_DAILY58_PRESERVED_IN_BOTH_RECOVERED_COPIES' and t['official_snapshots_identical'],'MISSING_BUSINESS_ACCEPTANCE')
for case in t['checks'].values():
    need(case['sigkill_returncode']==-9 and case['started_totals']==[654,18860224]
         and case['settled_totals']==[655,18888589] and case['recovered']==[c['scope']]
         and not case['recovery_added'] and not case['replay_added'],'MISSING_FAULT_RECOVERY')

cmds=[('readback','-I','readback.py',[]),('review_readback','-I','readback.py',[str(w/'review_readback')]),
      ('archive_replay',None,'rehearse.py',['--sealed-baseline',str(w/'archive_replay')]),
      ('plan_after_daily58',None,'rehearse.py',['plan']),
      ('current_after_daily58',None,'rehearse.py',[str(w/'current_after_daily58')]),
      ('readback_after_post',None,'rehearse.py',['plan'])]
runs=[]
for label,flag,name,args in cmds:
    e=w/(label+'.exit')
    need(int(e.read_text())==0,'NATIVE_INSPECTION_EXIT')
    runs.append({'argv':[sys.executable]+([flag] if flag else [])+['-B',str(w/name)]+args,
                 'exit':0,'exit_evidence':pin(e)})
original=writer()
current=digests(original.shared.snapshot(original.shared.CTL)['raw'])
files=['接收说明.md','CANDIDATE_B_RECORD.json','INDEPENDENT_READBACK.json','FIXED_NUMERIC_READBACK.json',
       'BASELINE_PIN.json','FORMAL_PLAN_READ_ONLY.json','readback.py','rehearse.py','assemble_result.py',
       'archive_replay/COPY_REHEARSAL.json','review_readback/INDEPENDENT_READBACK.json',
       'FORMAL_PLAN_AFTER_DAILY58.json','DAILY58_REBASE_READBACK.json','current_after_daily58/COPY_REHEARSAL.json',
       'FORMAL_READBACK_AFTER_POST.json']
print(seal(w/'RESULT.json',{
    'status':'PASS','scope':c['scope'],'task_keys':['F03-03'],'official_adoption_by_main':rebase['formal_acceptance_by_main'],
    'official_readback':{'settled_sha256':current,'matching_formal_events':posted['matching_formal_events'],
                         'repeat_added':0},
    'evidence_scope':{'full_unique_keys':v['full_unique_keys'],'partitions':len(v['partitions']),
        'part_tables':v['part_table_count'],'coordinate_payload_pairs':len(v['coordinates']),
        'numerical_fixed_samples':n['checked'],'numeric_differences':0,'absolute_error_max':n['maximum_absolute_error'],
        'all_keys_independent_arithmetic':False,'effects':False},
    'official_baseline_observed':{'buckets':p['baseline']['accepted_bucket_years'],'keys':p['baseline']['accepted_keys'],
        'daily58_formal_events_observed':p['daily58_existing_events'],'sha256_by_file':p['official_source_sha256'],
        'current_matches_verified_post':current==posted['official_source_sha256']},
    'official_settled_delta':{'buckets':p['projection']['accepted_bucket_years'],'keys':p['projection']['accepted_keys'],
        'bucket_increment':1,'key_increment':c['formal_keys'],'actual_daily58_preservation_demonstrated':rebase['daily58_totals'],
        'original_read_and_merge_occurs_under_original_formal_lock':True},
    'joint':{k:v[k] for k in ('joint','joint_parent_wait','original_same_inode_release','outer','native')},
    'copy_recovery':{'injected_sigkill_exits':{k:x['sigkill_returncode'] for k,x in t['checks'].items()},
        'recovery_conflict':t['checks']['after_events']['recovery_conflict'],
        'candidate_conflict':t['checks']['after_events']['candidate_conflict'],
        'each_recovery_count':1,'repeat_additions':0,'confirmed_original_03_control_pins':len(t['original_03_source_and_control_pins'])},
    'input_refs':critical,'deliverables':{name:pin(w/name) for name in files},'runs':runs,
    'formal_write':False,'production_lock_opened':False,'original_03_db_opened':False,
    'remaining':['Numerical verification covers 1,464 fixed sample keys.']}))
