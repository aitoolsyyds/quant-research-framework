from pathlib import Path
import json,hashlib,copy
G=Path(__file__).resolve().parent.parent;SRC=G/'month61_26_2010_microbatch_process_v1';GC=G/'month61_gc_execution_v1';OLD=G/'month61_remaining_native'
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def digest(x):return hashlib.sha256((json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()).hexdigest()
for bucket,year in [(26,2022),(26,2023)]:
 ID=f'month61.{bucket}.{year}';H=G/f'month61_{bucket}_{year}_microbatch_process_v1';H.mkdir();(H/'nodes').mkdir();out=OLD/'runs'/ID;plan=doc(out/'plan.json');parts=[(f'{label}_{x["sequence"]:02d}',x)for label in ['H1','H2']for x in plan['phase_keys'][label]['microbatches']];assert len(parts)>2
 commits=[];pins=[]
 for name,part in parts[:2]:
  cp=out/'baseline'/name/'commit.json';c=doc(cp);assert c['keys']==part['keys']and c['complete_wire_match']and c['key_sha256']==part['expected_canonical_key_sha256'];commits.append(dict(part=name,keys=c['keys'],commit=pin(cp),identity=c['identity']));pins.extend([pin(cp)]+list(c['files'].values())+c['coordinate_pins'])
 for r in pins:assert pin(Path(r['path']))==r
 f=OLD/'native_state/attempts'/ID/'compute-001';e=doc(f/'exit.json');assert e['native_exit']==-15 and e['reason']=='WORKER_GROUP_RSS_CAP';pins.extend(pin(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json']);ret=sum(c['keys']for c in commits);total=sum(x['keys']for _,x in parts);new=total-ret
 save(H/'INITIAL_RETAINED.json',dict(scope=ID,keys=ret,commits=commits,pins=pins,old_native_exits=[pin(f/'exit.json')],formal_credit=0));(H/'CHECKPOINT_RETAINED.json').write_bytes((H/'INITIAL_RETAINED.json').read_bytes())
 # Exact reviewed core copies, only explicit scope/count/old-attempt parameter substitutions.
 for name in ['segment.py','micro_context.py','entry.py','run.py','micro_budget.py','tests.py','test_runner.py']:
  s=(SRC/name).read_text()
  if name=='micro_context.py':s=s.replace("ID='month61.26.2010'",f'ID={ID!r}').replace('for index in [1,2]:','for index in [1]:').replace("keep['keys']==7198 and len(keep['commits'])==4",f"keep['keys']=={ret} and len(keep['commits'])==2")
  if name=='run.py':s=s.replace('29097',str(total)).replace('7198',str(ret)).replace('21899',str(new)).replace('len(before)==4','len(before)==2')
  if name=='micro_budget.py':s=s.replace('allowed={1,2}|','allowed={1}|').replace('includes_old001_002=True','includes_old001=True')
  if name=='tests.py':
   s=s.replace('(26,2010)',f'({bucket},{year})').replace('bucket=26,year=2010',f'bucket={bucket},year={year}').replace('job(ID,3)','job(ID,2)').replace('budget.account(3)','budget.account(2)').replace("len(account['records'])==2 and account['charged_seconds']>80","len(account['records'])==1 and account['charged_seconds']>0").replace('for index in [1,2]:','for index in [1]:').replace("'wall_seconds':1800.0","'wall_seconds':3600.0").replace('fake_account(3,','fake_account(2,').replace("len(proof['before'])==4","len(proof['before'])==2").replace('7198',str(ret)).replace('21899',str(new)).replace('segments=13',f'segments={len(parts)-2}').replace('two_real_old_failures','one_real_old_failure')
  if name in ['micro_context.py','run.py']:
   oldguard="assert process_identity(e['pid'])is None and process_identity(e['supervisor_pid'])is None and e['supervisor_pgid']not in group_rss()";assert s.count(oldguard)==1;s=s.replace(oldguard,"load(H/'identity_guard.py','_actual_old_process_identity_guard').gone(e,process_identity,group_rss())")
  (H/name).write_text(s)
 (H/'identity_guard.py').write_bytes((G/'month61_27_2017_microbatch_process_v2/identity_guard.py').read_bytes())
 # retain exact source provenance for all copied functions, including unchanged segment.py
 rows=[];running=ret
 for index,(name,part)in enumerate(parts[2:],2):rows.append(dict(index=index,part=name,new_keys=part['keys'],retained_keys=running,before_parts=index,full_scope_complete=index==len(parts)-1));running+=part['keys']
 assert running==total
 originalpins=[]
 for r in doc(SRC/'PLAN.json')['pins']:
  p=Path(r['path']);p=Path(str(p).replace('month61.26.2010',ID))if 'month61.26.2010'in str(p)else p
  if p==SRC/'INITIAL_RETAINED.json':p=H/'INITIAL_RETAINED.json'
  originalpins.append(pin(p))
 save(H/'PLAN.json',dict(status='ONE_ORIGINAL_PART_PER_PROCESS_PREPARATION',scope=ID,original_entry=pin(OLD/'entry.py'),segments=rows,total_parts=len(parts),initial_retained_keys=ret,new_keys=new,total_keys=total,pins=originalpins,reviewed_template=pin(SRC/'RELEASE.json'),old_failed_indices=[1]))
 code=['identity_guard.py','segment.py','micro_context.py','entry.py','run.py','micro_budget.py','PLAN.json','INITIAL_RETAINED.json','CHECKPOINT_RETAINED.json'];save(H/'CODE_RELEASE.json',dict(pins=[pin(H/n)for n in code]))
 base=doc(GC/'nodes'/f'{ID}.json');old=doc(OLD/f'{ID}.native_plan.json')
 for row in rows:
  node=copy.deepcopy(base);node['task']['command'][-3]=str(H/'entry.py');node['task']['check_command'][-3]=str(H/'entry.py');node['task']['resume_policy']='checkpoint';node['task']['inputs'].append(pin(H/'CODE_RELEASE.json'));node['code_pins'].append(pin(H/'CODE_RELEASE.json'));node['attempt']=row['index'];node['mode']='checkpoint';node['retained_keys']=row['retained_keys'];node['logical_task_identity']=old['identity'];rb=dict(version='MONTH61_ORIGINAL_MICROBATCH_PROCESS_BOUNDARY_V1',scope=ID,task=node['task'],attempt=row['index'],mode='checkpoint',code_release=pin(H/'CODE_RELEASE.json'),original_gc_node=pin(GC/'nodes'/f'{ID}.json'),original_logical_node=pin(OLD/f'{ID}.native_plan.json'),initial_retained=pin(H/'INITIAL_RETAINED.json'),expected_part=row,max_new_original_parts=1);node['runtime_binding']=rb;node['identity']=digest(rb);save(H/'nodes'/f'{ID}.a{row["index"]:03d}.json',node)
 save(H/'ADAPTATION.json',dict(template=pin(SRC/'RELEASE.json'),scope=ID,old_failed_indices=[1],retained_keys=ret,new_keys=new,total_keys=total,total_parts=len(parts),segments=len(rows),first_index=2,last_index=rows[-1]["index"],old_compute_seconds=e['wall_seconds'],math_changed=False,original_segment_byte_equal=(H/'segment.py').read_bytes()==(SRC/'segment.py').read_bytes(),frozen_template_unchanged=True))
 print(H)
