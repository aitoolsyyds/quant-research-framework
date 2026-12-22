from pathlib import Path
import json,hashlib,copy
G=Path(__file__).resolve().parent.parent;O=G/'month61_27_2017_microbatch_process_v1';H=G/'month61_27_2017_microbatch_process_v2';H.mkdir();(H/'nodes').mkdir();(H/'accepted').mkdir()
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def digest(x):return hashlib.sha256((json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()).hexdigest()
for n in ['segment.py','entry.py','micro_budget.py','INITIAL_RETAINED.json','CHECKPOINT_RETAINED.json']:(H/n).write_bytes((O/n).read_bytes())
(H/'identity_guard.py').write_text('''"""Reject the exact old process; distinguish reused numeric PID/PGID."""\ndef gone(e,identity,groups):\n old_adapter=(e['supervisor_pgid'],e['adapter_start_identity']);old_supervisor=(e['supervisor_pgid'],e['supervisor_start_identity'])\n assert identity(e['pid'])!=old_adapter and identity(e['supervisor_pid'])!=old_supervisor,'EXACT_OLD_PROCESS_STILL_LIVE'\n if e['supervisor_pgid']in groups:\n  current=identity(e['supervisor_pgid']);assert current is not None and current!=old_supervisor,'OLD_OR_UNIDENTIFIED_PROCESS_GROUP_STILL_LIVE'\n return True\n''')
s=(O/'micro_context.py').read_text();s=s.replace("for index in [1]:","for index in [1]:")
old="assert process_identity(e['pid'])is None and process_identity(e['supervisor_pid'])is None and e['supervisor_pgid']not in group_rss()";assert s.count(old)==1;s=s.replace(old,"load(H/'identity_guard.py','_old_failure_identity_guard').gone(e,process_identity,group_rss())")
s=s.replace("def node_file(index):return H/'nodes'/f'{ID}.a{index:03d}.json'","PRIOR=G/'month61_27_2017_microbatch_process_v1'\ndef code_ref(index):return pin((PRIOR if index<10 else H)/'CODE_RELEASE.json')\ndef node_file(index):return (PRIOR if index<10 else H)/'nodes'/f'{ID}.a{index:03d}.json'")
s=s.replace("n['runtime_binding']['code_release']==pin(H/'CODE_RELEASE.json')","n['runtime_binding']['code_release']==code_ref(index)")
(H/'micro_context.py').write_text(s)
s=(O/'run.py').read_text();assert s.count(old)==1;s=s.replace(old,"load(H/'identity_guard.py','_accepted_actual_identity_guard').gone(e,process_identity,group_rss())")
s=s.replace("b['code_release']==pin(H/'CODE_RELEASE.json')","b['code_release']==code_ref(index)").replace("binding['code_release']==pin(H/'CODE_RELEASE.json')","binding['code_release']==code_ref(index)")
a=s.index('def preflight():');b=s.index('\ndef main():',a)
s=s[:a]+'''def preflight():
 p=metadata()
 for index in range(2,10):assert verify_segment(index)==doc(H/'accepted'/f'{index:03d}.json')
 segment=load(H/'segment.py','_v2_current_prefix');before=segment.existing(OUT,doc(OUT/'plan.json'));row=next(x for x in p['segments']if x['index']==10);assert len(before)==row['before_parts']and sum(x['keys']for x in before)==row['retained_keys']
 for row in p['segments'][8:]:job(ID,row['index']);assembled(row['index']);assert not(STATE/'attempts'/ID/f'compute-{row["index"]:03d}').exists()
 return dict(status='EXACT_PRIOR8_REUSED_IDENTITY_GUARD_PREFLIGHT_NO_FACTOR',scope=ID,prior_segments=8,new_segments=6,retained_keys=sum(x['keys']for x in before))
''' +s[b:];(H/'run.py').write_text(s)
for index in range(2,10):(H/'accepted'/f'{index:03d}.json').write_bytes((O/'accepted'/f'{index:03d}.json').read_bytes())
p=doc(O/'PLAN.json');p['pins']=[pin(Path(r['path']))for r in p['pins']];p['pins']+=[pin(O/'RELEASE.json'),pin(O/'CODE_RELEASE.json'),pin(O/'micro_context.py')]+[pin(O/'accepted'/f'{i:03d}.json')for i in range(2,10)];p['identity_guard_revision']='exact_pid_start_identity_with_reused_group_distinction';save(H/'PLAN.json',p)
code=['segment.py','micro_context.py','entry.py','run.py','micro_budget.py','identity_guard.py','PLAN.json','INITIAL_RETAINED.json','CHECKPOINT_RETAINED.json'];save(H/'CODE_RELEASE.json',dict(pins=[pin(H/n)for n in code]))
for row in p['segments'][8:]:
 index=row['index'];n=doc(O/'nodes'/f'month61.27.2017.a{index:03d}.json');oldcode=pin(O/'CODE_RELEASE.json');newcode=pin(H/'CODE_RELEASE.json');n['task']['command'][-3]=str(H/'entry.py');n['task']['check_command'][-3]=str(H/'entry.py');n['task']['inputs']=[newcode if r==oldcode else r for r in n['task']['inputs']];n['code_pins']=[newcode if r==oldcode else r for r in n['code_pins']];rb=n['runtime_binding'];rb.update(task=n['task'],code_release=newcode,initial_retained=pin(H/'INITIAL_RETAINED.json'),identity_guard=pin(H/'identity_guard.py'));n['identity']=digest(rb);save(H/'nodes'/f'month61.27.2017.a{index:03d}.json',n)
print(H)
