from pathlib import Path
import json,hashlib,re,sys
H=Path(__file__).resolve().parent;G=H.parent;P=G/'other6_CHNR_delta_preparation_v1';OLD=G/'other6_native_15_2010_v1';PIPE=G.parent/'本地自动流水线_2026-12-03'
def pin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def save(p,r):
 with p.open('x')as f:json.dump(r,f,indent=2)
 return pin(p)
def build(y,candidate,projection_phase,expected_phase):
 dest=H/'years'/y;dest.mkdir(parents=True);own=P/'years'/y;task='other39-daily6.CHNR.'+y;scope_root=P/'ROOT_DELTA_SCOPE_ACCEPTANCE.json';assert doc(scope_root);c=doc(candidate);samples=doc(own/'SAMPLES.json');assert c['sample_count']==len(c['values'])==72 and {tuple(x['key'])for x in samples['samples']}=={tuple(x['key'])for x in c['values']}and not c['production_results_opened']and not c['production_operators_imported'];native=[]
 for directory,phase in [projection_phase,expected_phase]:
  e,l=doc(directory/(phase+'.exit.json')),doc(directory/(phase+'.launch.json'));assert type(e['native_exit'])is int and e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30;native+=[pin(directory/(phase+'.exit.json')),pin(directory/(phase+'.launch.json'))]
 review=save(dest/'ORACLE_ADMISSION.json',dict(status='PROGRAMMATIC_ORIGINAL_ORACLE_NATIVE0_AND_FIXED_SCOPE_VALIDATED',root_scope=pin(scope_root),candidate=pin(candidate),native=native,samples=72,source='Original oracle builder checks; not human approval or model self-report',scope='CHNR_DELTA_ONLY'))
 c.update(status='OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY',candidate=pin(candidate),native_parent_review=review);er=save(dest/'EXPECTED_READY.json',c);ad=save(dest/'ADOPTION.json',dict(status='ADOPTED_OTHER39_DAILY6_CHNR_DELTA_NATIVEYEAR',plan=pin(own/'PLAN.json'),independent_ready=er,efficacy_authorized=False,raw_archive_opens=0,root_scope=pin(scope_root),scope='ONLY119247_DELTA_NOT_WHOLEBUCKET_OR_GLOBALQUALIFICATION',programmatic_contract_binding=True));rq=doc(OLD/'REQUEST.json')|dict(task=task,output=str(dest/'outputs/real_first'),plan=pin(own/'PLAN.json'),adoption=ad,independent_ready=er);save(dest/'REQUEST.json',rq)
 entry=dest/'entry.py';entry.write_text('import sys\nfrom pathlib import Path\nsys.path.insert(0,'+repr(str(H))+')\nimport production_entry\nsys.argv=[sys.argv[0],'+repr(str(dest))+',sys.argv[1]]\nproduction_entry.main()\n')
 releasepins=[pin(p)for p in [entry,H/'production_entry.py',H/'build.py',P/'entry.py',P/'delta_adapter.py',P/'ROOT_DELTA_SCOPE_ACCEPTANCE.json',OLD/'entry.py',dest/'REQUEST.json',dest/'EXPECTED_READY.json',dest/'ADOPTION.json',dest/'ORACLE_ADMISSION.json',own/'PLAN.json',PIPE/'other39_production/run.py',PIPE/'other39_production/check.py',PIPE/'other39_production/support.py']];save(dest/'RELEASE.json',dict(status='EXACT_DELTA_YEAR_ORIGINAL_MATH_AND_SCHEDULER',pins=releasepins))
 cfg=doc(OLD/'config.json');t=cfg['tasks'][0];t.update(id=task,cwd=str(dest),outputs=[str(dest/'outputs/real_first')],inputs=[pin(dest/n)for n in ['REQUEST.json','EXPECTED_READY.json','ADOPTION.json','ORACLE_ADMISSION.json','RELEASE.json']]+[pin(own/'PLAN.json')]);t['command']=[str(x).replace(str(OLD),str(dest))for x in t['command']];t['check_command']=[str(x).replace(str(OLD),str(dest))for x in t['check_command']];save(dest/'config.json',cfg)
 pol=doc(OLD/'policy.json');pol.update(state_dir=str(dest/'state'),output_roots=[str(dest/'outputs')])
 for e in pol['entries']:
  e['cwd']=str(dest);e['argv_prefix']=[str(x).replace(str(OLD),str(dest))for x in e['argv_prefix']];e['tail_regex']=[e['role'],re.escape(str(dest/'outputs/real_first'))];e['pins']=[pin(entry)if Path(x['path'])==OLD/'entry.py'else x for x in e['pins']]+[pin(H/'production_entry.py'),pin(P/'entry.py'),pin(P/'delta_adapter.py')]
 save(dest/'policy.json',pol);return dest
if __name__=='__main__':
 assert sys.argv[1:]==['2010'];build('2010',P/'years/2010/EXPECTED_CANDIDATE_V2.json',(P/'native/other6.CHNR.2010','projection'),(P/'native/other6.CHNR.2010','expected_v2'))
