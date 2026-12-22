"""Fresh one-scope actual ordinary/orphan/private-NS2 admissions; no fullscope check, formula or transaction."""
from pathlib import Path
from copy import deepcopy
import importlib.util,json,sys,subprocess
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_remaining5_mixed_binding',H/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)
def reject(fn):
 try:fn()
 except (AssertionError,ValueError,KeyError,FileNotFoundError):return
 raise AssertionError('EXPECTED_REJECTION')
def main():
 assert len(sys.argv)==2;key=sys.argv[1];scope=H/'scopes'/key;r=b.bind(scope);a=r['api'];_,B,A,E,q=a.preflight();first=a.doc(q['jobs'][0]['plan']);plan={k:first[k]for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes','source_pins']};groups=[]
 for job in q['jobs']:
  if a.marker(job).exists():
   entry=a.envelope(job);proof=a.admit(plan,entry);groups.append(dict(job=job['id'],category=entry['category'],keys=proof['keys'],samples=job['sample_count'],completion=entry['completion']))
 assert any(g['category']=='NEW_NATIVE_COMPUTE_CHECK0'for g in groups)and any(g['category']=='ORPHAN_ARTIFACT_EXIT_UNKNOWN'for g in groups)
 j=next(j for j in q['jobs']if j['id']==a.SID);entry=a.envelope(j);bad=deepcopy(entry);bad['category']='NEW_NATIVE_COMPUTE_CHECK0';reject(lambda:a.admit(plan,bad))
 fake=[dict(offsets=j['offsets'],keys=j['expected_keys'])for j in q['jobs']];assert a.verify_union(fake,q);bad=deepcopy(fake);bad[0]['offsets']=bad[-1]['offsets'];reject(lambda:a.verify_union(bad,q))
 a.collector();assert r['formal']['collect'].__globals__['CANDIDATE_RELEASE']==H/'RELEASE.json';assert r['formal']['plan']()['waiting_root_binding']
 if r['cfg']['ns2']:
  assert E.context is B.context and E.collect_receipt is B.R.collect_receipt and B.segment.__globals__['module']is B.source_module
  assert E.context.__globals__['M']is B.M,'EXACT_ADOPTED_NS2_ROLE_LOADER'
 child=subprocess.run([sys.executable,'-B',str(H/'run.py'),'check',key],capture_output=True,text=True);assert child.returncode!=0 and 'ROOT_SELECTION.json'in child.stderr
 direct=subprocess.run([sys.executable,'-B',str(scope/'recover.py'),'check',a.NATIVE_TASK],capture_output=True,text=True);assert direct.returncode!=0 and 'COLLECT_ADMISSION.json'in direct.stderr,'ACTUAL_RECOVER_WRAPPER_PARAMETER_PATH_FRONT'
 assert not(scope/'collection').exists()and not list(scope.glob('native/*/*.launch.json'))
 result=dict(status='ACTUAL_SCOPE_ADMISSIONS_PARAMETER_AST_AND_NS2_PRIVATE_BINDINGS_PASS_NO_FULLCHECK',scope=a.TASK,keys=r['cfg']['keys'],samples=312,available_groups=groups,ns2_private_preserved=r['cfg']['ns2'],inverse_AST_proof=r['proof'],orphan_unknown_not_compute0=True,negative_cases=4,actual_recover_wrapper_missing_admission_rejected=True,original_fullcompare_reused=True,fullcheck_started=False,official_write=False)
 target=scope/'TEST_RELEASE_RESULTS.json'
 if not target.exists():target.write_text(json.dumps(result,indent=2)+'\n')
 print(json.dumps(dict(scope=a.TASK,keys=r['cfg']['keys'],available_groups=len(groups),available_keys=sum(g['keys']for g in groups),available_samples=sum(g['samples']for g in groups),ns2_private_preserved=r['cfg']['ns2'],status=result['status'])))
if __name__=='__main__':main()
