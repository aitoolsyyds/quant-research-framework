"""Actual existing receipt/orphan admission + union/pollution negatives; no fullcheck/producer or ledger write."""
from pathlib import Path
from copy import deepcopy
import importlib.util,json,sys,subprocess
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_cross2012_mixed_api_test',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
def reject(fn):
 try:fn()
 except (AssertionError,ValueError,KeyError,FileNotFoundError):return
 raise AssertionError('EXPECTED_REJECTION')
def main():
 _,B,A,E,q=a.preflight();first=a.doc(q['jobs'][0]['plan']);plan={k:first[k]for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes','source_pins']};records=[]
 for job in q['jobs']:
  if a.marker(job).exists():
   entry=a.envelope(job);proof=a.admit(plan,entry);records.append(dict(job=job['id'],category=entry['category'],keys=proof['keys'],sample_count=job['sample_count'],completion=entry['completion']))
 orphan=next(j for j in q['jobs']if j['id']==a.SID);entry=a.envelope(orphan)
 wrong=deepcopy(entry);wrong['category']='NEW_NATIVE_COMPUTE_CHECK0';reject(lambda:a.admit(plan,wrong))
 wrong=deepcopy(entry);wrong['completion']['path']=str(Path(orphan['directory'])/'COMPLETED.json');reject(lambda:a.admit(plan,wrong))
 # Change the projected proof truth while preserving the actual completion; explicit None guard must reject0.
 olddoc=a.doc;proofref=entry['record']['proof'];original=olddoc(proofref)
 a.doc=lambda ref:(original|dict(original_compute_exit=0))if ref==proofref else olddoc(ref)
 try:reject(lambda:a.admit(plan,entry))
 finally:a.doc=olddoc
 fake=[dict(offsets=j['offsets'],keys=j['expected_keys'])for j in q['jobs']];assert a.verify_union(fake,q)
 bad=deepcopy(fake);bad[-1]['offsets']=bad[0]['offsets'];reject(lambda:a.verify_union(bad,q));bad=deepcopy(fake);bad[0]['keys']-=26;reject(lambda:a.verify_union(bad,q));reject(lambda:a.verify_union(fake[:-1],q))
 a.collector() # Real original collect source one-site inverse AST and namespace construction only.
 formal=a.load(H/'formal.py','_cross2012_mixed_formal_test');formal.base();readplan=formal.plan();assert readplan['waiting_root_binding']and not readplan['eligible']and readplan['official_write']is False
 # Actual missing-ROOT front door must not create a fullcheck native or merged output.
 r=subprocess.run([sys.executable,'-B',str(H/'run.py'),'check'],capture_output=True,text=True);assert r.returncode!=0 and 'ROOT_SELECTION.json'in r.stderr
 assert not(H/'collection').exists()and not list(H.glob('native/*/*.launch.json'))
 result=dict(status='ACTUAL_AVAILABLE_GROUP_ADMISSION_AND_UNION_NEGATIVES_PASS_NOT_FULL_SCOPE',available_groups=records,negative_cases=6,original_collect_only_group_admission_site_changed=True,original_formal_transaction_import_and_readonly_empty_plan=True,actual_missing_ROOT_rejected=True,fullcheck_started=False,producer_started=False,official_write=False)
 if not(H/'TEST_RESULTS.json').exists():
  with(H/'TEST_RESULTS.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 print(json.dumps(dict(status=result['status'],available_groups=len(records),available_keys=sum(r['keys']for r in records),available_samples=sum(r['sample_count']for r in records),official_write=False)))
if __name__=='__main__':main()
