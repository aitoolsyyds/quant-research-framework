from pathlib import Path
import importlib.util,sys,json,ast,os
H=Path(__file__).resolve().parent;G=H.parent;OWN=G/'cross26_remaining_years_preparation_v1/2023/bucket_00';N=G/'cross26_2021_2023_input_queue_candidate_v1/years/2023/native/cross26.2023.bucket00.input'
def main():
 assert sys.argv[1:]==['check','cross26.2023.orphan.input.check']
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 l=json.loads((N/'prepare.launch.json').read_text());assert process_identity(l['pid'])is None and not(N/'prepare.exit.json').exists()
 root=json.loads((N.parents[1]/'ROOT_ORPHAN_ARRAY_QA.json').read_text());assert root['original_exit']is None and root['consumer_adoption_pending']is True
 p=G/'cross26_remaining_years_preparation_v1/entry.py';spec=importlib.util.spec_from_file_location('_original2023_array_check',p);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
 me=m.common.doc(m.common.pin(N/'metadata.exit.json'));ml=m.common.doc(m.common.pin(N/'metadata.launch.json'));assert me['native_exit']==0 and me['source']=='OWN_SUBPROCESS_WAIT' and me['pid']==ml['pid'] and me['identity']==ml['identity']
 # Reuse all original array/source/clock/membership assertions after the parent wait gate.
 raw=p.read_text();f=next(x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef)and x.name=='verify_prepared');s=ast.get_source_segment(raw,f);body=s[s.index("cpref=common.pin"):];body='def verify_orphan_arrays(own,launch_ref,exit_ref):\n import numpy as np\n r,b=context(own);'+body
 assert body.count("common.save(own/'INPUT_QA.json',record)")==1;body=body.replace("common.save(own/'INPUT_QA.json',record)","common.save(OUTPUT/'INPUT_QA.json',record)").replace('YEAR_SHARED_INPUT_BINDING_ARRAY_QA_NOT_FACTOR_PASS','ORPHAN_FULL_ARRAY_QA_PASSED_ORIGINAL_PREPARE_EXIT_UNKNOWN')
 ns=vars(m)|dict(OUTPUT=H);exec(compile(body,str(p)+':original_array_assertions_orphan_provenance','exec'),ns);result=ns['verify_orphan_arrays'](OWN,m.common.pin(N/'prepare.launch.json'),None);assert result['capsule']==root['capsule'] and result['prepare_exit']is None
 m.common.save(H/'CHECK_RESULT.json',dict(pid=os.getpid(),status='REAL_NEW_ARRAY_CHECK_NOT_ORIGINAL_PREPARE_WAIT',input_qa=m.common.pin(H/'INPUT_QA.json'),capsule=result['capsule'],original_prepare_launch=m.common.pin(N/'prepare.launch.json'),original_prepare_exit=None,root_structural_readback=m.common.pin(N.parents[1]/'ROOT_ORPHAN_ARRAY_QA.json'),factor_calls=0,formal_credit=0))
if __name__=='__main__':main()
