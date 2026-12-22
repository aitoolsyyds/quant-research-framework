from pathlib import Path
import importlib.util,sys,ast,json,os
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_original2012_artifact_source',G/'cross26_2011_segmented_controller_candidate_v1/controller.py');R=importlib.util.module_from_spec(s);s.loader.exec_module(R)
def main():
 assert sys.argv[1:]==['check','cross26.03.2011.segment176_184.orphan.artifact']
 R.verify_release();q=R.doc(R.pin(G/'cross26_2011_bucket03_segments_v1/QUEUE.json'));j=next(x for x in q['jobs']if x['id']=='176_184');sp=R.doc(j['plan']);out=Path(sp['execution_invocation']['target']);n=R.H/'native/cross26.03.2011.segment.176_184';launch=R.doc(R.pin(n/'compute.launch.json'))
 sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 assert process_identity(launch['pid'])is None and not(n/'compute.exit.json').exists()
 assert launch['argv']==R.service.segment_invocation(sp,j['plan']) and launch['rss_cap']==1<<30
 ready=R.doc(R.pin(out/'SEGMENT_READY.json'));assert ready['native_pid']==launch['pid'] and ready['offsets']==sp['offsets'] and ready['request']==sp['request'];assert len(ready['files'])==4
 for ref in sp['source_pins']+ready['files']:R.checked(ref)
 pv=R.load(G/'cross26_block_continuation_candidate_v6/pair_validation.py','_original_pair_math_orphan_only');r=R.doc(sp['request']);g=R.doc(sp['gold']);capsule=R.doc(sp['shared_manifest']);assert r['scope']==sp['scope']==g['scope'] and g['request']==sp['request']==capsule['request']
 blocks,total=pv.inventory(r,sp['offsets']);target=H/'validation_output';target.mkdir(exist_ok=False)
 # Reuse the exact frozen full-structure/math/trace/sample comparison body.
 # The original parent-wait precondition is not claimed; this is a distinct artifact check.
 raw=Path(pv.__file__).read_text();fn=next(x for x in ast.parse(raw).body if isinstance(x,ast.FunctionDef)and x.name=='validate');source=ast.get_source_segment(raw,fn);start=source.index(' files=[];');end=source.index('\n proof=dict(',start);body=source[start:end];code='def original_artifact_comparison(plan,target,r,g,capsule,blocks,total,out):\n'+body+'\n return receipt,keys,counts,files\n'
 ns=vars(pv).copy();exec(compile(code,str(pv.__file__)+':unchanged_comparison_body_only','exec'),ns)
 pairs={str(i):ready['files'][k*2:k*2+2]for k,i in enumerate(sp['offsets'])};plan=dict(request=sp['request'],gold=sp['gold'],shared_manifest=sp['shared_manifest'],pairs=pairs,kind='ORPHAN_ARTIFACT_EXIT_UNKNOWN')
 receipt,keys,states,files=ns['original_artifact_comparison'](plan,target,r,g,capsule,blocks,total,out);report=R.doc(receipt);assert keys==j['expected_keys'] and report['independent_samples']==j['sample_count'] and report['differences']==0
 R.save(H/'ARTIFACT_CHECK.json',dict(status='ORIGINAL_FULL_STRUCTURE_AND_PRESELECTED_SAMPLE_ASSERTIONS_PASSED_ORPHAN_EXIT_UNKNOWN_NOT_NATIVE_COMPUTE_SUCCESS',pid=os.getpid(),keys=keys,states=dict(states),independent_samples=j['sample_count'],report=receipt,original_launch=R.pin(n/'compute.launch.json'),original_exit=None,segment_plan=j['plan'],segment_ready=R.pin(out/'SEGMENT_READY.json'),segment_execution=R.pin(out/'SEGMENT_EXECUTION.json'),files=files,formal_credit=0,original_completed_not_written=True))
if __name__=='__main__':main()
