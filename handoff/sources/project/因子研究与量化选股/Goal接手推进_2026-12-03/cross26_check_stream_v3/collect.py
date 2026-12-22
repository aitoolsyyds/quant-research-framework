from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;OLD=GOAL/'cross26_first_production_v1';PRODUCED=GOAL/'cross26_resume_v2'
def pin(p):
 h=hashlib.sha256();count=0
 with p.open('rb') as f:
  for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);count+=len(raw)
 return dict(path=str(p),bytes=count,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);assert pin(p)==ref;return p

def main():
 ready=json.loads((PRODUCED/'output/RESULT_READY.json').read_text());compute=json.loads((PRODUCED/'native/cross26.44.2010.resume_v2/compute.exit.json').read_text());check=json.loads((HERE/'native/cross26.44.2010.stream_v3/check.exit.json').read_text());receipt=json.loads((HERE/'CHECK_RECEIPT.json').read_text());req=json.loads((OLD/'REQUEST.json').read_text());method=json.loads((HERE/'CHECK_METHOD.json').read_text())
 for r in [compute,check]:assert r['native_exit']==0 and r['reason'] is None and r['source']=='OWN_SUBPROCESS_WAIT'
 assert compute['pid']==ready['native_pid'] and ready['request']==pin(OLD/'REQUEST.json')
 assert ready['keys']==receipt['full_keys']==263952 and ready['states']==receipt['states']=={'HELD':263952} and len(ready['files'])==64
 assert receipt['complete'] and receipt['status']=='passed' and receipt['differences']==0 and receipt['independent_samples']==312
 assert len(req['sources'])==26 and len({s['source_id'] for s in req['sources']})==26
 for ref in ready['files']:checked(ref)
 assert method['production_result']==pin(PRODUCED/'output/RESULT_READY.json') and method['original_trace_pins']==[r for r in ready['files'] if Path(r['path']).name.startswith('ranks')]
 for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:checked(ref)
 for ref in json.loads((HERE/'EXECUTION_RELEASE.json').read_text())['pins']:checked(ref)
 result=dict(status='CROSS26_BUCKET44_2010_REAL_PROGRAM_STRUCTURE_STATE_CLOCK_DAG_AND312_CASES_ROOT_ACCEPTED',scope=req['scope'],keys=263952,sources=26,prespecified_state_samples=312,finite_arithmetic_sample_cases=0,states=ready['states'],distinct_rank_nodes=receipt['distinct_rank_nodes'],output_rank_links=receipt['output_rank_links'],production=pin(PRODUCED/'output/RESULT_READY.json'),compute_exit=pin(PRODUCED/'native/cross26.44.2010.resume_v2/compute.exit.json'),check_exit=pin(HERE/'native/cross26.44.2010.stream_v3/check.exit.json'),receipt=pin(HERE/'CHECK_RECEIPT.json'),method=pin(HERE/'CHECK_METHOD.json'),request=pin(OLD/'REQUEST.json'),independent_gold=pin(OLD/'GOLD_READY.json'),checkpoint_manifest=pin(PRODUCED/'RESUME_MANIFEST.json'),part224_reconciliation=pin(PRODUCED/'PART224_RECONCILIATION.json'),source_versions=req['sources'],check_peak_sampled_rss=check['peak_sampled_rss'],old_production_failure=pin(OLD/'native/cross26.44.2010/compute.exit.json'),old_checker_resource_failure=pin(PRODUCED/'native/cross26.44.2010.resume_v2/check.exit.json'),all_keys_independent_arithmetic=False,usable_factors_certified=0,full_reference_pool_confirmed=False,full_history_complete=False,efficacy_authorized=False,effects=False)
 with (HERE/'ROOT_ACCEPTANCE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items() if k in ['status','keys','sources','prespecified_state_samples','finite_arithmetic_sample_cases','states','check_peak_sampled_rss','usable_factors_certified']},ensure_ascii=False))
if __name__=='__main__':main()
