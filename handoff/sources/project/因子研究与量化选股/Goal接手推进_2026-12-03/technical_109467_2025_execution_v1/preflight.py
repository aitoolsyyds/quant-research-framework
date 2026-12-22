from pathlib import Path
import sys,importlib.util,json,fcntl,hashlib,os
H=Path(__file__).resolve().parent;G=H.parent;P=G/'technical_ns2_production_candidate_v3';OWN=P/'scopes/bucket_27/2025/ns1';sys.path.insert(0,str(P));import production as p

def stream_pin(path):
 path=Path(path);h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(path.resolve()),bytes=n,sha256=h.hexdigest())
def main():
 release=p.doc(OWN/'PRODUCTION_RELEASE.json');unique={r['path']:r for r in release['pins']}
 for ref in unique.values():
  assert 'dependency_windows'not in Path(ref['path']).name;assert stream_pin(ref['path'])==ref,'ORIGINAL_INPUT_AND_CODE_CLOSURE_DRIFT'
 job=next(j for j in p.doc(OWN/'QUEUE.json')['jobs']if j['native']==109467);req=p.doc(p.checked(job['request']));target=p.doc(OWN/'TARGETS.json');assert job['keys']==req['component_keys']==316*len(target['targets']['109467'])==79000
 assert not(OWN/'runs/109467').exists()and not(OWN/'CHECK_109467.json').exists()and not list((OWN/'native').glob('109467*'))and not list((OWN/'segments').glob('109467*')),'NO_PRIOR_NATIVE_RECOMPUTE'
 with(OWN/'owner.lock').open('a')as f:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);fcntl.flock(f,fcntl.LOCK_UN)
 adapter=p.binding(OWN);actual=adapter.basis(109467);assert actual[4]==req and set(actual[7])=={109467};s,t,pre,e=p.expected_binding(Path(release['source_expected']));samples=[x for x in e['expected_rows']+e['stc_expected_rows']if x['key'][1]=='SHARADAR:109467'];assert len(samples)==16
 annual=Path(actual[0].__file__);text=annual.read_text();assert "dir_size(out)<=req['output_cap']"in text and "out=HERE/'runs'/str(native)"in(Path(adapter.__file__).read_text()),'ORIGINAL_PER_NATIVE_YEAR_OUTPUT_GUARD'
 result=dict(status='ACTUAL_ORIGINAL_BASIS_FULL_INPUT_SOURCE_CLOSURE_AND_OWNER_FRONTDOOR_PASSED',pid=os.getpid(),native=109467,bucket=27,year='2025',namespace=1,scope_owner=str(OWN),request=job['request'],target_sha256=target['target_sha256'],scope_target_pin=stream_pin(OWN/'TARGETS.json'),original_release=stream_pin(OWN/'PRODUCTION_RELEASE.json'),source_pins_checked=len(release['pins']),unique_source_pins_checked=len(unique),source_pins=list(unique.values()),expected=stream_pin(OWN/'EXPECTED_READY.json'),original_sample_count=16,scope_total_sample_count=pre['sample_cases'],keys=79000,blocks=63,max_blocks_per_original_native_phase=12,maximum_native_segments=6,rss_cap=req['rss_cap'],threads=req['threads'],phase_timeout_seconds=7200,annual_output_cap=req['output_cap'],output_budget_counting=dict(original_guard=stream_pin(annual),expression="dir_size(out)<=req['output_cap']",out=str(OWN/'runs/109467'),unit='one original native-year output tree including source_frame/checkpoint/all blocks/journals; not per segment'),no_new_input_preparation=True,factor_calls=0,formal_credit=0)
 with(H/'PREFLIGHT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:result[k]for k in ['status','pid','source_pins_checked','unique_source_pins_checked','keys','original_sample_count','annual_output_cap']}))
if __name__=='__main__':main()
