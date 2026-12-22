from pathlib import Path
import json,hashlib,collections,io
import numpy as np
HERE=Path(__file__).resolve().parent;BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03');SCOPE=HERE;STAGE=BASE/'cross26_shared_input_native_v1';MARKET=HERE/'shared_market'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
request=json.loads((SCOPE/'REQUEST.json').read_bytes());exact=json.loads((SCOPE/'EXACT_SHARED_READSET.json').read_bytes());capsule=json.loads((MARKET/'INPUT_READY.json').read_bytes());exit=json.loads((STAGE/'native/shared_market/prepare.exit.json').read_bytes());launch=json.loads((STAGE/'native/shared_market/prepare.launch.json').read_bytes());assert exit['native_exit']==0 and exit['reason'] is None and exit['pid']==launch['pid'];assert exit['peak_sampled_rss']<=1<<30
assert capsule['request']==pin(SCOPE/'REQUEST.json') and capsule['shape']==[2757,503,5] and capsule['origin']=='REAL' and capsule['actual_published_at'] is capsule['actual_available_at'] is None
reads=capsule['read_ledger'];assert len(reads)==len({r['path'] for r in reads})==731;assert sum(r['bytes'] for r in reads)==exact['encoded_total']==3399499186
planned={r['path']:r for b in request['input']['quote_buckets'] for r in b['parts']};assert {r['path']:r for r in reads}==planned
files={Path(r['path']).stem:r for r in capsule['files']}
for r in files.values():assert pin(Path(r['path']))==r
values=np.load(files['values']['path'],mmap_mode='r',allow_pickle=False);states=np.load(files['states']['path'],mmap_mode='r',allow_pickle=False);ords=np.load(files['source_ordinals']['path'],mmap_mode='r',allow_pickle=False);assert values.shape==states.shape==(2757,503,5) and ords.shape==(2757,503);observed=ords>=0;assert np.array_equal((states!=0).all(axis=2),observed) and np.array_equal((states!=0).any(axis=2),observed);assert np.isin(states,[0,1,2,3,4,5,6,7]).all();assert np.isfinite(values[states==1]).all();assert np.count_nonzero(states==1)==capsule['quote_states']['VALID']==6588520
candidate=json.loads((HERE/'EXPECTED_CANDIDATE.json').read_bytes());samples=json.loads((SCOPE/'PRESPECIFIED_SAMPLES.json').read_bytes());assert candidate['sample_count']==312 and candidate['states']=={'HELD':312} and candidate['finite_arithmetic_cases']==0;assert candidate['request']==pin(SCOPE/'REQUEST.json') and candidate['sample_plan']==pin(SCOPE/'PRESPECIFIED_SAMPLES.json') and candidate['input_capsule']==pin(MARKET/'INPUT_READY.json');assert candidate['adapter']==pin(HERE/'build_expected.py') and pin(Path(candidate['independent_ast']['path']))==candidate['independent_ast'];assert {tuple(r['key']) for r in candidate['values']}=={tuple(r['key']) for r in samples['samples']}
with np.load(request['input']['reference_mask']['path'],allow_pickle=False) as z:unknown={str(d):int((row==2).sum()) for d,row in zip(z['dates'],z['state'],strict=True)}
for row in candidate['values']:
 assert row['state']=='HELD' and row['exact'] is row['raw'] is None and 'UNRESOLVED_REFERENCE_POOL' in row['held_reasons'];assert row['reference_reads']
 for p in row['reference_reads']:assert p['bound'] and p['unknown']==unknown[p['observation']] and p['unknown']>0
record=dict(status='REAL_SHARED_INPUT_AND312_INDEPENDENT_HELD_WITNESSES_VERIFIED_NOT_FACTOR_PRODUCTION',shared_input=pin(MARKET/'INPUT_READY.json'),native_exit=pin(STAGE/'native/shared_market/prepare.exit.json'),read_containers=731,selected_frames=31521,independent_expectation=pin(HERE/'EXPECTED_CANDIDATE.json'),samples=312,finite_arithmetic_cases=0,all_sample_states='HELD',reference_unknowns_preserved=True,shared_input_arithmetic_independently_recomputed=False,efficacy_authorized=False,effects=False)
(HERE/'ROOT_ACCEPTANCE.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(samples=312,finite_arithmetic_cases=0,shared_containers=731,peak_rss=exit['peak_sampled_rss'],status=record['status'])))
