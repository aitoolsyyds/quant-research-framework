"""Fullfinite188 Jan3 metadata and exact remaining62-block schedule; no numerical call."""
from pathlib import Path
import json,hashlib,ast,sys
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1'
def pin(path):
 b=path.read_bytes();return dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(path,obj):
 with path.open('x')as f:json.dump(obj,f,indent=2)
 return pin(path)
if __name__=='__main__':
 template=G/'technical_finite_first8_preparation_v1';old=json.loads((template/'PLAN.json').read_text());req=json.loads((OLD/'requests/109467.json').read_text());catalog=json.loads(Path(req['component_catalog']['path']).read_text());routes=json.loads(Path(old['route_plan']['path']).read_text());finite=[s['source_id']for s in catalog['sources']if routes['records'][s['source_id']]['group']!='S03'];assert len(finite)==188 and sum(len(s['components'])for s in catalog['sources']if s['source_id']in finite)==209
 gold=json.loads((OLD/'EXPECTED_READY.json').read_text());samples=[r for r in gold['expected_rows']if r['key'][0]=='2024-01-03'and r['key'][1]=='SHARADAR:109467'and r['key'][2]in finite];assert len(samples)==1 and samples[0]['key'][2]=='TALIB::SMA'
 refs={r['path']:r for r in old['source_pins']};paths=[template/'recover.py',template/'CODE_RELEASE.json',template/'PLAN.json',G/'ROOT_BLOCK248_COMPOSITE_FULL1264_ACCEPTANCE_V1.json',G/'ROOT_FINITE188_109467_20240102_ACCEPTANCE_V1.json',G/'ROOT_RECURSIVE77_109467_20240102_ACCEPTANCE_V1.json',G/'technical_block248_cold_resume_qa_fix_v1/QA_RESULT.json',G/'technical_block248_composite_assembly_v1/RELEASE.json',G/'fiscal_partial_recovery/supervise.py',OLD/'TARGETS.json',OLD/'EXPECTED_READY.json']
 for path in paths:r=pin(path);refs[r['path']]=r
 plan=dict(old,status='FINITE188_JAN3_SINGLE_NATIVE_ORIGINAL_API_METADATA_ONLY',day='2024-01-03',sources=finite,source_pins=list(refs.values()),components=209,original_gold_keys=[samples[0]['key']],rss_cap=1<<30,threads=2,source_groups=1,original_api_NativePrefix_calls=1,qlib_endpoint_code_unchanged=True,formula_started=False,full265_complete=False)
 save(H/'PLAN.json',plan)
 target=json.loads((OLD/'TARGETS.json').read_text());days=target['targets']['109467'];assert len(days)==252;all_offsets=list(reversed(range(0,len(days),4)));assert all_offsets[0]==248 and len(all_offsets)==63
 known={'2024-12-26','2024-12-27','2024-12-30','2024-12-31','2024-01-02'};blocks=[]
 for off in all_offsets[1:]:
  block=days[off:off+4];pending=[d for d in reversed(block)if d not in known];existing=[d for d in block if d in known];blocks.append(dict(offset=off,dates=block,original_evaluation_order=list(reversed(block)),pending_days=pending,reused_days=existing,new_finite_keys=209*len(pending),new_recursive_keys=107*len(pending),new_keys=316*len(pending),block_keys=316*len(block),state='PLANNED_NOT_DISPATCHED'))
 assert len(blocks)==62 and sum(len(b['pending_days'])for b in blocks)==247 and sum(b['new_keys']for b in blocks)==78052
 yearly=dict(status='FIXED_REMAINING62_ORIGINAL_BLOCKS_NOT_AUTORUN',native=109467,year=2024,targets=pin(OLD/'TARGETS.json'),full_days=252,full_keys=79632,adopted_block248=pin(G/'ROOT_BLOCK248_COMPOSITE_FULL1264_ACCEPTANCE_V1.json'),adopted_Jan2_finite=pin(G/'ROOT_FINITE188_109467_20240102_ACCEPTANCE_V1.json'),adopted_Jan2_recursive=pin(G/'ROOT_RECURSIVE77_109467_20240102_ACCEPTANCE_V1.json'),already_accepted_days=sorted(known),remaining_blocks=blocks,remaining_new_days=247,remaining_finite_keys=51623,remaining_recursive_keys=26429,remaining_keys=78052,pilot=dict(day='2024-01-03',finite_sources=188,keys=209,original_SMA_samples=1,writes_day_checkpoint_only=True),capacity_pilot_required_before_queue=True,year_queue_started=False,annual_QA_started=False,formal_credit=0)
 save(H/'REMAINING62_BLOCKS.json',yearly)
 # Metadata evidence for pending pilot; no known output path/acceptance for Jan3.
 absent=[G/'technical_finite_date_queue_v1/days/2024-01-03',G/'technical_finite_remaining_queue_v1/days/2024-01-03',OLD/'runs/109467/109467/block_000/COMMIT.json',H/'GROUP_RESULT.json'];assert all(not p.exists()for p in absent)
 save(H/'PENDING_DATE_EVIDENCE.json',dict(day='2024-01-03',paths_absent=[str(p)for p in absent],root_adopted_days=sorted(known),original_GOLD_before_production=True,formula_calls=0))
 for path in H.glob('*.py'):compile(path.read_text(),str(path),'exec')
 sys.path.insert(0,str(H));from binding import bound
 ns,proof=bound();save(H/'PRIVATE_BINDING_PROOF.json',proof)
 assert proof['original_NativePrefix_QLIB_and_core_code_not_modified']and all(x['reverse_ast_exact']and x['original_math_calls_equal']for x in proof['functions'].values())
 save(H/'CODE_RELEASE.json',dict(pins=[pin(path)for path in sorted(H.glob('*.py'))]))
 for ref in plan['source_pins']:assert pin(Path(ref['path']))==ref
 assert not(H/'ROOT_COMPUTE_SELECTION.json').exists()and not(H/'GROUP_RESULT.json').exists()
 print(json.dumps(dict(status='FULL_FINITE188_JAN3_AND_REMAINING62_METADATA_CLOSURE_PASS',sources=188,components=209,original_samples=1,remaining_blocks=62,pending_days=247,factor_calls=0)))
