"""Metadata/cheap cache protocol fixtures only; no original numerical operators."""
from pathlib import Path
import json,hashlib,ast,importlib.util,sys
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,v):
 with p.open('x')as f:json.dump(v,f,indent=2)
 return pin(p)
if __name__=='__main__':
 original=G/'technical_finite_first8_preparation_v1';first=json.loads((original/'PLAN.json').read_text());req=json.loads((OLD/'requests/109467.json').read_text());catalog=json.loads(Path(req['component_catalog']['path']).read_text());routes=json.loads(Path(first['route_plan']['path']).read_text());sources=[s['source_id']for s in catalog['sources']if routes['records'][s['source_id']]['group']=='S03'];assert len(sources)==77 and sum(len(s['components'])for s in catalog['sources']if s['source_id']in sources)==107
 target=json.loads((OLD/'TARGETS.json').read_text());block=target['targets']['109467'][248:252];adopted={'2024-12-31','2024-01-02'};days=[d for d in reversed(block)if d not in adopted];assert days==['2024-12-30','2024-12-27','2024-12-26']
 gold=json.loads((OLD/'EXPECTED_READY.json').read_text());cases=[r for r in gold['expected_rows']+gold['stc_expected_rows']if r['key'][0]in days and r['key'][1]=='SHARADAR:109467'and r['key'][2]in sources];assert cases==[]
 refs={r['path']:r for r in first['source_pins']};paths=[original/'recover.py',original/'PLAN.json',original/'CODE_RELEASE.json',G/'ROOT_RECURSIVE77_109467_20240102_ACCEPTANCE_V1.json',G/'ROOT_TECHNICAL_109467_20241231_PARTIAL_DAY_ACCEPTANCE_V1.json',G/'technical_recursive_source_sink_candidate_v1/adapter.py',G/'technical_recursive_source_sink_candidate_v1/sink.py',G/'technical_recursive_source_sink_candidate_v1/observer.py',G/'technical_recursive_source_sink_candidate_v1/RELEASE.json',G/'technical_source_group_storage_v1/recover.py',G/'technical_daily_compact_assembly_candidate_v4/bounded_reader.py',G/'fiscal_partial_recovery/supervise.py',OLD/'TARGETS.json',OLD/'EXPECTED_READY.json'];contribution={}
 root_integrity=json.loads((G/'ROOT_FAILED_FIRSTDAY_SPOOL_STREAM_READBACK_V1.json').read_text());contribution[root_integrity['source']['path']]=root_integrity['source']
 for day in days:
  acceptance=G/f"ROOT_FINITE188_109467_{day.replace('-','')}_ACCEPTANCE_V1.json";paths.append(acceptance);a=json.loads(acceptance.read_text());assert a['accepted_keys']==209 and a['original_numeric_samples']==0
  for group in a['groups']:
   for k in ['wire','result','launch','exit']:refs[group[k]['path']]=group[k]
   contribution[group['wire']['path']]=group['wire']
 for path in paths:r=pin(path);refs[r['path']]=r
 window=pin(Path(first['cached_native'])/'coordinate_window.parquet');refs[window['path']]=window
 plan=dict(status='BLOCK248_THREE_DATES_FULL77_SAME_POOL_TWO_PHASES_METADATA_ONLY',native=109467,block_offset=248,original_block_dates=block,days=days,adopted_days_skipped=sorted(adopted),sources=sources,keys=321,original_numeric_samples=0,original_gold_keys=[],source_pins=list(refs.values()),targets=pin(OLD/'TARGETS.json'),window=window,rss_cap=1<<30,threads=2,output_cap=req['output_cap'],disk_reserve=req['disk_reserve'],contributing_output_payloads=list(contribution.values()),aggregate_reader_limit=128<<20,phase_separation=['compute_canonical_sink_only','storage_cold_Book_Reader_QA_metadata_only'],full_block_aggregate_checked=False,next_full_block_required=dict(recursive_three_dates=321,adopted_finite_three_dates=627,adopted_Dec31=316,union=1264),capacity_risk='Jan2 actual peak1044529152B margin29212672B; longer6793 prefix vs6543 and three-date cache/pool residency still unverified; budget unchanged',compute_authorized=False)
 assert req['chunk_days']==req['endpoint_block']==4 and req['rss_cap']==1<<30 and req['output_cap']==268435456
 save(H/'PLAN.json',plan)
 # Use the frozen Reuse.get with tiny fake build results, never ht/stc/rsi kernels.
 path=G.parent/'本地自动流水线_2026-12-03/technical_adapter/incremental_recursive_candidate_v2/candidate.py';sp=importlib.util.spec_from_file_location('_fixture_original_reuse_metadata',path);m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m);scope=m.Scope(109467,1,'REAL','fixture','fixture','close','PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE');pool=m.Reuse(None,None,scope);built=[]
 def build():built.append(1);return dict(fixture=True)
 a=pool.get(('ht','fixture'),[1.,2.,3.],build);b=pool.get(('ht','fixture'),[1.,2.],build);assert a is b and len(built)==1 and pool.counts['ht_hits']==1
 reverse=m.Reuse(None,None,scope);reverse.get(('stc','fixture'),[1.,2.],build);reverse.get(('stc','fixture'),[1.,2.,3.],build);assert reverse.counts['stc_builds']==2
 windowbytes=10;events=[dict(full_expanded_arrow_bytes=20),dict(full_expanded_arrow_bytes=30)];assert windowbytes+sum(e['full_expanded_arrow_bytes']-windowbytes for e in events)==40;assert (64<<20)+(64<<20)+(1<<20)>128<<20
 for path in H.glob('*.py'):compile(path.read_text(),str(path),'exec')
 tree=ast.parse((H/'recover.py').read_text());callnames=[ast.unparse(n.func)for n in ast.walk(tree)if isinstance(n,ast.Call)];assert callnames.count('annual.MATCH.candidate.using_reuse')==1 and callnames.count('pool.require_scope')==1 and callnames.count('annual.MATCH.candidate.endpoint_scope')==2
 result=dict(status='METADATA_AND_CHEAP_ORIGINAL_REUSE_PREFIX_PROTOCOL_FIXTURES_PASSED_NOT_NUMERICAL',days=days,sources=77,keys=321,original_samples=0,longer_then_shorter_fake_builds=1,ascending_fake_builds=2,window_once_arithmetic_checked=True,compute_and_storage_separate=True,real_operator_calls=0,factor_calls=0)
 save(H/'PREPARED.json',result);save(H/'CODE_RELEASE.json',dict(pins=[pin(path)for path in sorted(H.glob('*.py'))]))
 for ref in plan['source_pins']+plan['contributing_output_payloads']:assert pin(Path(ref['path']))==ref
 assert not(H/'ROOT_SELECTION.json').exists()and not(H/'native').exists()and not(H/'canonical').exists()and not(H/'stored').exists();print(json.dumps(result))
