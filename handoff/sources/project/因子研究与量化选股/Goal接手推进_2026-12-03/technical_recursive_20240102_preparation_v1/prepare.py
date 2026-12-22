"""Metadata/pins/AST only; never call context/runtime/API/evaluate/source sink."""
from pathlib import Path
import json,hashlib,ast,sys,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';S=G/'technical_recursive_source_sink_candidate_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(p,v):
 with p.open('x')as f:json.dump(v,f,indent=2)
 return pin(p)
if __name__=='__main__':
 original=G/'technical_finite_first8_preparation_v1';first=json.loads((original/'PLAN.json').read_text());req=json.loads((OLD/'requests/109467.json').read_text());catalog=json.loads(Path(req['component_catalog']['path']).read_text());routes=json.loads(Path(first['route_plan']['path']).read_text());ids=[s['source_id']for s in catalog['sources']];sources=[s for s in ids if routes['records'][s]['group']=='S03'];assert len(sources)==77;components=sum(len(s['components'])for s in catalog['sources']if s['source_id']in sources);assert components==107
 gold=json.loads((OLD/'EXPECTED_READY.json').read_text());cases=[r for r in gold['expected_rows']+gold['stc_expected_rows']if r['key'][0]=='2024-01-02'and r['key'][1]=='SHARADAR:109467'and r['key'][2]in sources];assert len(cases)==3 and {r['key'][2]for r in cases}=={'TALIB::EMA','TALIB::RSI','TALIB::STC'}
 cached=Path(first['cached_native']);window=pin(cached/'coordinate_window.parquet');refs={r['path']:r for r in first['source_pins']}
 paths=[original/'recover.py',original/'PLAN.json',original/'CODE_RELEASE.json',original/'GROUP_RESULT.json',S/'adapter.py',S/'sink.py',S/'observer.py',S/'RELEASE.json',G/'ROOT_RECURSIVE_SOURCE_SINK_EXISTING107_ACCEPTANCE_V1.json',G/'technical_source_group_storage_v1/recover.py',G/'technical_daily_compact_assembly_candidate_v4/bounded_reader.py',G/'fiscal_partial_recovery/supervise.py',OLD/'EXPECTED_READY.json',OLD/'PRESPECIFIED_READY.json',OLD/'requests/109467.json']
 for path in paths:r=pin(path);refs[r['path']]=r
 refs[window['path']]=window
 for path in (cached/'source_frame').iterdir():
  if path.is_file():r=pin(path);refs[r['path']]=r
 plan=dict(status='FULL77_JAN2_RECURSIVE_ENTRY_METADATA_PREPARED_NO_COMPUTE',native=109467,day='2024-01-02',sources=sources,component_keys=107,request=pin(OLD/'requests/109467.json'),window=window,original_gold_keys=sorted(r['key']for r in cases),original_gold_projection=[{k:r.get(k)for k in ['key','state','prefix_bars','seed_date']}for r in cases],original_tolerance=gold['tolerance'],source_pins=list(refs.values()),rss_cap=1<<30,threads=2,output_cap=req['output_cap'],disk_reserve=req['disk_reserve'],whole_reader_limit=128<<20,whole_reader_is_aggregate_not_per_source=True,max_sources=77,max_component_keys=107,finite_first8_not_recomputed=True,adopted_20241231_not_recomputed=True,recursive_production_authorized_here=False,full265_complete=False)
 assert req['rss_cap']==1<<30 and req['chunk_days']==req['endpoint_block']==4
 save(H/'PLAN.json',plan)
 for path in H.glob('*.py'):compile(path.read_text(),str(path),'exec')
 # Compile real original C131 into the sink adapter, but never invoke it.
 sys.path.insert(0,str(S));from adapter import bind
 path=G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术77原生起点出处绑定修复_v131/adapter.py';node=next(n for n in ast.parse(path.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='run');ns={};exec(compile(ast.Module(body=[node],type_ignores=[]),str(path),'exec'),ns);candidate=bind(ns['run'],lambda *a:None)
 # Verify the exact annual scope/pool/require_scope call ASTs occur in the deferred entry.
 tree=ast.parse((H/'recover.py').read_text());calls={name:[ast.unparse(n)for n in ast.walk(tree)if isinstance(n,ast.Call)and ast.unparse(n.func)==name]for name in ['annual.MATCH.candidate.endpoint_scope','annual.MATCH.candidate.using_reuse','pool.require_scope']};assert [len(calls[n])for n in calls]==[2,1,1]
 result=dict(status='METADATA_AND_REAL_C131_SINK_AST_FULL77_ORIGINAL3_AND_ANNUAL_POOL_PROTOCOL_PREPARED_NOT_EXECUTED',sources=77,keys=107,original_samples=3,original_gold_keys=plan['original_gold_keys'],ast_proof=candidate._source_sink_proof,pool_calls=calls,api_runtime_calls=0,source_sink_calls=0,recursive_evaluate_calls=0,factor_calls=0)
 save(H/'PREPARED.json',result);save(H/'CODE_RELEASE.json',dict(pins=[pin(path)for path in sorted(H.glob('*.py'))]))
 for ref in plan['source_pins']:assert pin(Path(ref['path']))==ref
 assert not(H/'ROOT_COMPUTE_SELECTION.json').exists()and not(H/'native').exists()and not(H/'output').exists()
 print(json.dumps(dict(status=result['status'],sources=77,keys=107,samples=3,factor_calls=0)))
