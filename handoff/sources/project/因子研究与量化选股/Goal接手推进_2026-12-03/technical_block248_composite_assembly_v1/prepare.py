"""Static/metadata only; no read of pending recursive results, no merge or encode."""
from pathlib import Path
import json,hashlib,ast,sys
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1'
def pin(path):
 b=path.read_bytes();return dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(path,value):
 with path.open('x')as f:json.dump(value,f,indent=2)
 return pin(path)
if __name__=='__main__':
 target=json.loads((OLD/'TARGETS.json').read_text());dates=target['targets']['109467'][248:252];assert dates==['2024-12-26','2024-12-27','2024-12-30','2024-12-31'];req=json.loads((OLD/'requests/109467.json').read_text());catalog=json.loads(Path(req['component_catalog']['path']).read_text());pairs={(r['source_id'],c)for r in catalog['sources']for c in r['components']};assert len(pairs)==316
 original=json.loads((G/'technical_failed_spool_original4_qa_v1/PLAN.json').read_text());refs={r['path']:r for r in original['pins']};root=json.loads((G/'ROOT_FAILED_FIRSTDAY_SPOOL_STREAM_READBACK_V1.json').read_text());inputs={'2024-12-31':[dict(ref=root['source'],gzip=True,kind='accepted_full_day')]};contributing={root['source']['path']:root['source']};expected_files={'2024-12-31':1}
 for day in dates[:3]:
  path=G/f"ROOT_FINITE188_109467_{day.replace('-','')}_ACCEPTANCE_V1.json";a=json.loads(path.read_text());assert a['accepted_keys']==209;inputs[day]=[];metadata_keys=set()
  for item in a['groups']:
   for name in ['wire','result','launch','exit']:refs[item[name]['path']]=item[name]
   inputs[day].append(dict(ref=item['wire'],gzip=False,kind='accepted_finite'));contributing[item['wire']['path']]=item['wire'];metadata_keys.update(tuple(x)for x in item['item']['component_pairs'])
  recpairs={(r['source_id'],c)for r in catalog['sources']if r['group']not in ['S01','S02']for c in r['components']};assert len(metadata_keys)==209 and len(recpairs)==107 and metadata_keys.isdisjoint(recpairs)and metadata_keys|recpairs==pairs
  expected_files[day]=len(inputs[day])+77;refs[str(path)]=pin(path)
 source_scope=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1/runs/109467/SCOPE.json';window=G/'technical_27_2024_firstblock_execution_v3/runs/109467/109467/coordinate_window.parquet'
 paths=[G/'ROOT_TECHNICAL_109467_20241231_PARTIAL_DAY_ACCEPTANCE_V1.json',G/'technical_failed_spool_original4_qa_v1/QA_RESULT.json',G/'technical_failed_spool_original4_qa_v1/RELEASE.json',G/'technical_recursive_block248_three_dates_v1/RELEASE.json',G/'technical_recursive_block248_phase_handoff_v1/RELEASE.json',G/'technical_annual_publication_bridge_fix_v2/recover.py',G/'ROOT_ACTUAL_ANNUAL_PUBLICATION_FIXTURE_ACCEPTANCE_V1.json',G/'technical_daily_tail_delete_fix_v1/patch.py',G/'technical_daily_tail_delete_fix_v1/RELEASE.json',G/'technical_daily_compact_assembly_candidate_v4/adapter.py',G/'technical_daily_compact_assembly_candidate_v4/assembly.py',G/'technical_daily_compact_assembly_candidate_v4/bounded_reader.py',G/'fiscal_partial_recovery/supervise.py',OLD/'TARGETS.json',OLD/'EXPECTED_READY.json',source_scope,window]
 for path in paths:r=pin(path);refs[r['path']]=r
 plan=dict(status='ISOLATED_COMPOSITE_BLOCK248_METADATA_PREPARED_WAIT_RECURSIVE321_ACTUAL0_AND_ROOT_ADOPTION',native=109467,offset=248,dates=dates,keys=1264,accepted_day_inputs=inputs,expected_input_files=expected_files,source_pins=list(refs.values()),contributing_payloads=list(contributing.values()),targets=pin(OLD/'TARGETS.json'),original_scope=pin(source_scope),window=pin(window),gold=pin(OLD/'EXPECTED_READY.json'),sample_keys=original['samples'],original_failure=pin(G/'technical_27_2024_firstblock_execution_v2/native/tech265.27.2024.109467.dailycompact.firstblock/compute.exit.json'),recursive321_future_acceptance_not_read=True,output_cap=256<<20,whole_block_reader_limit=128<<20,rss_cap=1<<30,threads=2,original_annual_producer0=False,annual_independent_validation_started=False)
 assert len(plan['sample_keys'])==4 and all(x[0]=='2024-12-31'for x in plan['sample_keys']);save(H/'PLAN.json',plan)
 for path in H.glob('*.py'):compile(path.read_text(),str(path),'exec')
 sys.path.insert(0,str(H));from bridge import branches,IteratorDays,CompactDays
 annual=G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py';tail,resume,guard,proof,tree=branches(annual);assert IteratorDays.finish is CompactDays.finish and IteratorDays.cleanup_published is CompactDays.cleanup_published;assert proof['reverse_ast_exact']and tail and resume
 result=dict(status='COMPOSITE1264_METADATA_UNION_ORIGINAL_GENERATED_PUBLISH_RESUME_AST_CLOSURE_ONLY',finite=627,recursive_pending=321,adopted_day=316,union=1264,original_samples=4,tail_proof=proof,finish_cleanup_original_code=True,original_publish_tail_statements=len(tail),original_resume_statements=len(resume),assembly_calls=0,encode_calls=0,qa_calls=0,factor_calls=0)
 save(H/'PREPARED.json',result);save(H/'CODE_RELEASE.json',dict(pins=[pin(path)for path in sorted(H.glob('*.py'))]))
 for ref in plan['source_pins']:assert pin(Path(ref['path']))==ref
 assert not(H/'ROOT_COMPOSITE_SELECTION.json').exists()and not(H/'native').exists()and not(H/'isolated').exists();print(json.dumps(result))
