"""Exercise original frame readers for both carriers on every complete annual scope."""
from pathlib import Path
import json,sys,resource
import mixed_reader as mixed
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'));import annual
from controls import bound,WAVE,A97

def main():
 policy=bound(mixed.pin(PIPE/'month61_execution_E_v1/remaining_execution_scope.json'))
 wave=annual.module('_overlay_probe_wave',WAVE/'wave_run.py',policy['code']['wave']);_,adapter,_=wave.components();axis,runner=adapter.common();results=[]
 for bucket in [27,30]:
  source=bound(mixed.pin(A97/f'bucket_{bucket:02d}.json'));binding=source['base_input_manifest']
  for year in [2024,2025]:
   plan=axis.formal_plan(bucket,year,axis.authority());scope=plan['exact_scope'];rx=runner.Inputs();rx.register({runner.A73/'prepare_bucket.py':runner.PREPARE_SHA});_,c,p,_,_,schema=runner.frozen_context(rx);allowed=set()
   cache,index,_,_=mixed.open_cache(runner,rx,c,p,schema,binding,scope,allowed)
   try:
    geometry=json.loads(rx.member(runner.A71,'pilot_v1/format_contract.json'));namespace=runner.prepared_namespace(scope,index,geometry)
    assert namespace['overlay_ids']==[641563 if bucket==27 else 641950] and geometry['carrier_ranges']['2']==[[0,1234]]
    ends=runner.native_endpoints(scope);base_native=next(n for n in sorted(ends) if n not in {641563,641950} and str(n) in cache.base.index['observations']);special=namespace['overlay_ids'][0];probes=[]
    for native in sorted(ends):
     table=cache.native(native,ends[native]);assert table.schema.equals(p.SCHEMA,check_metadata=True)
     assert len(table)>0 or native in cache.base.complete['natives_without_observations']
     rows=table.select(['native_security_id','date','source_namespace_id','carrier_row_group','carrier_row_offset','carrier_physical_ordinal']).to_pylist();
     for row in rows:
      ranges=geometry['carrier_ranges'][str(row['source_namespace_id'])];start,size=ranges[row['carrier_row_group']]
      assert 0<=row['carrier_row_offset']<size and row['carrier_physical_ordinal']==start+row['carrier_row_offset'],'EXACT_ORIGINAL_CARRIER_RANGE'
     assert all(r['native_security_id']==native and r['date'].isoformat()<=ends[native] and r['source_namespace_id']==(2 if native==special else 1) for r in rows)
     probes.append(dict(native=native,rows=len(table),namespace=2 if native==special else 1,endpoint=ends[native]))
    for n,cap in [(641785,ends[special]),(special,'2026-01-01')]:
     try:cache.native(n,cap)
     except ValueError as error:assert 'EXACT_MIXED_NATIVE_AND_ENDPOINT' in str(error)
     else:raise AssertionError('OUT_OF_SCOPE_READ_ACCEPTED')
    results.append(dict(bucket=bucket,year=year,negative_scope_cases=2,probes=probes,encoded_plus_arrow=cache.cache_decode_bytes+cache.encoded_bytes,budget=runner.CAP['encoded_plus_arrow'],physical_events=len(cache.cache_physical_events),exact_allowed_files=len(allowed)))
   finally:cache.close()
 assert len(results)==4 and resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<2**30
 report=dict(status='ALL4_ANNUAL_ALL_NATIVE_INPUT_READBACK_PASSED_NOT_FORMULA_OR_ORACLE_ACCEPTANCE',results=results,reader=mixed.pin(HERE/'mixed_reader.py'),probe=mixed.pin(Path(__file__)),factor_values_computed=0,raw_source_opens=0,full_annual_reader_coverage=True,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,effects=False)
 (HERE/'MIXED_READER_FULL_INPUT_READBACK_v2.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(status=report['status'],annuals=[dict(bucket=r['bucket'],year=r['year'],natives=len(r['probes']),input_rows=sum(x['rows'] for x in r['probes']),encoded_plus_arrow=r['encoded_plus_arrow']) for r in results],peak_rss_bytes=report['peak_rss_bytes'],factor_values_computed=0),ensure_ascii=False))
if __name__=='__main__':main()
