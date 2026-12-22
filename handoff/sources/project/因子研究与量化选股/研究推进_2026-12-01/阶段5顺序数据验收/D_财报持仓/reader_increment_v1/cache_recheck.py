"""Recheck current reader bytes on verified actual423-row cache, no second source query."""
import json,hashlib
import pandas as pd
from reader import P,BASE,NativeFinancialReader

def main():
 requests=json.loads((P/'actual_requests.json').read_text());original=json.loads((P/'actual_reader_output.json').read_text());cache=pd.read_parquet(P/'actual_projection.parquet');reader=NativeFinancialReader(source_frame=cache)
 # This is test-only source_frame injection, explicitly not a fresh parquet read.
 current=reader.read(requests);checks=[]
 for a,b in zip(original['results'],current['results']):
  # Fixture injection skips the source coverage index; an absent direct class is
  # still isolated, with no invented bridge or financial values.
  def signature(r):return [(x['security_id'],x['field'],x['reportperiod'],x['fiscalperiod'],x['filing_date'],x['available_at'],x['status'],x['value'])for x in r['records']]
  ok=a['request_id']==b['request_id'] and a['status']==b['status'] and signature(a)==signature(b)
  checks.append({'request_id':a['request_id'],'pass':ok,'original_reason':a['reason'],'cache_reason':b['reason'],'record_signatures_identical':signature(a)==signature(b)})
 smoke=NativeFinancialReader().query_plan(requests)
 result={'status':'PASS'if all(x['pass']for x in checks)else'ISSUES','count':len(checks),'checks':checks,'actual_cache':{'path':str(P/'actual_projection.parquet'),'sha256':hashlib.sha256((P/'actual_projection.parquet').read_bytes()).hexdigest(),'rows':len(cache),'origin':'actual_reader_output.json single real filtered source query; no invented values'},'current_reader_sha256':hashlib.sha256((P/'reader.py').read_bytes()).hexdigest(),'test_input_mode':'explicit in-memory real cache injection; injected source_ref is marked ARTIFICIAL_FIXTURE by generic test path and is not claimed as a new physical source ref; compare physical refs in original actual output','current_production_constructor_and_plan':'PASS metadata/kernel dependency hashes, source size/mtime/footer binding and query plan; no source query','query_plan_unchanged':smoke['projected_columns']==original['query_receipt']['projected_columns'],'no_second_source_scan':True}
 (P/'cache_recheck.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':result['status'],'cases':len(checks),'cached_rows':len(cache)}));assert result['status']=='PASS'
if __name__=='__main__':main()
