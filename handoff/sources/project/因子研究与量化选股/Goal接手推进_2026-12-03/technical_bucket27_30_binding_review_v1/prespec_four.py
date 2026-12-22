"""Reuse exact inventory selector on existing merged metadata; no quote values."""
from pathlib import Path
import json,hashlib,importlib.util,gzip,csv,io
from datetime import datetime
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;INV=GOAL/'technical_remaining_buckets_scope_v1'
def pin(p):
 raw=Path(p).read_bytes();return dict(path=str(Path(p).resolve()),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def checked(r):assert Path(r['path']).suffix!='.parquet'and pin(r['path'])==r;return Path(r['path'])
def main():
 spec=importlib.util.spec_from_file_location('_original_metadata_inventory_selector',INV/'inventory.py');mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
 cache=json.loads((GOAL/'other6_special_overlay_input_v1/CACHE64_SPECIAL_MERGED.json').read_text());records=[]
 for bucket in[27,30]:
  c=next(r for r in cache['records']if r['bucket']==bucket);index=json.loads(checked(c['native_index']).read_text())
  for year in['2024','2025']:
   scope=json.loads((INV/f'bucket_{bucket}/{year}/SCOPE.json').read_text());qi=json.loads(checked(scope['qualification_index']).read_text());days=[r['observation_session']for r in qi['appointments']]
   with np.load(io.BytesIO(checked(scope['qualification_array']).read_bytes()),allow_pickle=False)as z:
    targets={int(n):[days[i]for i in np.flatnonzero(z['state'][:,j]==1)]for j,n in enumerate(z['native'])if int(n)%64==bucket and (z['state'][:,j]==1).any()}
   with gzip.open(checked(scope['calendar']),'rt')as f:cal=list(csv.DictReader(f))
   clocks={r['session_date']:datetime.fromisoformat(s['close'])for r,s in zip(cal,cal[1:])if '1997-12-31'<=r['session_date']<=year+'-12-31'}
   ns=mod.selectors(year);first=ns['metadata_boundaries'](index,targets);coords,missing=ns['sample_selection'](days,targets,first,index['observations'],clocks)
   path=HERE/f'PRESPECIFIED_NS2_{bucket}_{year}.json'
   d=dict(status='NAMESPACE2_METADATA_SAMPLE_CANDIDATE_BEFORE_QUOTES_NOT_ADOPTED_NOT_NUMERIC_EXPECTED',bucket=bucket,year=year,selection_inventory=pin(INV/'inventory.py'),selector_source=pin(GOAL.parent/'本地自动流水线_2026-12-03/validation/price265_2010_44/plan.py'),scope=pin(INV/f'bucket_{bucket}/{year}/SCOPE.json'),input_index=c['native_index'],samples=coords,sample_coordinates=len(coords),sample_cases=4*len(coords),genuine_no_history_pairs=len(missing),quote_body_reads=0,formula_calls=0,formal_credit=0)
   with path.open('x')as f:json.dump(d,f,ensure_ascii=False,indent=2)
   records.append(dict(bucket=bucket,year=year,pin=pin(path),coordinates=len(coords),cases=4*len(coords)))
 with (HERE/'FOUR_SAMPLE_SUMMARY.json').open('x')as f:json.dump(dict(records=records,status='PRESPECIFIED_USING_ORIGINAL_INVENTORY_METHOD_NOT_RUNTIME_ACCEPTANCE',quote_body_reads=0),f,ensure_ascii=False,indent=2)
 print(json.dumps(records,ensure_ascii=False))
if __name__=='__main__':main()
