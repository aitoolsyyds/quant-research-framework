"""Compose unchanged per-carrier readers with explicit roots, schemas and one shared budget."""
from pathlib import Path
import json,hashlib,copy
HERE=Path(__file__).resolve().parent

def pin(path):
 raw=path.read_bytes();return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def overlay_controls(bucket):
 ready_path=HERE/'PREPARED_OVERLAY_READY_v2.json';ready=json.loads(ready_path.read_bytes())
 assert ready['status']=='NATIVE_PURE_OVERLAY_INPUT_PREPARED_AND_ALL_VALUES_READ_BACK_NOT_PRODUCTION_ADOPTION'
 selected=[part for part in ready['parts'] if part['native']%64==bucket];assert len(selected)==1
 groups=[];observed={}
 for part in selected:
  ref=part['facts'];assert pin(Path(ref['path']))==ref and Path(ref['path']).parent==HERE/'prepared_overlay'
  groups.append(dict(facts=ref,rows=part['rows']))
  observed[str(part['native'])]=dict(observations=part['rows'],windows=[dict(path=ref['path'],part_sha256=ref['sha256'],cache_row_group=0,rows=part['rows'],day_start=part['day_start'],day_end=part['day_end'],hash=part['hash'])])
 run='EXACT_A68_NATIVE_PURE_OVERLAY_V1'
 complete=dict(run_id=run,source_groups=groups,natives_without_observations=[])
 index=dict(run_id=run,accepted_range=['1997-12-31','2025-12-31'],observations=observed,source_carriers=ready['source_carriers'])
 return complete,index,HERE/'prepared_overlay',pin(ready_path)

def split_scope(scope):
 ordinary=copy.deepcopy(scope);overlay=copy.deepcopy(scope)
 for part,wanted in [(ordinary,False),(overlay,True)]:
  part['native_ids']=[n for n in scope['native_ids'] if (n in {641563,641950})==wanted]
  part['membership']={m:[n for n in ids if (n in {641563,641950})==wanted] for m,ids in scope['membership'].items()}
 return ordinary,overlay

class MixedCache:
 def __init__(self,runner,base,overlay,index,endpoints):
  self.runner=runner;self.base=base;self.overlay=overlay;self.index=index;self.p=base.p;self.endpoints=endpoints
 @property
 def meters(self):return self.base.meters+self.overlay.meters
 @property
 def cache_decode_bytes(self):return self.base.cache_decode_bytes+self.overlay.cache_decode_bytes
 @property
 def encoded_bytes(self):return self.base.encoded_bytes+self.overlay.encoded_bytes
 @property
 def cache_physical_events(self):return self.base.cache_physical_events+self.overlay.cache_physical_events
 @property
 def rows_read(self):return self.base.rows_read+self.overlay.rows_read
 def native(self,n,cap):
  self.runner.need(n in self.endpoints and cap<=self.endpoints[n], 'EXACT_MIXED_NATIVE_AND_ENDPOINT')
  table=(self.overlay if n in {641563,641950} else self.base).native(n,cap)
  self.runner.need(self.cache_decode_bytes+self.encoded_bytes<=self.runner.CAP['encoded_plus_arrow'],'MIXED_SHARED_ENCODED_AND_ARROW_CAP')
  return table
 def close(self):
  try:self.base.close()
  finally:self.overlay.close()

def open_cache(runner,rx,c,p,schema,binding,scope,prepared_paths):
 assert scope['bucket'] in {27,30} and scope['year'] in {2024,2025}
 ordinary_scope,overlay_scope=split_scope(scope)
 # The original D74 validation runs on precisely its own ordinary securities.
 complete,index,root,storage=runner.prepared_metadata(rx,binding,ordinary_scope,p.SCHEMA,schema,prepared_paths)
 extra,side,side_root,ref=overlay_controls(scope['bucket'])
 runner.require_prepared_scope(overlay_scope,extra,side,side_root,prepared_paths)
 combined=copy.deepcopy(index);assert not set(combined['observations'])&set(side['observations'])
 combined['observations'].update(side['observations']);combined['source_carriers'].update(side['source_carriers'])
 combined['natives_without_observations']=[n for n in index['natives_without_observations'] if str(n) not in side['observations']]
 assert not set(map(str,combined['natives_without_observations'])) & set(combined['observations'])
 conversion=json.loads((HERE/'CANDIDATE_INPUT_READBACK.json').read_bytes())['conversion'];contract=json.loads(Path(conversion['path']).read_bytes());assert pin(Path(conversion['path']))==conversion
 mapping=contract['carrier_namespace']['2']['mappings']
 combined['overlay']=dict(tickers={n:v['source_ticker'] for n,v in mapping.items()},separation={n:v['ordinary_observation_start'] for n,v in mapping.items()})
 base=runner.PreparedCache(rx,c,p,storage,complete,index,root)
 try:overlay=runner.PreparedCache(rx,c,p,p.SCHEMA,extra,side,side_root)
 except BaseException:base.close();raise
 return MixedCache(runner,base,overlay,combined,runner.native_endpoints(scope)),combined,complete,ref
