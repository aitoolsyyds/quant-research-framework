from pathlib import Path
from datetime import datetime,timezone
from collections import Counter
import json,hashlib,time,os
C=Path(__file__).resolve().parent
B=C.parent.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
D=B/'D_其余63桶价量共享缓存准备_v74';H=B/'D_余60桶共享价量实际准备_v78'
readbytes=0

def readpin(e,base=None):
 global readbytes
 p=Path(e['path']);p=p if p.is_absolute() else base/p
 raw=p.read_bytes();readbytes+=len(raw)
 assert len(raw)==e['bytes'] and hashlib.sha256(raw).hexdigest()==e['sha256'],str(p)
 return json.loads(raw) if p.suffix=='.json' else raw

t0=time.monotonic();m=json.loads((H/'delivery_manifest.json').read_text())
assert hashlib.sha256((H/'delivery_manifest.json').read_bytes()).hexdigest()=='0e6cf91872760df39120e52e1bc95322eb65cd2a3e43cc85311cc02636739571'
for name in ['preflight','original_path_incompatibility','readback']:readpin(m[name],H)
for e in m['code']:readpin(e,H)
for e in m['native_evidence']:readpin(e,H)
plan=json.loads((D/'market_plan.json').read_text());d62=readpin(plan['d62_readset']);parts={p['pin']['bucket']:p for p in d62['physical_parts']}
rb=readpin(m['readback']);assert not rb['missing_or_failed'] and not rb['completed_input_issues']
rows=body=footer=frames=partschecked=0;results=[]
for pin in m['completed_cache_manifests']:
 man=readpin(pin);n=man['bucket'];v=plan['buckets'][str(n)];src=parts[n];comp=readpin(man['input_complete']);cache=Path(pin['path']).parent
 assert n not in [0,8,35,44] and man['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1'
 assert not comp['strict_PIT_claim'] and not comp['consumer_certified'] and comp['formula_calls']==0 and not comp['native_coverage_unresolved']
 controls={Path(e['path']).name:readpin(e) for e in comp['controls']};led=controls['source_read_ledger.json'];u=controls['input_contract.json'];actual=rb['per_bucket'][str(n)]
 assert u['base_only'] and u['actual_available_at'] is None and not u['overlay_namespace_2_used']
 assert led['original_vendor_archive_opens']==led['legacy_B5_or_overlay_opens']==led['formula_calls']==0
 s=led['source'];assert s['opens']==1 and s['body_bytes']==v['body_bytes']==actual['source_body_bytes'] and s['footer_bytes']==v['footer_bytes']==actual['source_footer_bytes']
 want=Counter((lo,hi-lo) for g in src['groups'] for lo,hi,un in g['chunks'].values());got=Counter((e['offset'],e['bytes']) for e in s['events'] if e['phase']=='body');assert want==got
 assert actual['native']['exit']==0 and comp['pid']==actual['native']['pid']
 count=nframes=0
 for g in comp['source_groups']:
  com=readpin(g['commit']);p=Path(g['facts']['path']);assert p.stat().st_size==g['facts']['bytes'] and p.parent==cache/'parts'
  assert g['facts']==com['facts'] and g['rows']==com['rows'] and sum(r['rows'] for r in com['records'].values())==g['rows']
  assert all(int(ns)%64==n for ns in com['records']);assert len({r['cache_row_group'] for r in com['records'].values()})==len(com['records'])
  count+=g['rows'];nframes+=len(com['records']);partschecked+=1
 assert count==comp['observations']==man['prepared_observation_rows']==actual['retained']
 assert nframes==actual['prepared_frames']
 rows+=count;body+=s['body_bytes'];footer+=s['footer_bytes'];frames+=nframes
 results.append({'bucket':n,'rows':count,'frames':nframes,'pid':comp['pid'],'native_exit':0,'cache_manifest':pin})
assert len(results)==60 and len({r['bucket'] for r in results})==60
assert rows==rb['new_prepared_rows']==41350173 and body==1452639076 and footer==1313538 and frames==218036
r={'at':datetime.now(timezone.utc).isoformat(),'status':'PASS_D78_ALL60_NATIVE_SCOPE_AND_LINKED_METADATA_ONLY','buckets':60,'rows':rows,'frames':frames,'source_body_scope_bytes':body,'source_footer_scope_bytes':footer,'commits_checked':partschecked,'metadata_bytes_read':readbytes,'root_original_source_reads':0,'root_cache_body_reads':0,'cache_body_hashes_rechecked':False,'schema_and_value_QA_all60':False,'representative_D77_C89_QA_pending':True,'formula_consumer_integration_accepted':False,'scope_limit':'same fixed producer64bucketcache preparation metadata, not fullmarket or strictPIT or effects','elapsed_seconds':time.monotonic()-t0,'pid':os.getpid(),'per_bucket':results}
p=C/'D78余60桶原生范围与元数据中控独立验收_v1.json';p.write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in r.items() if k!='per_bucket'},ensure_ascii=False))
