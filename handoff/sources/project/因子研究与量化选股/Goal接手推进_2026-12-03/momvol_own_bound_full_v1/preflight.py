"""Metadata/footer/upper origin proof only, never prepare or run gate."""
from shared import *
from evidence import reuse12
import domains_full as D
plan=verify();reuse=reuse12();book,index,special=D.upper_book();domains=[]
for r in plan['buckets']:
 scope=doc(checked(r['scope']));d=D.contract(scope)
 for n in d['native_ids']:D.verify_origin(n,book['origins'][str(n)],index,special)
 domains.append(dict(bucket=r['bucket'],keys=r['keys'],new_keys=r['new_keys'],native_count=len(d['native_ids']),physical_prefix_rows=d['physical_prefix_rows'],projected_prefix_rows=d['projected_prefix_rows'],extension_rows=d['physical_extension_rows']))
need(sum(x['keys']for x in domains)==489677 and sum(x['new_keys']for x in domains)==489665,'FULL_SCOPE_WITH_EXACT12_REUSE')
(H/'PREFLIGHT_REV2.json').write_text(json.dumps(dict(status='ALL64_METADATA_DOMAINS_UPPER_AND_ROOT12_REUSE_VERIFIED_NO_GATE',buckets=domains,reused12=reuse,new_keys=489665,total_keys=489677,source_gate_calls=0,real_prepare_started=False,formal_credit=0),ensure_ascii=False,indent=2))
print('PASS all64 exact domains and namespace upper metadata; 12 reused; no prepare/gate')
