from pathlib import Path
import json,hashlib
from fractions import Fraction as F
import pyarrow as pa,pyarrow.parquet as pq
P=Path(__file__).resolve().parent
A=P.parents[2]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_STC旧区间恢复重验_v24'
rd=json.loads((A/'DELIVERY_READY.json').read_text());b=Path(rd['manifest']['path']).read_bytes();assert len(b)==rd['manifest']['bytes'] and hashlib.sha256(b).hexdigest()==rd['manifest']['sha256']
m=json.loads(b);small=0
for x in m['files']:
 p=Path(x['path']);assert p.stat().st_size==x['bytes']
 if x['bytes']<=256*1024:
  z=p.read_bytes();assert hashlib.sha256(z).hexdigest()==x['sha256'];small+=1
q=A/'certificate_comparison_TYPED.parquet';raw=q.read_bytes();table=pq.read_table(pa.BufferReader(raw));rows=table.to_pylist();assert len(rows)==689
for i,r in enumerate(rows,67):
 assert r['input_ordinal']==i and r['native_security_id']==108939 and r['new_status']=='CERTIFIED'
 l=F(int(r['enclosure_lo']),1<<r['scale_power2']);u=F(int(r['enclosure_hi']),1<<r['scale_power2']);assert l<=u
 v=float((l+u)/2);assert v==r['old_raw']==r['new_raw']
 for x,k in [(l,'lower'),(u,'upper')]:
  margin=F(1,10**12)+F(1,10**10)*abs(x)-abs(F.from_float(v)-x)
  assert margin>=0 and margin==F(r[k+'_margin_exact']) and r[k+'_pass'] is True
 assert r['input_file_sha256']=='9df30e67321ae79c8baa2ab8614e63e5fb3dc5889a3be68b1da43d8b2e4125d6'
rr=json.loads((A/'run_result.json').read_text());assert rr['actual_exit']==0 and rr['downgrades']==0 and rr['raw_changes']==0 and rr['cumulative_source_plus_copy_bytes']==1767474
out={'status':'PASS_ROOT689_STORED_INTERVAL_ENDPOINT_CERTIFICATES','manifest_sha256':rd['manifest']['sha256'],'manifest_stat_files':len(m['files']),'small_files_SHA':small,'rows':689,'endpoint_rational_checks':1378,'raw_changes':0,'downgrades':0,'source_price_or_old_trace_root_reads':0,'certificate_table_bytes':len(raw),'source_recurrence_recomputed':False,'scope':'existing accepted STC seed20180102/security108939 only; inherited5prefixNULL not revalidated; source effects not tested','public_patch_tests_previously_actual':3315,'parser_tests_previously_actual':2004}
(P/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False))
