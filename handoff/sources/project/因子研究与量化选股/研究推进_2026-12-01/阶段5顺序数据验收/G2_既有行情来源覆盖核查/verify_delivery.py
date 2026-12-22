"""Independent result/bitmap/footer readback. Does not rescan any data columns."""
import hashlib,json
from pathlib import Path
import pyarrow.parquet as pq
D=Path(__file__).resolve().parent;E=D/'evidence_v1'
def sh(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def load(p):return json.loads(p.read_text())
r=load(E/'result.json');parts=load(E/'part_counts.json');b=load(E/'scope_and_bindings.json');rel=load(E/'overlay_relations.json')
assert r['status']=='PASS_SOURCE_ORDINAL_COVERAGE_ONLY' and r['source_rows']==45635360
assert len(parts)==65 and sum(p['rows'] for p in parts)==r['source_rows']
assert r['missing_ordinals']==r['global_duplicate_occurrences']==r['within_part_duplicate_occurrences']==r['cross_part_overlap_occurrences']==0
assert all(p['arrow_type']=='int64' and p['nulls']==0 for p in parts)
bitmap=E/'coverage_bitmap.bin';size=0
with bitmap.open('rb') as f:
 while chunk:=f.read(65536):
  assert chunk==b'\xff'*len(chunk);size+=len(chunk)
assert size*8==r['source_rows']
m=load(Path(b['store_manifest']['path']));assert sh(Path(b['store_manifest']['path']))==b['store_manifest']['sha256']
for p,old in zip(parts[:-1],m['partitions']):
 assert p['path']==old['path'] and p['rows']==old['rows'] and p['bytes']==old['bytes']
for p in parts:
 path=Path(p['path']);st=path.stat();assert st.st_size==p['bytes'] and st.st_mtime_ns==p['mtime_ns']
 with pq.ParquetFile(path) as f:
  assert f.metadata.num_rows==p['rows'] and str(f.schema_arrow.field('source_row_id').type)=='int64'
for k in ['overlay_manifest','prior_value_acceptance','producer']:
 assert sh(Path(b[k]['path']))==b[k]['sha256']
o=set(rel['overlay']['source_row_ids']);p=set(rel['preunit']['source_row_ids'])
assert len(o)==1234 and len(p)==55 and not(o&p) and rel['exact_quarantine_partition']
assert r['peak_rss_bytes']<=r['process_budget_bytes']
result={'status':'PASS_DELIVERY_READBACK','bitmap_bytes':size,'all_source_bits_set':True,'parts_against_frozen_manifest':64,'footer_and_stat_checks':65,'overlay_relation_checked_from_saved_integer_projection':True,'column_projection_rescanned':False,'input_full_hashes_recomputed':False,'scope':'source physical ordinal coverage only'}
(E/'delivery_readback.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
