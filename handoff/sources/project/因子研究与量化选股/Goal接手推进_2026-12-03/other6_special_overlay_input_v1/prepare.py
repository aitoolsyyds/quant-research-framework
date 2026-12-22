"""Reuse frozen A68 projection, append open with original G2 field quality policy."""
from pathlib import Path
import json,hashlib,importlib.util,datetime,resource
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';A68=NUM/'A_MONTH61校准输入物化_v68';G2=NUM.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1';GOAL=HERE.parent
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
source_ref=json.loads((GOAL/'other6_full_history_preparation_v1/SPECIAL_OVERLAY_OPEN_SOURCE_DISCOVERY.json').read_bytes())['source'];assert pin(Path(source_ref['path']))==source_ref
contract_ref=json.loads((GOAL/'month61_overlay_adoption_v1/CANDIDATE_INPUT_READBACK.json').read_bytes())['conversion'];assert pin(Path(contract_ref['path']))==contract_ref;contract=json.loads(Path(contract_ref['path']).read_bytes());mapping={int(n):r for n,r in contract['carrier_namespace']['2']['mappings'].items()}
domain=load(A68/'projection_domain.py','_frozen_A68_domain');assert pin(G2/'legacy_stocks.py')['sha256']=='af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633';assert pin(G2/'source_descriptor.json')['sha256']=='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674';legacy=load(G2/'legacy_stocks.py','_frozen_G2_quality');reader=object.__new__(legacy.LegacyStocks);reader.spec=json.loads((G2/'source_descriptor.json').read_bytes())
raw=pq.read_table(source_ref['path'],columns=list(domain.OVERLAY_COLUMNS)+['open'],use_threads=False);assert len(raw)==1234;domain.validate_schema(raw.schema,True);selected,offset=domain.select(raw,{n:datetime.date(2025,12,31) for n in mapping});assert len(selected)==778
base,_=domain.normalize(selected,offset,reader,reader.spec['source'],0,0,mapping)
oldref=json.loads((GOAL/'month61_overlay_adoption_v1/CANDIDATE_INPUT_READBACK.json').read_bytes())['payload'];assert pin(Path(oldref['path']))==oldref;old=pq.read_table(oldref['path'],use_threads=False);assert domain.exact_hash(base)==domain.exact_hash(old)
rich=base.append_column('open',selected['open']).append_column('open_purpose_quality_ready',reader.purpose_field_quality(selected,['open'])).append_column('open_domain_ready',pc.and_kleene(pc.is_finite(selected['open']),pc.greater(selected['open'],0)))
assert domain.exact_hash(selected,['open'])==domain.exact_hash(rich,['open']);assert rich.select(base.column_names).equals(base,check_metadata=True)
parts=[]
for native in sorted(mapping):
 t=rich.filter(pc.equal(rich['native_security_id'],native));assert all(x==2 for x in t['source_namespace_id'].to_pylist());assert len(t['date'])==len(set(t['date'].to_pylist()));p=HERE/('native_'+str(native)+'.parquet');assert not p.exists();pq.write_table(t,p,row_group_size=len(t),compression='zstd',version='2.6');back=pq.read_table(p,use_threads=False);assert domain.exact_hash(t)==domain.exact_hash(back);parts.append(dict(native=native,facts=pin(p),rows=len(t),cache_row_group=0,hash=domain.exact_hash(t),day_start=min(t['date'].to_pylist()).isoformat(),day_end=max(t['date'].to_pylist()).isoformat(),source_namespace_id=2,carrier_ordinals=[min(t['carrier_physical_ordinal'].to_pylist()),max(t['carrier_physical_ordinal'].to_pylist())]))
assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<1<<30
record=dict(status='SPECIAL_OVERLAY_RICH37_SCHEMA_PREPARED_SOURCE_OPEN_EXACT_AND_ALL_PREVIOUS34_FIELDS_IDENTICAL',source=source_ref,old_monthly_payload=oldref,conversion=contract_ref,code=[pin(A68/'projection_domain.py'),pin(G2/'legacy_stocks.py'),pin(Path(__file__).resolve())],parts=parts,selected_rows=778,source_carrier_ranges={'2:0':dict(start=0,rows=1234)},source_modified=False,formula_calls=0,ordinary_cache_rewritten=False,strict_historical_pit=False,efficacy_authorized=False,effects=False);(HERE/'INPUT_READY.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(status=record['status'],rows=778,parts=len(parts),effects=False)))
