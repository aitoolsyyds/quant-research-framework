from pathlib import Path
from decimal import Decimal
from datetime import datetime
import json,hashlib,gzip,csv,bisect
import pyarrow as pa,pyarrow.parquet as pq
ROOT=next(p for p in Path(__file__).resolve().parents if (p/'总体规划与验收标准.md').exists())
N=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
P=N/'D_tax_pi正EBT五记录缓存_v1'
load=lambda p:json.loads(p.read_text())
def check(pin):
    data=Path(pin['path']).read_bytes()
    assert len(data)==pin['bytes'] and hashlib.sha256(data).hexdigest()==pin['sha256']
    return data
ready=load(P/'READY.json');check(ready['manifest']);files=load(P/'delivery_manifest.json')['files']
if isinstance(files,dict): files=list(files.values())
for pin in files: check(pin)
manifest=load(P/'input_manifest.json')
for key in ['authorization','approved_plan','state','spec','source_types_units','guard']: check(manifest[key])
receipt=load(P/'read_receipt.json');plan=load(Path(manifest['approved_plan']['path']));counts=receipt['source_projection_counters']
assert counts['actual_file_read_bytes']==39050276 and counts['actual_file_read_bytes']<=plan['budget_proposal']['actual_file_read_bytes']
assert counts['physical_decoded_rows_facts']==counts['physical_decoded_rows_quality']==637504
assert counts['RGs_facts']==counts['RGs_quality']==104 and receipt['projected_source_recovery_read_bytes']==0
wanted={}
for r in plan['projections']: wanted.setdefault((r['kind'],r['path']),set()).add(r['row_group'])
seen={}
for r in receipt['per_file_reads']:
    assert r['open_count']==1
    key=(r['kind'],r['path']);assert key not in seen
    seen[key]=set(r['rowgroups'])
assert wanted==seen and len(seen)==76
fact=pq.read_table(P/'selected_facts.parquet');quality=pq.read_table(P/'selected_quality.parquet')
assert fact.num_rows==quality.num_rows==5
for field in ['ebt','taxexp']: assert pa.types.is_decimal256(fact[field].type)
rows=fact.to_pylist();qmap={r['parquet_physical_ordinal']:r for r in quality.to_pylist()}
assert len(qmap)==5
inventory=load(N/'D_tax_pi正EBT小包复用方案_v1/reuse_inventory.json')
legacy=json.loads(check(inventory['sample']))['fundamentals']
keys=['ticker','dimension','date','reportperiod','fiscalperiod']
targets={tuple(r['raw_key'][k] for k in keys):r for r in inventory['chosen5']}
slots=0;numeric=0
for row in rows:
    assert row['native_security_id']==199059 and row['ticker']=='AAPL'
    assert row['revision_state']=='AR' and row['history_use_restriction']==0
    assert row['dimension'] in ['ARY','ARQ'] and row['public_date']==row['date']>=row['reportperiod']
    key=tuple(str(row[k]) for k in keys);target=targets[key];old=legacy[target['json_index']]
    assert all(str(old[k])==str(row[k]) for k in keys)
    q=qmap[row['parquet_physical_ordinal']]
    for field in keys+['ebt','taxexp']:
        assert q[field]==0 and q['domain__'+field]==0;slots+=1
    for field in ['ebt','taxexp']:
        assert row[field] is not None and row[field].is_finite() and row[field]==Decimal(old[field]);numeric+=1
    assert row['ebt']>0
assert slots==35 and numeric==10
packet=load(P/'native_packet.json');assert len(packet['results'])==5
cal=ROOT/'因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
with gzip.open(cal,'rt') as f: calendar=list(csv.DictReader(f))
days=[r['session_date'] for r in calendar]
closes=[datetime.fromisoformat(r['close'].replace('Z','+00:00')) for r in calendar]
byordinal={r['parquet_physical_ordinal']:r for r in rows};fields_checked=0
for response in packet['results']:
    assert response['security_id']=='SHARADAR:199059' and len(response['records'])==2
    for record in response['records']:
        row=byordinal[record['source_ref']['parquet_physical_ordinal']]
        assert record['status']=='valid_native_fact' and record['unit']=='currency'
        assert Decimal(record['value'])==row[record['field']]
        expected=closes[bisect.bisect_right(days,str(row['date']))]
        assert datetime.fromisoformat(record['available_at'])==expected<=datetime.fromisoformat(response['decision_at'])
        fields_checked+=1
quarters=sorted(4*int(r['fiscalperiod'][:4])+int(r['fiscalperiod'][-1]) for r in rows if r['dimension']=='ARQ')
assert quarters==list(range(quarters[0],quarters[0]+4))
assert load(P/'clock_semantics.json')['published_at'] is None
assert load(P/'clock_semantics.json')['available_at'] is None
assert load(P/'execution.json')['exit']==1 and load(P/'recovery_execution.json')['actual_exit']==0
out={'status':'PASS_FIXED5_TYPED_INPUT_AND_LOCAL_POSTCHECK_RECOVERY','files_verified':len(files),'rows':5,'Decimal256_numeric_cells_exact_legacy_match':numeric,'quality_enum_domain_slots':slots,'native_ready_fields_and_assumed_clocks_checked':fields_checked,'fiscal_quarters':quarters,'actual_projection_read_bytes':counts['actual_file_read_bytes'],'original_projection_exit':1,'local_recovery_exit':0,'additional_projection_reads_for_recovery':0,'time_semantics':'ARpublic_date=sourcefilingDAY preserved; NativeRecord.available_at=approvednextsessionASSUMPTION; actualpublished/vendor timestamp unknown. No factorcomputed.','limits':['USD currentmetadata snapshot, historicalcurrency/FX unproved','NativeEBT/TAX directrole notfullCompustatPIhelper equivalence','Inputonly; tax_pi arithmetic notexecuted oraccepted here'],'coverage_increment':0}
(Path(__file__).parent/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(out,ensure_ascii=False))
