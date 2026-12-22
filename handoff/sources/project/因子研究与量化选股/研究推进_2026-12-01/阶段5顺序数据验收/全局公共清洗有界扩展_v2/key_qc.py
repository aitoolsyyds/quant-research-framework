"""External narrow-key QC. SQL never receives a Decimal76 value."""
from pathlib import Path
import pyarrow as pa,pyarrow.parquet as pq
import shutil
from legacy import duckdb,atomic_json,read_json,digest

def connect(folder,memory_limit_bytes=128*1024**2,spill_limit_bytes=512*1024**2):
    folder=Path(folder);folder.mkdir(parents=True,exist_ok=True)
    if any(isinstance(v,bool) or not isinstance(v,int) or v<=0 for v in [memory_limit_bytes,spill_limit_bytes]):raise ValueError('finite positiveQC memory/spill byte budgets required')
    if shutil.disk_usage(folder).free<spill_limit_bytes+64*1024**2:raise RuntimeError('insufficient disk for declaredspillbudget plus64MiBreserve')
    c=duckdb.connect();c.execute("SET memory_limit=?",[str(memory_limit_bytes)+'B']);c.execute("SET temp_directory=?",[str(folder)]);c.execute("SET max_temp_directory_size=?",[str(spill_limit_bytes)+'B']);c.execute('SET threads=1');return c

def fingerprint(batch,db):
    assert not any(pa.types.is_decimal(f.type) for f in batch.schema)
    db.register('key_input',batch);names=[n for n in batch.column_names if n.startswith('k')]
    out=db.execute('SELECT parquet_physical_ordinal,'+','.join(names)+',sha256(raw_key_encoded) raw_key_sha256,sha256(raw_payload_encoded) payload_sha256 FROM key_input').to_arrow_table();db.unregister('key_input');return out

def check(root,spec,receipts,expected_committed_rows,*,memory_limit_bytes=128*1024**2,spill_limit_bytes=512*1024**2):
    root=Path(root);paths=[]
    for p in receipts:
        ref=p['keys'];path=root/ref['path']
        if path.stat().st_size!=ref['bytes'] or digest(path)!=ref['sha256']:raise RuntimeError('key projection binding changed')
        paths.append(str(path))
    out=root/'qc'/('generation_'+str(len(receipts)));out.mkdir(parents=True,exist_ok=True);db=connect(out/'spill',memory_limit_bytes,spill_limit_bytes);keys=['k'+str(i) for i in range(len(spec['candidate_keys']))];partition=','.join(keys)
    db.read_parquet(paths).create_view('keys')
    proof=db.execute('SELECT count(*),count(DISTINCT parquet_physical_ordinal),min(parquet_physical_ordinal),max(parquet_physical_ordinal) FROM keys').fetchone()
    if proof[0]!=expected_committed_rows or proof[1]!=proof[0] or proof[2]!=0 or proof[3]!=proof[0]-1:raise RuntimeError('committed ordinal prefix coverage failed')
    nulls=' OR '.join(k+' IS NULL' for k in keys)
    sql='SELECT *,count(*) OVER(PARTITION BY '+partition+') n,min(payload_sha256) OVER(PARTITION BY '+partition+') pmin,max(payload_sha256) OVER(PARTITION BY '+partition+') pmax,min(raw_key_sha256) OVER(PARTITION BY '+partition+') rmin,max(raw_key_sha256) OVER(PARTITION BY '+partition+') rmax FROM keys'
    db.execute('CREATE TEMP VIEW counted AS '+sql)
    flag='(CASE WHEN n>1 THEN 16 ELSE 0 END+CASE WHEN pmin<>pmax THEN 32 ELSE 0 END+CASE WHEN rmin<>rmax THEN 64 ELSE 0 END+CASE WHEN '+nulls+' THEN 128 ELSE 0 END)::UINTEGER'
    db.execute('COPY (SELECT parquet_physical_ordinal,'+flag+' key_issue_mask FROM counted WHERE '+flag+'<>0 ORDER BY parquet_physical_ordinal) TO ? (FORMAT PARQUET,COMPRESSION ZSTD,ROW_GROUP_SIZE 8192)',[str(out/'flags.parquet')])
    result=db.execute('SELECT count(*),count(*)FILTER(WHERE n>1),count(*)FILTER(WHERE pmin<>pmax),count(*)FILTER(WHERE rmin<>rmax),count(*)FILTER(WHERE '+nulls+') FROM counted').fetchone();db.close()
    report={'status':'PASS_COMMITTED_SCOPE_NARROW_QC_NOT_FULL_SOURCE','committed_rows':proof[0],'unique_source_ordinals':proof[1],'ordinal_min':proof[2],'ordinal_max':proof[3],'duplicate_member_rows':result[1],'conflicting_member_rows':result[2],'typed_key_collision_member_rows':result[3],'missing_key_rows':result[4],'full_source_rows':spec['source_rows'],'full_source_global_key_acceptance':proof[0]==spec['source_rows'],'all_parts_included':len(paths),'memory_limit_bytes':memory_limit_bytes,'spill_limit_bytes':spill_limit_bytes,'actual_free_disk_bytes_at_QC':shutil.disk_usage(out).free,'full_large_table_resources_validated':False,'SQL_input_types':'int64 ordinal,utf8 key lexemes/SHA256 only;no Decimal76/SQLdecimaldivision','all_conflict_members_retained':True}
    atomic_json(out/'report.json',report);return out/'flags.parquet',out/'report.json'
