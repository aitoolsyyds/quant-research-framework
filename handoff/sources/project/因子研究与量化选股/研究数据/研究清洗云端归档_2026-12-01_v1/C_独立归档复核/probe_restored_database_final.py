"""Bounded read-only SQL proof, compare two typed rows against restored Arrow."""
from pathlib import Path
import hashlib,json,sys,re
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
D=HERE.parent/'D_数据库恢复准备'
RESTORE=D/'local_restore_attempt5'
project=RESTORE/'project'
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
sys.path.append(str(ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'))
import duckdb,pyarrow.parquet as pq
folder=project/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/本地数据库查询层_v1'
sys.path.insert(0,str(folder))
from query import select
path=RESTORE/'research.duckdb';before=path.stat()
with duckdb.connect(str(path),read_only=True) as c:
    c.execute("SET threads=1;SET memory_limit='256MB';SET TimeZone='UTC'")
    views=c.execute('SELECT sql FROM duckdb_views() WHERE NOT internal').fetchall()
    # Restored directory lives below original root, so test exact old data prefix,
    # not naive original-root substring which also matches every new path.
    stale=[s for (s,) in views if str(ROOT/'因子研究与量化选股/研究推进_2026-12-01') in s or str(ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01') in s]
    assert not stale
    rows=c.execute('SELECT ticker,date,closeunadj FROM typed.stocks_all_source LIMIT 2').fetchall()
    assert len(rows)==2
    bucket=project/'因子研究与量化选股/研究推进_2026-12-01/B_数据适配/full_daily_v1/store/bucket_00.parquet'
    batch=next(pq.ParquetFile(bucket).iter_batches(columns=['ticker','date','closeunadj'],row_groups=[0],batch_size=2,use_threads=False))
    expected=[tuple(row[k] for k in ['ticker','date','closeunadj']) for row in batch.to_pylist()]
    assert rows==expected,(rows,expected)
    unsafe=c.execute("SELECT table_name,name FROM meta.columns WHERE status='UNSUPPORTED_EXACT_SQL_TYPE' ORDER BY 1,2").fetchall()
    assert len(unsafe)==19
    field=unsafe[0][1]
    try:select(c,'cleaned.metrics',[field],limit=1);raise AssertionError('missing API guard')
    except ValueError as ex:api=str(ex);assert 'UNSUPPORTED_EXACT_SQL_TYPE' in api
    try:c.execute('SELECT "'+field.replace('"','""')+'" FROM cleaned.metrics LIMIT 1').fetchall();raise AssertionError('missing SQL error guard')
    except duckdb.InvalidInputException as ex:sqlguard=str(ex)
after=path.stat();assert (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
r={'status':'PASS_INDEPENDENT_READONLY_DB_BOUNDED_TYPED_QUERY','database':str(path),'database_bytes':before.st_size,'database_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'db_unmodified_stat':True,'DuckDB':duckdb.__version__,'views_checked':len(views),'old_data_path_views':len(stale),'typed_rows_vs_restored_Arrow':2,'columns':3,'row_value_sha256':hashlib.sha256(repr(rows).encode()).hexdigest(),'unsupported_Decimal256_columns':len(unsafe),'api_guard':api,'native_sql_guard':sqlguard,'scope':'Legacy pinned database only; no claim final14typedSQL. Current14 exact Arrow tested separately.','original_raw_body_reads':0,'max_SQL_rows':2,'source_typed_RG_columns_read':'restored bucket00 RG0,3columns,batch2; original facts not reread','limitations':'Trusted frozen view SQL path audit, not OS filesystem sandbox; no cloud download/extraction proof.'}
(HERE/'independent_database_proof_final_v2.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(r,ensure_ascii=False,indent=2))
