"""New read-only connection against migrated legacy DB. Small real queries only."""
import sys,json,hashlib
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;root=Path(sys.argv[1]).resolve();d=json.loads((P/'dependency_manifest.json').read_text());original=d['original_project_root'];board=Path(original)/'因子研究与量化选股'
sys.path.append(str(board/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'))
import duckdb
folder=root/'project/因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/本地数据库查询层_v1'
sys.path.insert(0,str(folder))
from query import select
out={'duckdb':duckdb.__version__,'new_readonly_connection':True,'queries':[]}
with duckdb.connect(str(root/'research.duckdb'),read_only=True)as c:
 c.execute("SET threads=2;SET memory_limit='1GB'; SET TimeZone='UTC'")
 for table,cols,kwargs in [('raw.stocks',['ticker','date','closeunadj'],{'ticker':'AAPL','start':'2020-01-02','end':'2020-01-03','limit':2}),('typed.stocks_all_source',['ticker','date','closeunadj','permaticker'],{'ticker':'AAPL','start':'2020-01-02','end':'2020-01-03','limit':2}),('cleaned.descriptions',['indicator'],{'limit':2})]:
  value=select(c,table,cols,**kwargs);assert len(value['rows'])==2
  out['queries'].append({'table':table,'actual':value,'explain':select(c,table,cols,explain=True,**kwargs)})
 unsafe=c.execute("SELECT table_name,name FROM meta.columns WHERE status='UNSUPPORTED_EXACT_SQL_TYPE' ORDER BY 1,2").fetchall();assert len(unsafe)==19
 field=unsafe[0][1];guarded=False
 try:select(c,'cleaned.metrics',[field],limit=1)
 except ValueError as ex:guarded='UNSUPPORTED_EXACT_SQL_TYPE'in str(ex);out['api_guard']=str(ex)
 assert guarded
 try:c.execute('SELECT "'+field+'" FROM cleaned.metrics LIMIT 1').fetchall();raise AssertionError('native SQL guard missing')
 except duckdb.InvalidInputException as ex:out['native_sql_guard']=str(ex)
 allviews=c.execute('SELECT sql FROM duckdb_views() WHERE NOT internal').fetchall();assert all(f['source_path'] not in row[0]for row in allviews for f in d['files'])
 out.update(status='PASS',views=len(allviews),unsupported_Decimal256_columns=19,original_path_absent_from_runtime_view_SQL=True)
(root/'database_query_proof.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({k:v for k,v in out.items()if k!='queries'},ensure_ascii=False))
