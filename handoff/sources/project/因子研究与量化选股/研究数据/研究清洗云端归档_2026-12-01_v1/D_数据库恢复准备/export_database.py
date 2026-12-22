"""Read the frozen small DB only; export explicit views and small metadata tables."""
import json,sys,hashlib
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
ROOT=P.parents[3];BOARD=ROOT/'因子研究与量化选股'
sys.path.append(str(BOARD/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/lib/python3.12/site-packages'))
import duckdb
OLD=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收/本地数据库查询层_v1'
def qi(x):return '"'+x.replace('"','""')+'"'
with duckdb.connect(str(OLD/'research.duckdb'),read_only=True) as c:
 tables=[]
 for schema,name in c.execute("SELECT table_schema,table_name FROM information_schema.tables WHERE table_type='BASE TABLE' AND table_schema NOT IN ('information_schema','pg_catalog') ORDER BY 1,2").fetchall():
  assert schema=='meta','unexpected large fact table'
  cols=c.execute('DESCRIBE '+qi(schema)+'.'+qi(name)).fetchall()
  rows=c.execute('SELECT * FROM '+qi(schema)+'.'+qi(name)).fetchall()
  assert len(rows)<100000
  tables.append({'schema':schema,'name':name,'columns':[[x[0],x[1]]for x in cols],'rows':rows})
 views=[{'schema':s,'name':n,'sql':q}for s,n,q in c.execute("SELECT schema_name,view_name,sql FROM duckdb_views() WHERE NOT internal ORDER BY 1,2").fetchall()]
 x={'version':'frozen-DB-blueprint.1','source_db':str(OLD/'research.duckdb'),'source_db_sha256':hashlib.sha256((OLD/'research.duckdb').read_bytes()).hexdigest(),'duckdb_version':duckdb.__version__,'tables':tables,'views':views,'all14typedSQL':False}
(P/'db_blueprint.json').write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
print(json.dumps({'metadata_tables':len(tables),'views':len(views),'duckdb':duckdb.__version__}))
