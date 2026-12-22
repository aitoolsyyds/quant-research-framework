"""Reproduce the observed native precision behavior using artificial data only."""
import json
from pathlib import Path
import duckdb
P = Path(__file__).resolve().parent
cases = []
with duckdb.connect(':memory:') as con:
    for name,sql,args in [
        ('native_decimal_max','SELECT CAST(1 AS DECIMAL(76,18))',[]),
        ('wide_all','SELECT * FROM read_parquet(?)',[str(P/'decimal76_fixture.parquet')]),
        ('wide_raw_projection','SELECT source_exact FROM read_parquet(?)',[str(P/'decimal76_fixture.parquet')]),
        ('wide_cast_string','SELECT CAST(normalized76 AS VARCHAR) FROM read_parquet(?)',[str(P/'decimal76_fixture.parquet')])]:
        try:
            c = con.execute(sql,args)
            cases.append({'case':name,'sql':sql,'success':True,'schema':[(r[0],str(r[1]))for r in c.description],'rows':c.fetchall()})
        except duckdb.Error as e:
            cases.append({'case':name,'sql':sql,'success':False,'error':str(e)})
print(json.dumps({'duckdb':duckdb.__version__,'cases':cases},ensure_ascii=False,default=str,indent=2))
