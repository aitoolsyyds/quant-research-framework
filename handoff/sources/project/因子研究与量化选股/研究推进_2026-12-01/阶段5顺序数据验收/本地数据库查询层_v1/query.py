"""Bounded, read-only, explicit-column queries. Native DuckDB SQL remains available."""
import argparse
import json
import sys
from pathlib import Path
import duckdb
from register import qi, unchanged, P
sys.dont_write_bytecode = True

def select(con, table, columns, ticker=None, start=None, end=None, native_id=None, limit=20, explain=False):
    if table.count('.') != 1:
        raise ValueError('Use registered namespace.table')
    ns, name = table.split('.')
    record = con.execute('SELECT status,scope FROM meta.tables WHERE namespace=? AND name=?', [ns,name]).fetchone()
    if not record:
        raise ValueError('UNREGISTERED_TABLE: ' + table)
    registered = {r[0]:r[1] for r in con.execute('SELECT name,status FROM meta.columns WHERE namespace=? AND table_name=?', [ns,name]).fetchall()}
    if not registered:
        raise ValueError('TABLE_NOT_READY: ' + table + ' ' + str(record))
    if not columns or any(c not in registered for c in columns) or len(set(columns)) != len(columns):
        raise ValueError('Explicit unique registered columns required; SELECT * is not accepted')
    bad = [c for c in columns if registered[c] == 'UNSUPPORTED_EXACT_SQL_TYPE']
    if bad:
        raise ValueError('UNSUPPORTED_EXACT_SQL_TYPE: ' + ','.join(bad) + '; use raw source strings or A Arrow reader')
    if not 1 <= limit <= 1000:
        raise ValueError('limit must be 1..1000')
    for p, size, mtime in con.execute('SELECT DISTINCT path,bytes,mtime_ns FROM meta.files WHERE namespace=? AND table_name=?', [ns,name]).fetchall():
        unchanged({'path':p,'bytes':size,**({'mtime_ns':mtime} if mtime is not None else {})})
    filters, args = [], []
    for field, op, value in [('ticker','=',ticker),('date','>=',start),('date','<=',end),('permaticker','=',native_id)]:
        if value is not None:
            if field not in registered:
                raise ValueError('Filter field unavailable: ' + field)
            filters.append(qi(field) + op + '?')
            args.append(value)
    sql = 'SELECT ' + ','.join(qi(c) for c in columns) + ' FROM ' + qi(ns) + '.' + qi(name)
    if filters:
        sql += ' WHERE ' + ' AND '.join(filters)
    sql += ' LIMIT ' + str(limit)
    cur = con.execute(('EXPLAIN ' if explain else '') + sql,args)
    return {'status':record[0],'scope':record[1],'sql':sql,'parameters':args,'columns':[c[0] for c in cur.description],'rows':cur.fetchall()}

if __name__ == '__main__':
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--database',type=Path,default=P/'research.duckdb')
    ap.add_argument('--table',required=True)
    ap.add_argument('--columns',required=True,help='comma-separated explicit fields')
    ap.add_argument('--ticker')
    ap.add_argument('--start')
    ap.add_argument('--end')
    ap.add_argument('--native-id',type=int)
    ap.add_argument('--limit',type=int,default=20)
    ap.add_argument('--explain',action='store_true')
    a = ap.parse_args()
    try:
        with duckdb.connect(str(a.database),read_only=True) as con:
            con.execute("SET TimeZone='UTC'; SET threads=2; SET memory_limit='1GB'")
            result = select(con,a.table,a.columns.split(','),a.ticker,a.start,a.end,a.native_id,a.limit,a.explain)
        print(json.dumps(result,ensure_ascii=False,default=str,indent=2))
    except (ValueError, duckdb.Error) as e:
        print(json.dumps({'status':'REJECTED','reason':str(e)},ensure_ascii=False),file=sys.stderr)
        sys.exit(2)
