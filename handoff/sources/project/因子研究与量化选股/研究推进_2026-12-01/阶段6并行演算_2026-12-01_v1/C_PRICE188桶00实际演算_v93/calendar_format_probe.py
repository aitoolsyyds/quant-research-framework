"""Test the exact public calendar vs the frozen clock parser only."""
import ast
import csv
from datetime import datetime, timezone
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re

H=Path(__file__).resolve().parent
N=H.parent
scope=(N/'C_PRICE188正式首批准备_v92/scope_and_readplan.json').read_bytes()
assert sha256(scope).hexdigest()=='b9b9d762993c655814f118663c7485a8cded2e07d0fce01d90942ebf756037ae'
spec=json.loads(scope)['date_axis']
raw=Path(spec['calendar_pin']['path']).read_bytes()
assert sha256(raw).hexdigest()==spec['calendar_pin']['sha256']
code=N/'C_横截面34共享上下文_v36/context.py'
raw_code=code.read_bytes()
tree=ast.parse(raw_code)
fn,=[x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=='clock']
ns=dict(re=re,datetime=datetime,timezone=timezone)
exec(compile(ast.Module(body=[fn],type_ignores=[]),str(code),'exec'),ns)
strict=ns['clock']
sessions=[(next(row[k] for k in ('session_date','date','session') if k in row),row['close'])
          for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig')))]
lookup={d:i for i,(d,_) in enumerate(sessions)}
clocks=[v for _,v in sessions[lookup[spec['history_start']]:lookup[spec['observation']]+2]]
def normalize(s):
    instant=datetime.fromisoformat(s)
    assert instant.utcoffset() is not None and instant.microsecond==0
    return instant.astimezone(timezone.utc).isoformat(timespec='seconds')
bad=0
for s in clocks:
    try: strict(s)
    except ValueError as e:
        assert str(e)=='EXPLICIT_ISO_TIMEZONE_REQUIRED'
        bad+=1
    assert strict(normalize(s))==datetime.fromisoformat(s)
assert len(clocks)==201 and bad>0 and normalize(clocks[-1])==spec['quote_ready']
result=dict(pid=os.getpid(),original_rejected=bad,normalized_pass=len(clocks),first_raw=clocks[0],
            first_normalized=normalize(clocks[0]),last_raw=clocks[-1],last_normalized=normalize(clocks[-1]),
            actual_cache_reads=0,clock_parser_sha256=sha256(raw_code).hexdigest())
(H/'calendar_format_probe_result.json').write_text(json.dumps(result,indent=2)+'\n')
print(result)
