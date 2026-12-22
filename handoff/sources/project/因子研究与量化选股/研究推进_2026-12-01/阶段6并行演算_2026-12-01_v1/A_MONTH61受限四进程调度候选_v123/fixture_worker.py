"""Child for public native PTY scheduling tests."""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
import json
import os

p=ArgumentParser()
p.add_argument('--run-dir',type=Path,required=True)
p.add_argument('--gate',type=Path,required=True)
p.add_argument('--gate-count',type=int,required=True)
p.add_argument('--job',required=True)
p.add_argument('--fail',action='store_true')
a=p.parse_args()
a.run_dir.mkdir(exist_ok=False)
with (a.gate/a.job).open('x') as f:
    f.write(str(os.getpid()))
until=monotonic()+15
while len(list(a.gate.iterdir()))<a.gate_count:
    if monotonic()>until:
        raise RuntimeError('Fewer simultaneous public children than the fixture requires')
    sleep(.015)
b,y=map(int,a.job.split('_'))
keys=[
 {'key':[f'{y}01',b,'synthetic-close'], 'clock':f'{y}-02-01T21:00:01+00:00', 'value':b*101+y, 'state':'FINITE'},
 {'key':[f'{y}01',b,'synthetic-insufficient'], 'clock':f'{y}-02-01T21:00:01+00:00', 'value':None, 'state':'SOURCE_NULL'}
]
data=(json.dumps(keys,sort_keys=True,separators=(',',':'))+'\n').encode()
staged=a.run_dir/'part.tmp'
staged.write_bytes(data)
os.replace(staged,a.run_dir/'part.json')
print(json.dumps({'state':'PUBLIC_PART_COMMITTED','planned_job':a.job,'pid':os.getpid(),'result_sha':sha256(data).hexdigest()}),flush=True)
if a.fail:
    raise SystemExit(7)
