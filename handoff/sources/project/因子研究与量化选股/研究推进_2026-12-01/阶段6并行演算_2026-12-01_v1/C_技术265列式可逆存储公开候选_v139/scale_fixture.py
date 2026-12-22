"""Single artificial shared-prefix size probe, not a representative benchmark."""
from datetime import date,timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import time
from types import ModuleType

from codec import Window, encode, publish_year, window, write_parquet
from test_public import value

base=Path(__file__).resolve().parents[1]/'C_技术265六日固定参考边界修复_v127/calibrate.py'
src=base.read_bytes()
mod=ModuleType('_public_c127_atom_codec')
mod.__file__=str(base)
exec(compile(src,str(base),'exec'),vars(mod))
start=time.monotonic()
sids=['SYNTHETIC:101','SYNTHETIC:102']
atoms={sid:[f'{sid}:SYNTHETIC_PHYSICAL_ROW:{i}:close' for i in range(260)] for sid in sids}
rows={y:[] for y in ('2020','2021')}
baseline_bytes=0
for sid in sids:
    input_rows=[]
    for i in range(170):
        d=(date(2020,9,1)+timedelta(days=i)).isoformat()
        for j in range(8):
            deps=atoms[sid][:i+31]
            if j%3==0:
                deps=deps+[deps[-1],deps[-2]]
            row=value(d,f'SYNTH::{j}',float(i+j),deps,prefix_bars=i+1,
                      seed_identity={'seed_date':'2020-09-01','seed_index':0})
            row.update(security_id=sid,native_security_id=int(sid.split(':')[-1]),certificate={'synthetic':True,'lo':i,'hi':i+1})
            rows[d[:4]].append(row)
            input_rows.append(row)
    baseline_bytes+=len(mod.encode_rows(input_rows)[0])
with TemporaryDirectory(prefix='price265_public_scale_') as tmp:
    p=Path(tmp).resolve()
    win=write_parquet(p/'coordinates.parquet',window(atoms))
    receipts=[publish_year(p/y,y,rs,win,{'case':'artificial shared-prefix'},64<<20)
              for y,rs in rows.items()]
    written=sum(x.stat().st_size for x in p.rglob('*') if x.is_file())
data=dict(status='ARTIFICIAL_SIZE_PROBE_ONLY',pid=os.getpid(),rows=sum(r['keys'] for r in receipts),
          shared_window_bytes=win['bytes'],candidate_total_bytes=written,baseline_c127_atom_run_bytes=baseline_bytes,
          wall_seconds=time.monotonic()-start,scope='two supplied synthetic securities, 170 fake calendar dates each, 8 components',
          c127_public_codec_sha=sha256(src).hexdigest(),real_reads=0,actual_factor_calls=0,effects=False)
with Path('public_scale_result.json').open('x') as h:
 json.dump(data,h,ensure_ascii=False,indent=2)
 h.write('\n')
print(data,flush=True)
