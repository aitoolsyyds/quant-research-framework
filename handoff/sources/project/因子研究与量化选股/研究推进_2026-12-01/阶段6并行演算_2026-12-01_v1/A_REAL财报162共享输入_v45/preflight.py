"""Bounded normalized G5 footer/key plan only. Never raw string source or factor output."""
from pathlib import Path
import json,hashlib,struct,io,shutil,os
import pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;P=Q.parent;STAGE=P.parent/'阶段5顺序数据验收';G=STAGE/'全局公共清洗有界扩展_v2/production';CAP=8*1024**2;RESERVE=1024**2
ledger=[];used=RESERVE

def meta(p):
 global used
 p=Path(p);size=p.stat().st_size
 if used+size>CAP:raise RuntimeError('METADATA_CAP_BEFORE_OPEN')
 z=p.read_bytes();used+=len(z);ledger.append(dict(path=str(p),kind='control',bytes=len(z),sha256=hashlib.sha256(z).hexdigest()));return json.loads(z)
def footer(p):
 global used
 p=Path(p)
 with p.open('rb')as f:
  f.seek(-8,2);tail=f.read(8);used+=8;n=struct.unpack('<I',tail[:4])[0]
  if tail[4:]!=b'PAR1':raise ValueError('parquetmagic')
  if used+n>CAP:raise RuntimeError('METADATA_FOOTER_CAP_BEFORE_FOOTER_READ')
  f.seek(-8-n,2);z=f.read(n);used+=len(z)
 ledger.append(dict(path=str(p),kind='footer',bytes=n+8));pf=pq.ParquetFile(pa.BufferReader(b'PAR1'+z+tail));return pf
s=meta(G/'state.json');spec=meta(G/'spec.json');cat=meta(G/'catalog.json');assert s['status']=='COMPLETE'and s['committed_rows']==3240442 and len(s['committed_parts'])==177
candidates=spec['candidate_keys'];print('candidatekeys',candidates,'keyqc',{k:v for k,v in s.items()if k not in ['committed_parts']and('qc'in k.lower()or'key'in k.lower())},flush=True)
p=s['committed_parts'][0]
for kind in ['keys','facts','quality']:
 pf=footer(G/p[kind]['path']);print(kind,'footerbytes',ledger[-1]['bytes'],'rowgroups',pf.num_row_groups,'schema',str(pf.schema_arrow)[:2200],flush=True)
(Q/'footer_initial.json').write_text(json.dumps(dict(metadata_cap=CAP,prior_control_reserve=RESERVE,charged_bytes=used,ledger=ledger,free_disk=shutil.disk_usage(Q).free),ensure_ascii=False,indent=2)+'\n')
