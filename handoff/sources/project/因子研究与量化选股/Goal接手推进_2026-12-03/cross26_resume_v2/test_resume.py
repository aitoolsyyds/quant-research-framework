"""Small checkpoint behavior fixtures; no quote input or real formulas."""
from pathlib import Path
from tempfile import TemporaryDirectory
from hashlib import sha256
import gzip,json
import resume as r

def rejects(fn):
 try:fn()
 except ValueError:return
 raise AssertionError('expected rejection')
def main():
 assert r.layout(['part000.jsonl.gz','ranks000.json.gz','part008.jsonl.gz','ranks008.json.gz','part016.jsonl.gz'])==([0,8],[16])
 rejects(lambda:r.layout(['part000.jsonl.gz','ranks000.json.gz','ranks008.json.gz']))
 rejects(lambda:r.layout(['part000.jsonl.gz','ranks000.json.gz','part016.jsonl.gz','ranks016.json.gz']))
 rejects(lambda:r.layout(['part000.jsonl.gz','ranks000.json.gz','unexpected.json']))
 with TemporaryDirectory(dir=r.HERE) as tmp:
  out=Path(tmp);p=out/'part008.jsonl.gz';p.write_bytes(b'existing fixture')
  m=dict(old_files=[r.pin(p)],partial_offsets=[8])
  r.existing_or_write(m,p,b'existing fixture');rejects(lambda:r.existing_or_write(m,p,b'changed fixture'));assert p.read_bytes()==b'existing fixture'
  q=out/'ranks008.json.gz';r.existing_or_write(m,q,b'new rank fixture');assert q.read_bytes()==b'new rank fixture'
  rejects(lambda:r.existing_or_write(m,q,b'new rank fixture'))
  ref=r.pin(p);p.write_bytes(b'drift');rejects(lambda:r.checked(ref))
  sids='001 002 003 004 008 010 013 014 015 016 018 019 020 022 029 030 033 034 037 038 040 044 045 052 055 060'.split()
  rows=[dict(period='2000-01-01',native=1,source_id='FORMULAIC101:'+sid,state='HELD') for sid in sids]
  part=out/'part000.jsonl.gz';part.write_bytes(gzip.compress(b''.join(json.dumps(x).encode()+b'\n' for x in rows),mtime=0));rank=out/'ranks000.json.gz';rank.write_bytes(gzip.compress(b'{}',mtime=0))
  m=dict(old_files=[r.pin(part),r.pin(rank)])
  got,refs=r.verified_pair(m,out,0,[dict(period_id='2000-01-01',output_ids=['SHARADAR:1'])]);assert got==rows and len(refs)==2
  rejects(lambda:r.verified_pair(m,out,0,[dict(period_id='2000-01-01',output_ids=['SHARADAR:2'])]));rank.write_bytes(b'drift');rejects(lambda:r.verified_pair(m,out,0,[dict(period_id='2000-01-01',output_ids=['SHARADAR:1'])]))
 print(json.dumps(dict(exact_prefix=True,missing_half_rejected=True,gap_rejected=True,pin_drift_rejected=True,partial_byte_mismatch_rejected=True,reused_block_exact_grid=True,real_formula_execution=False)))
if __name__=='__main__':main()
