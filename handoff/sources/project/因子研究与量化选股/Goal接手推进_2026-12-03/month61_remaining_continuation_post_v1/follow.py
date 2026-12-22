"""Reuse original receipt verifier/transaction and owner-follow loop unchanged."""
from pathlib import Path
import sys,importlib.util,json,hashlib,fcntl
H=Path(__file__).resolve().parent;OLD=H.parent/'month61_native_posting_v3'
for r in json.loads((H/'RELEASE.json').read_text())['pins']:
 p=Path(r['path']);b=p.read_bytes();assert len(b)==r['bytes'] and hashlib.sha256(b).hexdigest()==r['sha256']
sys.path.insert(0,str(OLD))
s=importlib.util.spec_from_file_location('_continued_month_post_follow',OLD/'follow.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.HERE=H
if __name__=='__main__':
 with(H/'owner.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);m.main()
