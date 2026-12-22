from pathlib import Path
import sys,json,hashlib
H=Path(__file__).resolve().parent
if __name__=='__main__':
 assert len(sys.argv)==2
 own=Path(sys.argv[1]).resolve();plan=json.loads((H/'PLAN.json').read_text());allowed={r['paths'][m]['own']for r in plan['records']for m in['ns1','ns2']};assert str(own)in allowed
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
 from bind_expected import main
 main(own)
