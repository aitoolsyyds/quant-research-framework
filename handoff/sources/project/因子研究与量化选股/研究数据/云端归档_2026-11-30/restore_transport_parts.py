"""Download all listed parts beside this script; run with Python 3. Never overwrites ZIPs."""
import pathlib,json,hashlib
b=pathlib.Path(__file__).resolve().parent
m=json.loads((b/'transport_parts_manifest_v1.json').read_text())
for r in m['originals']:
 target=b/r['original_name']
 if target.exists():
  print('SKIP existing',target.name);continue
 tmp=target.with_suffix(target.suffix+'.restoring');h=hashlib.sha256();n=0
 try:
  with tmp.open('xb') as out:
   for part in sorted(r['parts'],key=lambda x:x['index']):
    p=b/part['name'];z=p.read_bytes()
    if len(z)!=part['bytes'] or hashlib.sha256(z).hexdigest()!=part['sha256']:raise ValueError('Part verification failed: '+p.name)
    out.write(z);h.update(z);n+=len(z)
  if n!=r['original_bytes'] or h.hexdigest()!=r['original_sha256']:raise ValueError('Restored ZIP verification failed')
  tmp.rename(target);print('RESTORED',target.name)
 except Exception:
  if tmp.exists():tmp.unlink()
  raise
