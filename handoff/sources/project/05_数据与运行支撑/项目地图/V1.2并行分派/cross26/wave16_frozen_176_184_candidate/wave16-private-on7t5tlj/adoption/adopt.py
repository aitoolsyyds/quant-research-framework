import hashlib,json,time
from pathlib import Path
p=Path(__file__).with_name('FORMAL_ACCEPTANCE.json'); data=p.read_bytes()
time.sleep(.18)
print(json.dumps(dict(path=str(p),bytes=len(data),sha256=hashlib.sha256(data).hexdigest())))
