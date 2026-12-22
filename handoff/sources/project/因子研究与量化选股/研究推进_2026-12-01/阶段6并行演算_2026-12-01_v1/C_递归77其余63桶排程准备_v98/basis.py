"""Load only the pinned predecessor's functions and its public oracle."""
from pathlib import Path
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
import json,sys

H=Path(__file__).resolve().parent
C97=H.parent/'C_递归77桶00实际演算_v97'
raw=(C97/'delivery_manifest.json').read_bytes()
assert sha256(raw).hexdigest()=='ff88479a278d13c77c987ee7f7f9800b9a9d74efed3403fc13fd0f7a6deb0608'
m=json.loads(raw)['members']
def load(file,name):
    p=C97/file;b=p.read_bytes();pin=m[file]
    assert (len(b),sha256(b).hexdigest())==(pin['bytes'],pin['sha256'])
    spec=spec_from_file_location(name,p); obj=module_from_spec(spec);sys.modules[name]=obj
    exec(compile(b,str(p),'exec'),vars(obj));return obj
oracle=load('oracle.py','oracle')
up=load('run.py','_c98_c97_predecessor')
require,sha,wire,rss,disk,save=(getattr(up,k) for k in ('require','sha','wire','rss','disk','save'))
