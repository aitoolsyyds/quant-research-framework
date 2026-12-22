"""Reproduce an exclusive-create interruption against pinned C125 using only a temporary file."""
from importlib.util import spec_from_file_location,module_from_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from hashlib import sha256
import ast,json,sys
H=Path(__file__).resolve().parent
B=H/'review_bundle/calibrate.py'
raw=B.read_bytes()
scope=json.loads((H/'review_scope.json').read_bytes())
assert sha256(raw).hexdigest()==scope['calibrate.py']['frozen']['sha256']
m=module_from_spec(spec_from_file_location('_c126_probe',B))
exec(compile(raw,str(B),'exec'),vars(m))
original=Path.open
class Interrupted:
    def __init__(self,path,args,kwargs):self.handle=original(path,*args,**kwargs)
    def __enter__(self):return self
    def __exit__(self,*_):self.handle.close()
    def write(self,data):
        self.handle.write(data[:5])
        raise OSError('artificial interruption')
with TemporaryDirectory(dir=H) as tmp:
    dest=Path(tmp)/'READY.json'
    def displaced(path,*a,**kw):
        if path==dest:return Interrupted(path,a,kw)
        return original(path,*a,**kw)
    with patch.object(Path,'open',displaced):
        try:m.put(dest,b'{"artificial":true}')
        except OSError as e:assert str(e)=='artificial interruption'
        else:raise AssertionError('failure not surfaced')
    assert dest.read_bytes()==b'{"art'
    print('C125 final-name partial READY reproduced locally')
root=ast.parse(raw)
fn=next(n for n in root.body if isinstance(n,ast.FunctionDef) and n.name=='main')
guard=next(n for n in fn.body if isinstance(n,ast.Try))
setup=next(n for n in fn.body if isinstance(n,ast.Assign) and isinstance(n.targets[0],ast.Name)
           and n.targets[0].id=='mods')
assert setup.lineno<guard.lineno
print(f'C125 post-directory bootstrap executes before failure guard {setup.lineno} < {guard.lineno}')
