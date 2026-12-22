"""Test harness: observe actual native opens; fail if data touched before all guards."""
from pathlib import Path
import builtins,io,json,sys,traceback,importlib.util
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H))
import worker
from dependency_kinds import kind
request=json.loads(sys.stdin.read());reads=[];old_builtin=builtins.open;old_io=io.open
# Numeric data in JSON is classified explicitly in the production manifest protocol.
def watched(original):
 def open_file(file,*args,**kwargs):
  if isinstance(file,(str,bytes,Path)):
   p=str(Path(file).resolve());mode=args[0]if args else kwargs.get('mode','r')
   if not any(x in str(mode)for x in ['w','a','x','+'])and kind(p)=='DATA':
    ready=any(e['phase']=='ALL_PURPOSE_ROLE_VERSION_DELTA_GUARDS_PASSED'for e in worker.EVENTS)
    reads.append(dict(path=p,guard_passed=ready,event_index=len(worker.EVENTS)))
    if not ready:raise RuntimeError('TRIPWIRE_DATA_BEFORE_ALL_GUARDS:'+p)
  return original(file,*args,**kwargs)
 return open_file
builtins.open=watched(old_builtin);io.open=watched(old_io)
worker.sys.stdin=io.StringIO(json.dumps(request));capture=io.StringIO();old_stdout=sys.stdout;worker.sys.stdout=capture
try:
 worker.main();status='ALLOW';error=None
except Exception as e:status='REJECT';error=repr(e);trace=traceback.format_exc()
finally:
 builtins.open=old_builtin;io.open=old_io;sys.stdout=old_stdout
out=dict(status=status,error=error,data_open_attempts=len(reads),reads=reads,events=worker.EVENTS)
if status=='ALLOW':out['actual']=json.loads(capture.getvalue())
else:out['traceback']=trace
print(json.dumps(out,ensure_ascii=False,default=str,allow_nan=False))
