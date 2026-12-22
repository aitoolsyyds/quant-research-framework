"""Wait exact pilot identity, true native evidence, then original45 scope queue only."""
from pathlib import Path
import sys,json,time,importlib.util
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_exact_scope02_handoff_api',H/'run.py');M=importlib.util.module_from_spec(s);s.loader.exec_module(M)
def main():
 f=json.loads((H/'HANDOFF_RELEASE.json').read_text())
 for r in f['pins']:M.E.checked(r)
 start=json.loads((H/'pilot/STARTED.json').read_text());pid=start['pid'];identity=start['identity'];assert pid==f['pilot_pid']and identity==f['pilot_identity'],'EXACT_PILOT_OWNER'
 while True:
  if(H/'pilot/FAILED.json').exists():raise RuntimeError('PILOT_FAILED_PRESERVED_NO_CONTINUE')
  live=M.R.process_identity(pid)
  if live is not None:
   assert list(live)==identity,'PILOT_IDENTITY_REUSED_NO_CONTINUE'
   time.sleep(15);continue
  if(H/'pilot/TERMINAL.json').exists():break
  raise RuntimeError('PILOT_GONE_NO_TERMINAL_UNKNOWN_NO_CONTINUE')
 p,item,owner,ctx=M.setup();r=M.E.verify_native(item,p['first_native'],ctx);t=json.loads((H/'pilot/TERMINAL.json').read_text());assert t['record']==r and t['keys']==r['keys']and t['samples']==r['samples']==16,'ACTUAL_PILOT_NATIVE_CHECK0_REQUIRED'
 M.R.write(H/'HANDOFF_ADMISSION.json',dict(status='REAL_ORIGINAL_NATIVE_CHECK0_CONTINUE_THIS45_ONLY',pilot_terminal=M.E.pin(H/'pilot/TERMINAL.json'),record=r,pid=__import__('os').getpid()),True)
 sys.argv=[str(H/'run.py'),'continue'];M.main()
if __name__=='__main__':main()
