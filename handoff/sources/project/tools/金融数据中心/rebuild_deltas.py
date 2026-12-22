"""A09. Isolate the review-only delta set from live results while testing restoration."""
import argparse,subprocess,sys
from pathlib import Path
from center import M,O,guard,external_output_lock
from governance import WORK
from offline_rebuild import RECOVERY
from rebuild_identity import EXCLUDED
HIDE=EXCLUDED+[WORK/n for n in ['原始金额及会计主体复核','原表差异独立复核与隔离','公司事件更正影响']]
def run(action):
    guard(RECOVERY,4<<30)
    args=['/usr/bin/sandbox-exec']
    profile='(version 1) (allow default) (deny network*)'
    if action=='restore':
        for i,p in enumerate(HIDE):
            args+=['-D',f'OLD{i}={p}']
            profile+=f' (deny file-read* (subpath (param "OLD{i}")))'
    path=Path(__file__).with_name('offline_delta_'+action+'.py')
    with external_output_lock(M/'离线重建.lock'):
        subprocess.run(args+['-p',profile,sys.executable,'-B',str(path)],check=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('action',choices=['pack','restore','check']);run(p.parse_args().action)
