"""A09. Isolate reference results as well as active data while rebuilding historical identity."""
import argparse,subprocess,sys
from pathlib import Path
from center import M,O,guard,external_output_lock
from governance import WORK
from offline_rebuild import HIDDEN,RECOVERY
EXCLUDED=[O/x for x in HIDDEN]+[WORK/x for x in ('证券身份独立来源','证券历史区间','交易代码生效日更正层','财报修正隔离层','证券身份逐键复核','交易代码与披露时点')]
def launch(action):
    guard(RECOVERY,4<<30)
    args=['/usr/bin/sandbox-exec']
    policy='(version 1) (allow default) (deny network*)'
    if action=='build':
        for i,p in enumerate(EXCLUDED):
            args.extend(['-D',f'REF{i}={p}'])
            policy+=f' (deny file-read* (subpath (param "REF{i}")))'
    name='offline_identity.py' if action=='build' else 'offline_identity_check.py'
    with external_output_lock(M/'离线重建.lock'):
        subprocess.run(args+['-p',policy,sys.executable,'-B',str(Path(__file__).with_name(name))],check=True)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('action',choices=['build','verify'])
    launch(p.parse_args().action)
