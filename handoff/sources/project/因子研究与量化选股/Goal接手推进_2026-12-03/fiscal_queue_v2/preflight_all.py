from pathlib import Path
import json,subprocess,sys
HERE=Path(__file__).resolve().parent
ready=json.loads((HERE/'READY.json').read_bytes());config=json.loads((HERE/'config.json').read_bytes());ids=set(ready['changed79']);results=[]
for task in config['tasks']:
    if task['id'] not in ids:continue
    cmd=task['command'][:-1];cmd[4]='preflight'
    r=subprocess.run(cmd,capture_output=True,text=True,timeout=120)
    (HERE/(task['id']+'.preflight.log')).write_text(r.stdout+r.stderr)
    assert r.returncode==0,('preflight failed',task['id'])
    data=json.loads(r.stdout);assert data['numeric_body_opens']==0 and data['effects'] is False
    results.append(dict(scope=task['id'],keys=data['keys'],ready=data['ready']))
    (HERE/'preflight_progress.json').write_text(json.dumps(dict(completed=results,effects=False),ensure_ascii=False,indent=2))
assert len(results)==79
(HERE/'ALL79_PREFLIGHT.json').write_text(json.dumps(dict(status='ALL79_REAL_METADATA_PREFLIGHT_PASSED_NO_COMPUTATION',results=results,effects=False),ensure_ascii=False,indent=2))
print('ALL79 real metadata preflight passed',flush=True)
