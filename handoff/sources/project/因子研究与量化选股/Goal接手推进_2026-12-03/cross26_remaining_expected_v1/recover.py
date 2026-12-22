from pathlib import Path
import sys,json,hashlib
HERE=Path(__file__).resolve().parent;PLAN=HERE.parent/'cross26_next_buckets_plan_v1'
phase,task=sys.argv[1:];assert phase in ['expected','check'];bucket=int(task.split('_')[1]);job=next(j for j in json.loads((HERE/'QUEUE.json').read_text())['jobs'] if j['bucket']==bucket)
source=PLAN/task/('build_expected.py' if phase=='expected' else 'verify.py');release=json.loads((PLAN/'RELEASE.json').read_text());ref=next(r for r in release['pins'] if r['path']==str(source));raw=source.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
exec(compile(raw,str(source),'exec'),{'__file__':str(source),'__name__':'__main__'})
