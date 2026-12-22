from pathlib import Path
import json,hashlib,versions
def bind(kind,field,task,stamps):
    p=Path('02-'+kind+'-receipt-'+task+'.json')
    d=json.loads(p.read_bytes())
    d['browser_events']=[]
    for t in stamps:
        [(f,j)]=[(f,json.loads(f.read_bytes())) for f in Path('events').glob('*.json') if t.encode() in f.read_bytes() and t in json.loads(f.read_bytes())['checked']]
        assert hashlib.sha256(f.read_bytes()).hexdigest()==f.stem and d['task']==j['task'] and d['program']==j['code']
        assert all(j[field][k]==d[k] for k in j[field])
        assert j['version_key']==d['version'] and versions.verify(j,versions.area())=='verified'
        d['browser_events'].append(dict(checked=j['checked'],sha256=f.stem))
    b=Path('02-'+kind+'-browser-'+task+'.json')
    if not b.exists():
        with b.open('x') as stream:json.dump(d,stream,indent=2)
    assert json.loads(b.read_bytes())==d
    print(b,hashlib.sha256(b.read_bytes()).hexdigest())
if __name__=='__main__':
    bind('personal','personal','858847d606141fe5',['03:29:54.618902','03:30:11.204099'])
