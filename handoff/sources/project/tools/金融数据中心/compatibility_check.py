"""Compare A11 to the original offline restore and its immutable per-partition proofs."""
from pathlib import Path
import hashlib,json,copy
from center import O,M,V,guard,check,sha,read,external_output_lock
from governance import RULE,WORK,SNAP,PLAN
from evidence import save_new
from normalize import connect
from offline_rebuild import RECOVERY,revision
from compatibility_rebuild import SCOPE,REPORT,OUT as BUILD,scope,POLICY,SOURCE
SCRIPT=Path(__file__)
OUT=WORK/'兼容性独立复验'/sha(SCRIPT)[:16]
PROOF=OUT/'逐项复验.json'
PRIOR=RECOVERY/revision()/'核对-e0a7d6b347e2880a/离线数据比对.json'
def validate(doc,cfg,k,ref):
    worker=doc['worker'];meta=doc['manifest'];spec=cfg['sources'][k]
    check(doc['binding']==worker['scope']==sha(SCOPE) and worker['table']==k and not doc['eligible'],'版本')
    check(worker['source_access']==worker['network']=='DENIED' and worker['venv_isolated'] is True and
        worker['executable']==read(SOURCE/'bundle.json')['interpreter'],'环境')
    check(worker['version']==RULE and worker['snapshot']==V and worker['engine']==cfg['duckdb'] and worker['sqlite']==cfg['sqlite'],'运行时')
    check(hashlib.sha256(json.dumps(meta,ensure_ascii=False,indent=2).encode()).hexdigest()==worker['build'],'清单摘要')
    check(meta['binding']==ref['binding'] and meta['parts'].keys()==ref['parts'].keys()
      and len(doc['result'])==worker['parts']==len(ref['parts']),'重建版本')
    check({x['key'] for x in doc['result'].values()}==set(ref['parts']),'分区完整')
    for name,x in doc['result'].items():
        key=x['key']
        check(x['reference_only']==x['recovered_only']==0 and cfg['pins'][name]==x['input'] and
            x['rows']==meta['parts'][key]['rows']==ref['parts'][key]['rows'],'非等价')
    check(sum(n for g,n in worker['groups'])==spec['rows']==sum(x['rows'] for x in doc['result'].values())
      and len(worker['probes'])==4 and all(a['n']>0 for a in worker['probes']),'读取覆盖')
def regression(doc,cfg,k,ref):
    tests=[('network','worker','network','ALLOW'),('old','worker','source_access','ALLOW'),('site','worker','venv_isolated',False),
        ('version','worker','snapshot','none'),('engine','worker','engine','unavailable'),('build','worker','build',''),
        ('missing','worker','parts',0),('group','worker','groups',[]),('lookup','worker','probes',[])]
    for tag,section,field,value in tests:
        trial=copy.deepcopy(doc);trial[section][field]=value
        try:validate(trial,cfg,k,ref)
        except ValueError:continue
        raise AssertionError(tag)
    for field in ('rows','reference_only','recovered_only','input'):
        trial=copy.deepcopy(doc);next(iter(trial['result'].values()))[field]=None
        try:validate(trial,cfg,k,ref)
        except ValueError:continue
        raise AssertionError(field)
    return len(tests)+4
def query(db,files,k,worker,info):
    db.read_parquet(files,hive_partitioning=False).create_view('prior',replace=True)
    key={'fundamentals':'dimension','descriptions':'"table"','tickers':'"table"'}.get(k,'left(date,4)')
    groups=db.execute(f'select {key},count(*) from prior group by 1').fetchall()
    check(dict(groups)==dict(worker['groups']) and len(groups)==len(worker['groups']),'分组')
    where=' and '.join(f'"{j}"=?' for j in info['pk'])
    for t in worker['probes']:
        check(len(t['key'])==len(info['pk']) and None not in t['key'],'主键')
        values=db.execute('select * from prior where '+where+' order by all',t['key']).fetchall()
        check(len(values)==t['n'] and hashlib.sha256(json.dumps(values).encode()).hexdigest()==t['digest'],'主键内容')
    return dict(groups=len(groups),keys=len(worker['probes']))
def run():
    guard(OUT,6<<30);cfg=read(SCOPE);summary=read(REPORT);prior=read(PRIOR);inv=read(SNAP)
    check(sha(SCOPE)=='a80b4d4ff261d0e9fa2c8eb15f28590f2b502ea77a302396f26e57282ec05555' and cfg==scope()
        and summary['binding']==sha(SCOPE) and set(summary['files'])==set(cfg['sources'])==set(inv),'冻结')
    base=PRIOR.parent.parent;old=base/'重建清单.json'
    check(sha(PRIOR)=='4d61c478689746f88d1d4f324623d0dbab8ecba5e7c5fd35ac407e998ac7dadb' and
      prior['build']==sha(old) and prior['plan']==cfg['plan'] and prior['version']==RULE and
      prior['snapshot']==V and prior['source_only']==prior['recovered_only']==0,'既有全表比对')
    pins=dict(cfg['pins']);previous=dict(prior['files']);details={};total=0
    with connect() as db:
        for k,h in summary['files'].items():
            p=BUILD/(k+'.json');f=base/k/'rebuild.json';ref=read(f);doc=read(p)
            check(sha(p)==h and sha(f)==read(old)['tables'][k] and sha(Path(inv[k]['path']))==ref['binding']['archive'],'原始绑定')
            validate(doc,cfg,k,ref)
            if k=='descriptions':tests=regression(doc,cfg,k,ref)
            paths=[]
            for name,rec in doc['result'].items():
                key=rec['key'];e=ref['parts'][key];file=base/k/e['file'];z=PRIOR.parent/(k+'-'+key+'.json')
                check(sha(z)==previous.pop(z.name) and read(z)['binding']['recovered']==sha(file)==e['sha256']
                     and sha(Path(name))==pins.pop(name)==read(z)['binding']['original'],'重建分区')
                check(read(z)['metrics']=={n:v for n,v in rec.items() if n not in ('input','key')},'行数与日期')
                total+=rec['rows'];paths.append(str(file))
            details[k]=dict(source=h,previous=sha(f),parts=len(paths),**query(db,paths,k,doc['worker'],inv[k]))
            print(k,total,flush=True)
    check(not pins and not previous and tests==13 and len(details)==14 and total==205208582 and
        sum(d['parts'] for d in details.values())==255 and sum(d['keys'] for d in details.values())==56,'完整')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),scope=sha(SCOPE),plan=sha(PLAN),version=RULE,snapshot=V,
        prior=sha(PRIOR),details=details,rows=total,tests=tests,eligible=False,applied=0)
    print(save_new(PROOF,result),tests);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'离线重建.lock'):run()
