"""Q01: prove complete transfer of the frozen release into the indexed partitions."""
from center import O,M,V,sha,read,check,guard,external_output_lock
from governance import RULE,WORK,SNAP,QUEUE,PLAN,DB,bind
from evidence import acquisition,commit,save_new
from pathlib import Path
from collections import defaultdict
import csv,json,sqlite3

def evidence(db,unit,state):
    row=db.execute('select evidence from work_units where id=? and version=? and state=?',(unit,RULE,state)).fetchone()
    check(row and row[0],unit+' not ready')
    ref=json.loads(row[0])
    p=Path(ref['path'])
    check(p.resolve().is_relative_to(O) and sha(p)==ref['sha256'],unit+' evidence')
    data=read(p)
    check(data['plan']==sha(PLAN) and data['snapshot']==V and data['version']==RULE and data['states'][unit]==state,unit+' drift')
    return p,data

def review():
    guard()
    proof=acquisition()
    plan=read(PLAN)
    inv=read(SNAP)
    check(plan['binding']==bind() and sha(QUEUE)==plan['artifacts'][QUEUE.name],'plan')
    with QUEUE.open(encoding='utf-8-sig') as f:
        units={r['id']:r for r in csv.DictReader(f) if r['parent']=='Q01'}
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        check(units=={k:json.loads(s) for k,s in db.execute("select id,spec from work_units where version=? and parent='Q01'",(RULE,))},'queue drift')
        a5,coverage=evidence(db,'A05','VERIFIED')
        a6,dictionary=evidence(db,'A06','VERIFIED')
        a9,restore=evidence(db,'A09','PARTIAL')
    check(len(units)==plan['partitions']==len(restore['files']),'missing units')
    check(set(proof['tables'])==set(coverage['tables'])==set(inv),'tables')
    for name,h in dictionary['files'].items():check(sha(a6.parent/name)==h,'dictionary changed')
    source=read(a6.parent/'接口和原始结构.json')['tables']
    rows=defaultdict(int)
    spans=defaultdict(list)
    cases={}
    for name,h in restore['files'].items():
        p=a9.parent/name
        check(sha(p)==h,'comparison drift')
        part=read(p)
        b,stats=part['binding'],part['metrics']
        task=units[b['unit']]
        t=task['dataset']
        original=Path(task['input'])
        check(original.resolve().is_relative_to(O/'02_标准化数据'/t/V) and
              sha(original)==b['original']==task['expected_sha256'] and b['reference']==proof['tables'][t]['manifest'],'partition binding')
        check(b['program']==restore['program'] and b['build']==restore['build'] and not stats['reference_only']
              and not stats['recovered_only'] and stats['rows']>0 and not stats['invalid_dates'],'comparison')
        check(task['id'] not in cases and task['dependency']==inv[t]['id'] and task['snapshot']==V,'task identity')
        rows[t]+=stats['rows']
        if 'date' in inv[t]['fields']:
            check(stats['first'] and stats['last'] and stats['first']<=stats['last'],'date span')
            spans[t].append((stats['first'],stats['last']))
            if b['name']!='ALL':
                check(stats['rows']==coverage['tables'][t]['years'][b['name'][5:]],'year count')
        cases[task['id']]=dict(file=name,digest=h,**stats)
    check(set(cases)==set(units),'incomplete download queue')
    for t,item in inv.items():
        guard(WORK)
        cov=coverage['tables'][t]
        check(sha(Path(item['path']))==proof['tables'][t]['sha256']==source[t]['raw_sha256']==cov['archive'],'raw file')
        check(rows[t]==proof['tables'][t]['rows']==cov['rows'] and source[t]['fields']==item['fields']==cov['fields'],'table drift')
        if 'date' in item['fields']:
            dates=cov['dates']['date']
            check((min(a for a,b in spans[t]),max(b for a,b in spans[t]))==(dates['first'],dates['last']),'table coverage')
    check(sum(rows.values())==proof['total_rows']==restore['rows']==coverage['rows'],'aggregate drift')
    path=WORK/'覆盖边界/Q01下载完整性.json'
    save_new(path,dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(Path(__file__)),
        states={k:'VERIFIED' for k in sorted(cases)},cases=cases,tables=dict(rows),rows=sum(rows.values()),
        inputs={str(p):sha(p) for p in (a5,a6,a9)},scope='仅检查冻结下载文件、字段、行数、日期范围和双向传输。市场应有记录、日期业务含义、字段质量及独立数据来源另验。'))
    commit({unit:('VERIFIED',path) for unit in cases})
    print('Q01',len(cases),sum(rows.values()),sha(path))

if __name__=='__main__':
    guard()
    with external_output_lock(M/'下载复核.lock'):review()
