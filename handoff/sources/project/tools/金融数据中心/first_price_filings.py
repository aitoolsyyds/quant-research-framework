"""Find dated issuer filings for every first-price boundary. No ticker-only identity joins."""
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path
import json, re, zipfile

from center import M, V, check, guard, read, sha, external_output_lock
from governance import WORK, RULE, PLAN
from normalize import connect
from evidence import save_new
from first_price_history import OUT as OBS, POLICY as BASE
from first_price_history_check import OUT as REVIEW
from security_timeline import FILES
from daily_tape_identity import HASH
from sec_snapshot import PACKAGE, RECEIPT
from symbol_filings import FIELDS, FORMS

SCRIPT = Path(__file__)
OUT = WORK/'首日主体申报窗口'/sha(SCRIPT)[:16]
REPORT = OUT/'主体与申报.json'
VERSION = 'eaeeb5d388647e50'
SOURCE = OBS/VERSION/'历史代码.json'
VALIDATION = REVIEW/VERSION/'复核.json'
IN_SCOPE = sorted(set(FORMS) | {'CERTBATS','CERTNYSE','CERTAMX','8-A12G','8-A12G/A','25-NSE','40-F','40-F/A','8-A12BMEF','EFFECT'})
POLICY = dict(BASE,
    目标='从每条观察的永久证券编号检索候选申报主体。区分证券注册、交易所批准、开始交易及事后披露。',
    范围='固定 1672 个观察点，统一回查观察日前 30 天至其后 14 天。含未见报送、日期不支持和代码冲突。按证券与观察日分别登记，原件可复用。',
    输入='已独立核对的完整观察日结果，证券主档，SEC 主记录及附册，实际申报日与接收时间字符串。',
    判断规则='只按永久证券编号取 CIK 线索。代码相同不合并主体，同一主体多类股份不合并。时间窗仅用于发现原件。明确缺少提交索引和没有对应表单的区别。',
    输出='按主体及申报号保留申报成员、原始位置、接收时间、类别、与各观察的对应关系及缺证状态。',
    独立验收='从原始证券 ZIP 复核主体，从另一批 SEC 归档独立抽取整窗并比对原版。保留时刻差异和不同申报版本。',
    失败恢复='按固定来源重新检索，出现归档变化需重新冻结，绝不替换通过版本。每次仅在外盘保护下写入。')

def observations():
    check(sha(SOURCE)=='90169ce3bae854bc6ee2b427a7b9c6b2e3a83d22a4819bfe184c595042cc4098'
          and sha(VALIDATION)=='9eb95f8c6995c0993893d952f5aed79c0d204b7f103e109abac8d5f3ea9c72fd'
          and read(VALIDATION)['result']==sha(SOURCE) and read(VALIDATION)['plan']==sha(PLAN),'观察版本')
    records=read(SOURCE)['records']
    check(len(records)==len({x['id'] for x in records})==1672,'重复观察')
    m=FILES/'master.parquet'
    check(sha(FILES/'区间.json')==HASH and sha(m)==read(FILES/'区间.json')['files'][m.name], '身份')
    with connect() as db:
        rows=db.execute("""select permaticker,ticker,cik,categories,lo,hi from read_parquet(?)
               where price_role='stocks' and permaticker in (select unnest(?))""",
               [str(m),[str(r['id']) for r in records]]).fetchall()
    by_id={int(row[0]):row[1:] for row in rows}
    check(len(rows)==len(by_id)==len(records),'关联')
    groups=defaultdict(list)
    for obs in records:
        n=obs['id']
        ticker,cik,categories,lo,hi=by_id[n]
        check(ticker==obs['current'] and re.fullmatch(r'\d{10}',cik) and lo==obs['first']['date'],'首日或主体 '+str(n))
        day=obs['day']
        t=date.fromisoformat(day['date'])
        r=dict(id=n,cik=cik,symbol=obs['symbol'],ticker=ticker,classes=categories,day=str(t),first=lo,
            report=day['states']['symbol'],kibot=day['kibot'],prior=obs['prior'],previous=obs['previous_class'],
            start=str(t-timedelta(days=30)),stop=str(t+timedelta(days=14)),files=[])
        r['priority']=r['report']=='POSITIVE' and r['kibot']=='POSITIVE' and not r['prior'] and r['previous'] is None
        groups[cik].append(r)
    return groups

def extract(z,cik,cases,tasks):
    primary='CIK'+cik+'.json'
    if primary not in z.NameToInfo:
        return [primary]
    obj=json.loads(z.read(primary))
    check(int(obj['cik'])==int(cik),'CIK')
    sections=obj['filings']
    missing=[]
    for spec in [dict(name=primary)]+sections['files']:
        member=spec['name']
        check(member.startswith('CIK'+cik),'归档成员')
        if member not in z.NameToInfo:
            missing.append(member)
            continue
        f=sections['recent'] if member==primary else json.loads(z.read(member))
        length=len(f['form'])
        check(length==spec.get('filingCount',length) and all(len(f[k])==length for k in FIELDS),'目录字段')
        for i,form in enumerate(f['form']):
            if form not in IN_SCOPE:
                continue
            hits=[case for case in cases if case['start']<=f['filingDate'][i]<=case['stop']]
            if not hits:
                continue
            row={k:f[k][i] for k in FIELDS}
            acc=row['accessionNumber']
            key=cik+'-'+acc
            check(key not in tasks and re.fullmatch(r'\d{10}-\d{2}-\d{6}',acc),'申报冲突')
            tasks[key]=dict(cik=cik,member=member,ordinal=i,**row)
            for case in hits:
                case['files'].append(key)
    return missing

def run():
    guard(OUT,3<<30)
    groups=observations()
    receipt=read(RECEIPT)
    check(sha(PACKAGE)==receipt['digest'] and receipt['crc'] and sha(PACKAGE.parent/'来源.json')==receipt['source'],'原件')
    cases=[]
    tasks={}
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,events in sorted(groups.items()):
            absent=extract(z,cik,events,tasks)
            for c in events:
                c['missing_members']=absent
                c['files'].sort()
                cases.append(c)
    focus=[c for c in cases if c['priority']]
    keys={k for c in focus for k in c['files']}
    check(len(focus)==36 and len(cases)==1672,'查核分母')
    info=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,
              source=sha(SOURCE),evidence=sha(VALIDATION),master=HASH,archive=receipt['digest'],
              index=sha(RECEIPT),forms=IN_SCOPE,records=cases,tasks=tasks,eligible=False,corrected=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(REPORT,save_new(REPORT,info),len(groups),len(tasks),sum(bool(x['files']) for x in cases),
        sum(bool(x['missing_members']) for x in cases),Counter(tasks[k]['form'] for k in keys),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'首日主体申报.lock'):
        run()
