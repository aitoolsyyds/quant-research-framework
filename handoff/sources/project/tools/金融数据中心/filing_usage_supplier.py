"""Independently read the frozen supplier ZIP, validating AR and MR against historical uses and SEC evidence."""
import csv,hashlib,io,re,zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path
from center import M,V,O,guard,check,sha,read,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_ledger import USES
from filing_usage_cases import PROOF as CASES,SCOPE,LEDGER,POLICY as BASE
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'历史引用供应商原包双向核查'/sha(SCRIPT)[:16]
PROOF=OUT/'逐笔版本.json'
POLICY=dict(BASE,目标='从完整供应商压缩包重新读取历史差异使用位置。独立确认原始和重述字段，隔离结构化申报差异。',范围='所有 1265 个历史使用位置及其对应的季度或年度同期间重述记录。原表判读仅及已标案例。',独立验收='逐行读取原始 CSV，核对字典、分区、旧引用和使用位置。按非重述主键及重述的实际主键分别留痕。',完成条件='全部旧引用可追溯至压缩包原始数据行；重述版本不得被原始版本覆盖。保留日期与许可缺证。')
def run():
    guard(OUT,4<<30);ledger=read(LEDGER);cases=read(CASES);cfg=read(SCOPE)
    check(sha(CASES)=='2dab95e40deb8cfc35d58e67c4ca97d9ed0d9c31cf746cc55bea94b198ad854f' and cases['ledger']==sha(LEDGER)==cfg['ledger'] and
        cases['source']==sha(SCOPE) and sha(USES)==ledger['input'] and cases['plan']==sha(PLAN),'版本')
    mf=O/'02_标准化数据'/'fundamentals'/V/'manifest.json';meta=read(mf);task=read(M/'冻结任务.json')['fundamentals']
    f=Path(task['path']);source=sha(f)
    check(source==meta['sha256']=='62d1836aa8088f9d0acd9b843b73b86701e99a83105a011d363c155d5cd1f11c' and meta['version']==V,'冻结原包')
    observations=ledger['details'];ar=set();mr=set();reads={}
    for v in observations:
        x=v['read'];a=(x['ticker'],x['dimension'],x['date'],x['reportperiod']);b=(x['ticker'],'M'+x['dimension'][1:],x['reportperiod'])
        ar.add(a);mr.add(b)
        check(x['dimension'] in ('ARQ','ARY') and x['item'] in ('cor','revenue','gp'),'期间')
    found={};by_mr={};columns=['ticker','dimension','date','reportperiod','calendardate','fiscalperiod','lastupdated','revenue','cor','gp']
    with zipfile.ZipFile(f) as z,z.open(meta['member']) as stream:
        header=next(csv.reader([stream.readline().decode('utf-8-sig')]))
        check(header==task['fields'] and header[:5]==['ticker','dimension','calendardate','date','reportperiod'],'表头')
        names={k[0].encode() for k in ar}
        for n,line in enumerate(stream,1):
            # Non-quoted stock codes allow a fast negative test. Parse all quoted lines via CSV.
            if b'"' not in line and line.partition(b',')[0] not in names:continue
            fields=next(csv.reader([line.decode('utf-8')],strict=True))
            check(len(fields)==len(header),'原行宽度')
            d=dict(zip(header,fields));k=tuple(d[x] for x in task['pk']);b=(k[0],k[1],k[3])
            if k not in ar and b not in mr:continue
            if b in mr:
                check(b not in by_mr,'重述重复');by_mr[b]=k
            check(k not in found,'主键重复')
            found[k]=dict(ordinal=n,line=hashlib.sha256(line).hexdigest(),fields={c:d[c] for c in columns})
    check(n==meta['rows']==3245355 and ar<=found.keys() and by_mr.keys()==mr,'压缩包行数')
    with connect() as db:
        files=list(meta['files']);check(all(sha(Path(m))==meta['files'][m] for m in files),'标准化分区')
        db.read_parquet(files,hive_partitioning=False).create_view('norm')
        db.read_parquet(str(USES)).create_view('history')
        db.execute('create temp table keys(ticker varchar,dimension varchar,date varchar,reportperiod varchar)')
        db.executemany('insert into keys values(?,?,?,?)',list(found))
        rows=db.execute('select '+','.join('s.'+c for c in columns)+' from norm s join keys using(ticker,dimension,date,reportperiod)').fetchall()
        check(len(rows)==len(found) and all(all((v or '')==found[r[:4]]['fields'][c] for c,v in zip(columns,r,strict=True)) for r in rows)
            and {r[:4] for r in rows}==found.keys(),'标准化对照')
        actual=db.execute('select ordinal,item,observation_date,ticker,dimension,date,reportperiod,ar,security_id,acc from history').fetchall()
        index={r[:3]:r[3:] for r in actual}
        check(len(actual)==len(index),'历史键')
    entries=[];checked=Counter();cases_by_id={z['rid']:z['statement_value'] for z in cases['candidates']}
    for n,u in enumerate(observations):
        x=u['read'];rid=cfg['uses'][n]['rid'];key=tuple(u['key']);a=(x['ticker'],x['dimension'],x['date'],x['reportperiod'])
        b=by_mr[(x['ticker'],'M'+x['dimension'][1:],x['reportperiod'])]
        check(index[key]==(*a,x['ar'],x['security_id'],x['acc']),'引用身份')
        vals=[]
        for k,col in [(a,'ar'),(b,'mr')]:
            s=found[k]['fields'][x['item']];value=Decimal(s) if s else None
            check(value==x[col],'供应商版本金额')
            vals.append(s)
        status='NOT_IN_CASE'
        if rid in cases_by_id:
            check(x['ar']==cases_by_id[rid],'原始版本')
            status='AR_AND_MR_MATCH' if x['mr']==x['ar'] else 'AR_MATCH_MR_SEPARATE'
        checked[status]+=1
        entries.append(dict(key=list(key),rid=rid,ar=found[a]['ordinal'],mr=found[b]['ordinal'],values=vals,state=status,eligible=False))
    check(len(entries)==1265 and len({e['rid'] for e in entries})==267 and len(cases_by_id)==5,'引用')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(SCOPE),ledger=sha(LEDGER),cases=sha(CASES),uses=sha(USES),
       archive=str(f),sha256=source,manifest=sha(mf),primary=task['pk'],version_rows=list(found.values()),entries=entries,counts=dict(checked),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),len(ar),len(mr),len(found),len(entries),checked);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
