"""Compare the original acceptance strings for every shared CIK/accession in the two SEC snapshots."""
from collections import Counter
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import sys
import tempfile
from zoneinfo import ZoneInfo
import zipfile

from center import M,V,check,sha,read,guard,external_output_lock
from evidence import save_new
from event_revision import OUT as SUP,GUIDE,settings
from event_revision_check import OUT as PROOF
from governance import WORK,RULE,PLAN
from normalize import connect
from sec_snapshot import PACKAGE

SCRIPT=Path(__file__)
OUT=WORK/'SEC跨版接收时间'/sha(SCRIPT)[:16]
NY=ZoneInfo('America/New_York')
POLICY=dict(GUIDE)
POLICY.update({
'目标':'核查 SEC 两版包相同主体及申报号的接收时间是否一致。不按版本先后自动选值。',
'范围':'两版已冻结发行人集合及每个主体所有历史成员、全表单，不仅限于公司事件。',
'输入':'两份批量 ZIP 及各自的原始成员登记，同主体按申报号匹配；时间差核验绑定真实文件。',
'输出':'逐分片计数、原件位置、变更时点、前后原文、时差及风险范围。相同时间不授予用途。',
'判断规则':'按时区解析原始 UTC 值，比较真实秒差。另验旧 UTC 的纽约当地钟表时间是否与新版去掉时区后的钟表时间相同。',
'容差':'申报号、CIK、接收瞬间不得偏移。原始字符串变化单列。两边缺失、同号多值及不可解析均不认定一致。',
'异常分类':'新增、移除、多记录、非时间字段变化、时间差、同日跨界、冬夏令时和原始时刻异常。',
'核验依据':'直接核两版 SEC ZIP 原始成员、完整列向量和申报时间头。相同上游不视作两份独立来源。',
'独立验收':'逐档案成员核原始校验、行数和起止。SQL 独立复查差异、双向抽查实际报送头和相同时间的对照。',
'修复方法':'补查正式归档原件，证明时区及当时可见时间。隔离冲突版本并回查下游来源，保留两套时间。',
'修复边界':'不能据固定小时数、跨版多数或下载日期推定正确时刻。禁止直接应用统一加减小时修复。',
'关联影响':'Q09、Q10–Q17、Q19、Q20、Q21、Q22 及时点依赖，不授权恢复任何计算或正式发布。',
'完成条件':'两边分母核实，所有共享键比较，时间冲突逐键定位。仅诊断不授予时点资格。'})
COLUMNS=['cik','accession','state','form_old','form_new','filed_old','filed_new','stamp_old','stamp_new',
         'member_old','row_old','member_new','row_new','seconds','ny_wall','day_change']

def source_rows(z,cik,meta,stats,label):
    d={}
    seen=[]
    main='CIK'+cik+'.json'
    if main not in z.NameToInfo:
        check(meta==[[cik,main,None,None]],'absent member')
        return d
    obj=json.loads(z.read(main))
    check(int(obj['cik'])==int(cik),'CIK')
    for member in [main]+[r['name'] for r in obj['filings']['files']]:
        if member not in z.NameToInfo:
            seen.append([cik,member,None,None])
            continue
        f=obj['filings']['recent'] if member==main else json.loads(z.read(member))
        size=len(f['form'])
        seen.append([cik,member,size,z.getinfo(member).CRC])
        stats[label+'_rows']+=size
        for n,(a,form,day,at) in enumerate(zip(f['accessionNumber'],f['form'],f['filingDate'],f['acceptanceDateTime'],strict=True)):
            check(a and isinstance(a,str),'missing SEC accession')
            item=(form,day,at,member,n)
            if a in d:
                stats[label+'_duplicates']+=1
                if item[:3]!=d[a][:3]:
                    stats[label+'_ambiguous']+=1
                    d[a]=('MULTIPLE',None,None,member,n)
            else:
                d[a]=item
    check(seen==meta,'member verification')
    stats[label+'_distinct']+=len(d)
    return d

def delta(x,y):
    if 'MULTIPLE' in (x[0],y[0]):
        return 'AMBIGUOUS','','',''
    if not x[2] or not y[2]:
        return 'UNKNOWN','','',''
    if x[2]==y[2]:
        return ('SAME' if x[:2]==y[:2] else 'OTHER_FIELDS'),0,False,False
    try:
        a,b=map(datetime.fromisoformat,[x[2],y[2]])
    except ValueError:
        return 'UNKNOWN','','',''
    if not a.tzinfo or not b.tzinfo:
        return 'UNKNOWN','','',''
    return ('SHIFT' if a!=b else 'REENCODED'),int((b-a).total_seconds()),(
        a.astimezone(NY).replace(tzinfo=None)==b.replace(tzinfo=None)),a.date()!=b.date()

def part(db,zips,group,ids,dest,rule):
    stats=Counter()
    inputs=[]
    for pkg in ('原包','新包'):
        path=SUP/pkg/group/'回读.json'
        check(sha(path)==read(SUP/pkg/'汇总.json')['parts'][group] and read(path)['ids']==ids,'index input')
        by_subject={}
        for row in read(path)['locations']:
            by_subject.setdefault(row[0],[]).append(row)
        inputs.append(by_subject)
    f=dest/'changes.csv'
    with f.open('x',newline='',encoding='utf-8') as w:
        out=csv.writer(w)
        out.writerow(COLUMNS)
        for c in ids:
            stats['subjects']+=1
            left,right=[source_rows(z,c,src[c],stats,label) for z,src,label in zip(zips,inputs,['old','new'])]
            for acc in left.keys()|right.keys():
                x,y=left.get(acc),right.get(acc)
                if x and y:
                    flag,seconds,wall,boundary=delta(x,y)
                else:
                    flag,seconds,wall,boundary=('REMOVED' if x else 'ADDED'),'','',''
                stats[flag]+=1
                if flag=='SAME':
                    continue
                if not x:x=('',)*5
                if not y:y=('',)*5
                out.writerow([c,acc,flag,x[0],y[0],x[1],y[1],x[2],y[2],x[3],x[4],y[3],y[4],seconds,wall,boundary])
    check(stats['old_distinct']-stats['REMOVED']==stats['new_distinct']-stats['ADDED'],'match balance')
    p=dest/'differences.parquet'
    db.execute("""copy (select * from read_csv(?,all_varchar=true,header=true,nullstr='__empty__',strict_mode=true)
        order by cik,accession) to ? (format parquet,compression zstd)""",[str(f),str(p)])
    rows=db.read_parquet(str(p))
    with f.open('r',newline='',encoding='utf-8') as h:
        raw=csv.reader(h)
        check(next(raw)==rows.columns and sorted(map(tuple,raw))==sorted(rows.fetchall()),'file rows')
    f.unlink()
    save_new(dest/'回读.json',dict(rule=rule,counts=dict(stats),file=sha(p)))

def run(trial):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    batches,cfg=settings(True)
    for new,folder in ((True,'新包'),(False,'原包')):
        head=SUP/folder/'汇总.json'
        check(read(head)['rule']==sha(head.parent/'范围.json') and read(head.parent/'范围.json')==(cfg if new else settings(False)[1]),'chain')
    rule=save_new(OUT/'规则.json',dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,
        old=sha(SUP/'原包/汇总.json'),new=sha(SUP/'新包/汇总.json'),prior=sha(PROOF/'补证回查.json')))
    parts={}
    totals=Counter()
    with zipfile.ZipFile(cfg['reference']['path']) as old,zipfile.ZipFile(PACKAGE) as new,connect() as db:
        for group,ref in batches.items():
            ids=read(ref)['ids']
            if trial and not set(ids).intersection({'0001898416','0001018724','0000763563'}):
                continue
            target=OUT/group
            if not target.exists():
                guard(OUT,4<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    part(db,[old,new],group,ids,Path(tmp),rule)
                    Path(tmp).rename(target)
            p=target/'回读.json'
            data=read(p)
            check(data['rule']==rule and data['file']==sha(target/'differences.parquet'),'verification')
            parts[group]=sha(p)
            totals.update(data['counts'])
            if trial or len(parts)%20==0:
                print(group,dict(totals),flush=True)
    if trial:
        return
    check(cfg==settings(True)[1] and set(parts)==set(batches),'scope')
    for name,label in [('原包','old'),('新包','new')]:
        ref=read(SUP/name/'汇总.json')['counts']
        check(totals[label+'_rows']==ref['checked'] and totals['subjects']==ref['issuers'] and
            totals[label+'_distinct']+totals[label+'_duplicates']==totals[label+'_rows'],'actual rows')
    print(save_new(OUT/'时点变化.json',dict(rule=rule,parts=parts,counts=dict(totals),eligible=False)),dict(totals))
if __name__=='__main__':
    with external_output_lock(M/'SEC跨版接收时间.lock'):
        check(sys.argv[1:] in ([],['--trial']),'mode')
        run('--trial' in sys.argv)
