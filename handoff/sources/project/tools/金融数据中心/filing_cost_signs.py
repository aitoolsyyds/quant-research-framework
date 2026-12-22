"""Rebuild every opposite-sign cost pair from the source ZIP and locate filing candidates."""
import csv,json,re,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_adtx import PROPOSAL,ROWS,REPORT
from filing_adtx_verify import ZIP
from filing_adtx_contrast import RESULT,POLICY as BASE
from filing_shift_sources import PACKAGE,RECEIPT,SF
SCRIPT=Path(__file__)
OUT=WORK/'销售成本反号历史定位'/sha(SCRIPT)[:16]
PROOF=OUT/'全量.json'
POLICY=dict(BASE,目标='从供应商新包逐行查找原值及重述值等额反号，按财季及收入是否同时变化分组，映射旧试算和历史申报候选。',
 范围='全部财务报表，六维度。除零外同时匹配代码、实际期末和季年滚动类别。多次披露各保留一次，申报和派生引用分别计数。',
 判断规则='直接比较精确整数。披露日和期末必须独立核实，转引滚动不得当成原报。证券主档 CIK 只用于候选定位。无唯一原件不自动配对。',
 业务边界='发行人重组、主体沿革、币种、原件可用时间、营业成本定义以及多版本历史另核，禁止按符号自动修正。',
 独立验收='与全分区 SQL 结果逐键比对。以原始 CSV 数据行序号、SEC 历史索引成员和原试算引用复查。')
def census(ref):
    p=Path(ref['path'])
    check(sha(p)==ref['digest'],'包摘要')
    with zipfile.ZipFile(p) as z,z.open('fundamentals.csv') as f:
        reader=csv.reader((b.decode('utf-8-sig') for b in f))
        header=next(reader)
        indices=[header.index(v) for v in ('ticker','dimension','date','reportperiod','fiscalperiod','cor','revenue','gp')]
        hit=[];count=0;keys=defaultdict(list)
        for i,row in enumerate(reader):
            count+=1
            if row[indices[5]].startswith('-') and int(row[indices[5]]):
                keys[row[indices[0]],row[indices[1]][2],row[indices[3]],abs(int(row[indices[5]]))].append(i)
    with zipfile.ZipFile(p) as z,z.open('fundamentals.csv') as f:
        reader=csv.reader((b.decode('utf-8-sig') for b in f));check(next(reader)==header,'表头')
        pairs=defaultdict(list)
        for i,row in enumerate(reader):
            if not row[indices[5]]:continue
            key=row[indices[0]],row[indices[1]][2],row[indices[3]],abs(int(row[indices[5]]))
            if key in keys:pairs[key].append(([row[j] for j in indices],i))
    for values in pairs.values():
        for a,pos in values:
            if not a[1].startswith('AR'):continue
            for b,other in values:
                if not b[1].startswith('MR') or int(a[5])!=-int(b[5]):continue
                hit.append(dict(key=[*a[:5],b[4],a[5],b[5],a[6],b[6],a[7],b[7]],original=pos,restated=other,mr_date=b[2]))
    return count,sorted(hit,key=lambda x:x['key'])
def run():
    guard(OUT,5<<30)
    check(sha(RESULT)=='acc1c036829b2a49f5346467ce936c045055d506d58391e8ff3c7b43754ba4b2' and
       sha(PROPOSAL)=='3f6e4cbb4881ea1077219e4b43230e1c1558c86c9c328644c71b56e5b3d8fb50' and
       sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31' and
       read(REPORT)['rows']==sha(ROWS),'输入')
    raw=read(ZIP/'范围.json')['files']['snapshot']
    n,hits=census(raw)
    check(n==3245355 and [v['key'] for v in hits]==read(PROPOSAL)['opposite_sign_candidates'],'逐行反号与 SQL 差异')
    codes=sorted({v['key'][0] for v in hits})
    m=read(M.parent/'02_标准化数据'/'tickers'/V/'manifest.json')['files']
    check(all(sha(Path(k))==v for k,v in m.items()),'主档')
    with connect() as db:
        q=db.execute
        people=q("""select ticker,permaticker,currency,split_part(secfilings,'CIK=',2),name from read_parquet(?,hive_partitioning=false)
           where ticker in (select unnest(?)) and "table"='fundamentals' order by 1""",[list(m),codes]).fetchall()
        check([r[0] for r in people]==codes,'主档对照')
        pool=q("""select distinct code,dimension,date,reportperiod,security_id,observation_date,ordinal,dependency,cor,gp
          from read_parquet(?) where code in (select unnest(?)) and (reads_revenue_cor or dimension='ARY') order by 1,2,3,4,5,6""",
          [str(ROWS),codes]).fetchall()
    bycode={r[0]:r for r in people}
    days=defaultdict(set);stats=Counter();candidates=defaultdict(list);tasks={}
    for v in hits:
        t,dim,date,end,*amounts=v['key']
        _,pid,ccy,cik,name=bycode[t]
        check(re.fullmatch('[0-9]{10}',cik),'CIK')
        v.update(master_cik=cik,master_name=name,currency=ccy,master_permaticker=pid)
        v['references']=[list(r[4:]) for r in pool if r[:4]==(t,dim,date,end)]
        check(all(r[0]=='SHARADAR:'+pid and r[4]==amounts[2] and r[5]==amounts[6] for r in v['references']),'引用')
        days[cik].add(date)
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,dates in sorted(days.items()):
            member='CIK'+cik+'.json'
            if member not in z.NameToInfo:continue
            raw_cik=json.loads(z.read(member))
            check(int(raw_cik['cik'])==int(cik),'主体')
            for part in [member]+[f['name'] for f in raw_cik['filings']['files']]:
                data=raw_cik['filings']['recent'] if part==member else json.loads(z.read(part))
                for j,date in enumerate(data['filingDate']):
                    if date not in dates:continue
                    acc=data['accessionNumber'][j]
                    check(acc not in tasks,'同号')
                    tasks[acc]=dict(cik=cik,member=part,ordinal=j,**{k:data[k][j] for k in SF})
                    candidates[cik,date].append(acc)
    for v in hits:
        t,dim,date,end,fp,mfp,cor,mc,rev,mr,gp,mg=v['key']
        same=sorted(candidates[v['master_cik'],date])
        exact=[a for a in same if tasks[a]['reportDate']==end]
        v.update(same_day=same,same_end=exact,other_fiscal=fp!=mfp,revenue_changed=rev!=mr,
          paired_gp=[int(rev)-int(cor)==int(gp),int(mr)-int(mc)==int(mg)])
        state='NO_DAY' if not same else 'NO_END' if not exact else 'ONE_PERIOD' if len(exact)==1 else 'MULTIPLE'
        v['state']=state;stats[state]+=1
    summary=dict(raw=raw,scope_rows=n,keys=len(hits),codes=len(codes),days=sum(map(len,days.values())),
        periods=len({(x['key'][0],x['key'][3]) for x in hits}),dates=dict(stats),revenue=sum(x['revenue_changed'] for x in hits),
        fiscal=sum(x['other_fiscal'] for x in hits),users=sum(bool(x['references']) for x in hits),
        references=sum(len(x['references']) for x in hits),forms=dict(Counter(t['form'] for t in tasks.values())))
    rec=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,scope=sha(PROPOSAL),evidence=sha(RESULT),
       rows=sha(ROWS),master=m,index=sha(PACKAGE),hits=hits,candidates=tasks,summary=summary,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,rec),summary)
    check(read(PROOF)==rec,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
