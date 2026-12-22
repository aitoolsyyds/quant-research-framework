"""Rebuild the amendment matrix directly from each archived SEC JSON member."""
from pathlib import Path
from collections import Counter,defaultdict
from concurrent.futures import ProcessPoolExecutor
from decimal import Decimal
from datetime import date
from itertools import groupby
import csv,hashlib,json,zipfile,tempfile
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_facts import source,FLOW
from filing_flow_replay import label,classify,tests
from filing_amendment_matrix import PAIRS,REPORT_OUT,BOUND,FACTS,RAW,PKG,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'修订链逐项独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'全量复验.json'
POLICY=dict(BASE,独立验收='按 SEC 公司事实 ZIP 原成员独立遍历，核对全部 12 标签及位置和数值。按原始与晚报分别匹配十个直接标签的主体、申报号、起止日、表单、币种和会计语境，逐项复算候选数量、原始值、版本差异和 MR 对照。',
 业务边界='独立实现核验提取与数值比较，不构成独立数据源。仍需查附注、报表口径、主体变更和实际披露时间。')
def groups(f):
    for c,g in groupby(csv.reader(f),lambda x:x[0]):
        yield c,list(g)
def decimal(x):return Decimal(x) if x else None
def verify(rows,facts):
    count=Counter()
    for r in rows:
        (c,ticker,dim,day,end,item,acc,form,unit,ar,mr,old,begin,ns,tag,pos,amount,updated,typ,stamp,
          n,exact,distinct,loc,num,category,a,m)=r
        orig=facts[acc,end,item];new=facts[updated,end,item]
        v=classify(dim,acc,day,form,unit,decimal(ar),decimal(mr),orig)
        check(tuple(str(x) if x is not None else '' for x in v[5:])==(begin,tag,ns,pos,amount,old),
            '起点 '+str((c,ticker,day,item,v[5:],(begin,tag,ns,pos,amount,old))))
        values=[(z[-2],z[-1]) for z in new if z[:3]==(stamp,typ,unit) and z[4:7]==(begin,tag,ns)]
        nums={Decimal(x[1]) for x in values}
        check((len(new),len(values),len(nums))==(int(n),int(exact),int(distinct)),'候选数')
        check((loc,num)==(values[0] if len(values)==1 else ('','')),'位置金额')
        if not amount:result='ANCHOR_NOT_SINGLE'
        elif not new:result='NO_SAME_END'
        elif not values:result='OTHER_CONTEXT'
        elif len(nums)>1:result='CONFLICT'
        elif len(values)>1:result='DUPLICATE'
        elif Decimal(amount)==Decimal(num):result='SAME'
        else:result='CHANGED'
        check(category==result,'变化判断')
        for z,b in [(ar,a),(mr,m)]:
            flag='' if not z or not num else str(int(Decimal(z)==Decimal(num)))
            check(flag==b,'新旧数值')
        count[result]+=1
    return count
def part(args):
    i,tmp,ref=args
    guard(OUT,6<<30)
    p=FACTS/f'{i:02d}'/'逐件.json';check(sha(p)==ref['meta'],'成员分区')
    details=read(p)['details']
    data=FACTS/f'{i:02d}'/'金额.parquet';check(sha(data)==ref['file'],'明细')
    csvpath=tmp/f'{i}.csv';report=Counter();n=0
    with connect() as db:
        db.execute("""copy (select member_cik,cik,ns,tag,unit,pos,start_day,end_day,acc,filed,form,raw_value,frame,fy,fp
          from read_parquet(?) order by member_cik) to ? (header false)""",[str(data),str(csvpath)]).fetchall()
    with zipfile.ZipFile(source) as z,csvpath.open(newline='') as f,(tmp/f'chain{i}.csv').open(newline='') as g:
        fs=groups(f);qs=groups(g);x=next(fs,None);y=next(qs,None)
        for c,(digest,size,state) in sorted(details.items()):
            b=z.read('CIK'+c+'.json')
            check(hashlib.sha256(b).hexdigest()==digest and int(c)%16==i,'成员位置')
            doc=json.loads(b,parse_float=Decimal)
            declared=str(int(doc['cik'])).zfill(10) if 'cik' in doc else ''
            check(not declared or c==declared,'主体')
            src=x[1] if x and x[0]==c else []
            if src:x=next(fs,None)
            copies=Counter(tuple(v[1:]) for v in src)
            facts=defaultdict(list);n+=size
            for space,tags in doc.get('facts',{}).items():
                for name,v in tags.items():
                    if name not in FLOW:continue
                    field=label(name)
                    for currency,seq in v['units'].items():
                        for j,a in enumerate(seq):
                            rec=(declared,space,name,currency,str(j),*(str(a[k]) if a.get(k) is not None else ''
                              for k in ('start','end','accn','filed','form','val','frame','fy','fp')))
                            check(copies.pop(rec,0)==1,'原档位置 '+str((c,name,j)))
                            if field and declared and a.get('start'):
                                length=1+(date.fromisoformat(a['end'])-date.fromisoformat(a['start'])).days
                                facts[a['accn'],a['end'],field].append((a['filed'],a['form'],currency,length,
                                    a['start'],name,space,str(j),str(a['val'])))
            check(not copies and len(src)==size,'成员覆盖')
            while y and y[0]<c:
                check(y[0] not in details,'中间缺成员')
                report.update(verify(y[1],defaultdict(list)));y=next(qs,None)
            if y and y[0]==c:
                report.update(verify(y[1],facts));y=next(qs,None)
        check(not x,'残余位置')
        while y:
            check(y[0] not in details,'残余成员')
            report.update(verify(y[1],defaultdict(list)));y=next(qs,None)
    return dict(n=n,members=len(details),counts=dict(report))
def run():
    guard(OUT,10<<30)
    cfg=read(BOUND);basis=read(PKG)
    check(sha(REPORT_OUT)=='ef57dcb50c3d09a4ca40c7a8e281fbe6d6975f3084cea12d9905b8b9b690b579' and
      read(REPORT_OUT)['source']==sha(PAIRS) and read(REPORT_OUT)['binding']==sha(BOUND) and sha(source)==basis['source']
      and cfg['sources'][str(PKG)]==sha(PKG) and cfg['sources'][str(RAW)]==sha(RAW) and cfg['plan']==sha(PLAN),'依据')
    OUT.mkdir(exist_ok=True,parents=True)
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        temp=Path(tmp);args=[]
        with connect() as db:
            db.read_parquet(str(PAIRS)).create_view('pairs')
            for i,v in enumerate(read(RAW)['parts']):
                check(i==v['part'],'分区号')
                db.execute("""copy (select cik,ticker,dimension,date,reportperiod,item,acc,
                   if(amended,replace(form,'/A','')||'/A',replace(form,'/A','')),currency,ar,mr,status0,begin_day,ns,tag,pos,raw_value,
                   revised,form,filed,n_end,n_exact,n_values,new_pos,new_value,comparison,matches_ar::int,matches_mr::int
                   from pairs where cik::bigint%16=? order by cik,rid) to ? (header false)""",[i,str(temp/f'chain{i}.csv')]).fetchall()
                args.append((i,temp,v))
        totals=Counter();parts=[]
        with ProcessPoolExecutor(max_workers=3) as pool:
            for v in pool.map(part,args):
                parts.append(v);totals.update(v['counts']);print(len(parts),sum(totals.values()),flush=True)
    check(dict(totals)==read(REPORT_OUT)['counts'] and sum(totals.values())==254742 and sum(v['members'] for v in parts)==20629
      and sum(v['n'] for v in parts)==2740408,'全量')
    result=dict(policy=POLICY,program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,source=sha(REPORT_OUT),parts=parts,
        tests=tests(),counts=dict(totals),eligible=False,applied=0)
    print(save_new(PROOF,result),totals);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
