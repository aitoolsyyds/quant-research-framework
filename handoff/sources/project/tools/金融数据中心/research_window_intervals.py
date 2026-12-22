"""Cover a statement interval with adjacent quarter, cumulative and annual SEC amounts. Audit only."""
from collections import defaultdict,Counter
from datetime import date,timedelta,datetime
import csv,json,zipfile
from decimal import Decimal
from research_revision_links import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,W)
from research_notice_fields import CF,SUB
from research_statement_review import PERIOD
from research_window_raw import ORIGINAL,REPORT as RAW_PROOF,TABLES
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'原件季度区间'
REPORT=DEST/'期间拆解.json'
POLICY=dict(BASE,目标='排查累计数是否包含窗外金额以及单独替换是否会遗漏同一窗口的其他季度。只核对基础财报毛利，不产生因子。',
 范围='已确认展示列与结构化单季及累计列分别对齐的26项，保持146个股票月末。主用与替代分开。同一CIK仅为定位条件。',
 输入='Companyfacts原始数组中us-gaap GrossProfit美元，含10-Q、10-K、修订和其他实际表单。按档号逐个回查submissions。以原始季度末及其前三个季度作为允许的回溯边界。',
 判断规则='对每个窗口按实际相邻期末构成左闭右开区间。用起止完全对应的单季、累计及年报作边，向前加、反向扣。不得使用止于窗口之后的任何边。保留全部无重复节点的简单路径。按金额合并相同分解，保留不同结果。单季和整段分别核对。首季起点为日历季度推算，异常财年单列。',
 业务边界='同申报主体不是同会计主体。跨档分拆及年度减累计只作诊断。保留缺档、多重口径、日历偏移、未核接收及真实可见性。后续比较列不能补入原时点。非唯一值不做多数选择。',
 输出='带符号的原始SEC数组位置、单季拆分、整个窗口可能金额、对应观察、实际收件与后见版本差异。单季修正、原窗口、重述窗口及同日滚动值逐项核对。',
 独立验收='每条候选路径按季度覆盖计数与十进制总金额反验，目标区间每季一次，窗外为零。跨期、冲突、迟到及不完整反例。',
 完成条件='原件定位及截止分离可重放，不对解出的数额授权使用。')
def read_windows(db):
    pins={str(ORIGINAL):'4f9cfc3a4083dab4a439211df122fa6ad72f5add1253362a9b5352ec5c7c1f79',
      str(RAW_PROOF):'3f5fc55ad8490f2bae43c96278c30601a2649901e44e606f568cd83ba18412c4',
      str(CF):'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',
      str(SUB):'ea44648ff0614a20e4cafb9d82b1db265a1e609f1c3b06f590e230d3e44db0cd'}
    for n,k,_ in TABLES:
        p=W/(n+'.parquet');pins[str(p)]=read(ORIGINAL)['files'][p.name]
        db.read_parquet(str(p)).create_view(k)
    for f,t in [('原行覆盖','o'),('逐项引用','refs')]:
        p=PERIOD.parent/(f+'.parquet');pins[str(p)]=read(PERIOD)['files'][p.name]
        db.read_parquet(str(p)).create_view(t)
    check(all(sha(Path(p))==h for p,h in pins.items()),'原件')
    return pins
def facts(cik,cf,sub):
    nm='CIK'+cik+'.json'
    a=json.loads(cf.read(nm),parse_float=Decimal)
    b=json.loads(sub.read(nm))
    check(int(a['cik'])==int(b['cik'])==int(cik),'主档')
    g=a['facts']['us-gaap']['GrossProfit']['units']['USD']
    required={x['accn'] for x in g}
    idx={}
    for name in [nm]+[s['name'] for s in b['filings']['files']]:
        r=b['filings']['recent'] if name==nm else json.loads(sub.read(name))
        for j,acc in enumerate(r['accessionNumber']):
            if acc not in required:continue
            check(acc not in idx,'多档')
            idx[acc]=(r['filingDate'][j],r['form'][j],r['acceptanceDateTime'][j],r['primaryDocument'][j],name,j)
    result=[]
    for i,x in enumerate(g):
        if not x.get('start'):continue
        begin=date.fromisoformat(x['start']);end=date.fromisoformat(x['end'])+timedelta(days=1)
        if not 75<=(end-begin).days<=381:continue
        acc=x['accn'];day,form,recv,doc,member,line=idx.get(acc,(None,)*6)
        linked=bool(recv) and (day,form)==(x['filed'],x['form'])
        result.append((i,begin,end,Decimal(x['val']),acc,x['filed'],recv,doc,member,line,x['form'],linked))
    return result
def solve(edges,lo,hi):
    links=defaultdict(dict)
    for pos,a,b,v in edges:
        links[a].setdefault((b,v),pos+1)
        links[b].setdefault((a,-v),-pos-1)
    values={}
    def search(start,visited,total,path):
        if start==hi:
            if total not in values or len(path)<len(values[total]):values[total]=path
            return
        for (end,value),token in links[start].items():
            if end in visited:continue
            search(end,visited|{end},total+value,path+[token])
    search(lo,{lo},Decimal(0),[])
    bypos={pos:(a,b,v) for pos,a,b,v in edges}
    for amount,path in values.items():
        occupancy=Counter();balance=Decimal(0)
        for token in path:
            a,b,v=bypos[abs(token)-1];sign=1 if token>0 else -1
            balance+=v*sign
            for n in range(a,b):occupancy[n]+=sign
        check(balance==amount and all(occupancy[n]==int(lo<=n<hi) for n in set(occupancy)|set(range(lo,hi))),'区间复算')
    return values
def submonths(t,n):
    y,m=divmod(t.year*12+t.month-1-n,12)
    return date(y,m+1,1)
def encode(values):
    return json.dumps([[str(x),values[x]] for x in sorted(values)],separators=(',',':'))
def exercise():
    chain=[(0,0,2,100),(1,0,1,40),(2,2,4,150)]
    check(set(solve(chain,1,4))=={210} and not solve(chain,3,4),'减累计或缺季')
    check(set(solve(chain+[(3,1,2,63)],1,4))=={210,213},'冲突')
    check(set(solve([(0,0,1,0),(1,1,2,-12)],0,2))=={-12},'零与负数')
def evaluate(db,tmp):
    q=db.execute
    rows=q("""select s.security_id,s.d,s.ticker,s.item,s.direct,s.ids,s.total,s.art_gp,s.mr_total,s.isolated_change,
       s.exposure,o.cik,r.cut,s.display_q,s.reportperiod from scoped s join o on s.item=o.idx
       join refs r on r.idx=s.item and r.security_id=s.security_id and r.d=s.d order by 1,2""").fetchall()
    original={idx:(date.fromisoformat(end)+timedelta(days=1),Decimal(x) if x else None) for idx,end,x in
        q("select idx,reportperiod,gp from o where idx in (select unnest(ids) from scoped)").fetchall()}
    check(len(rows)==146 and len(original)==165,'窗口引用')
    with zipfile.ZipFile(CF) as cf,zipfile.ZipFile(SUB) as sub:
        source={cik:facts(cik,cf,sub) for cik in sorted({r[11] for r in rows})}
    files={};evidence={}
    import contextlib
    with contextlib.ExitStack() as stack:
        for name,columns in [('receipts','cik pos begin_day end_day amount acc filed received doc member line form linked'),
            ('quarters','security_id d mode0 idx seq start_day end_day old_gp source_count state matches paths'),
            ('audit','security_id d ticker item direct mode0 exposure calendar_review state amount old_gp same_old same_art same_mr same_isolated quarter_unique quarter_match paths')]:
            files[name]=csv.writer(stack.enter_context((tmp/(name+'.csv')).open('w',newline=''))).writerow
            files[name](columns.split())
        for sid,d,ticker,item,direct,ids,total,art,mr,isolated,exposure,cik,cut,display,end in rows:
            ends=[original[i][0] for i in ids]
            check(ends==sorted(set(ends)) and len(ends)==4,'连续季度')
            boundaries=[submonths(ends[0],3*j) for j in (4,3,2,1)]+ends
            irregular=any(t!=submonths(ends[0],-3*i) for i,t in enumerate(ends))
            points={t:j-3 for j,t in enumerate(boundaries)}
            for mode in ('RECEIPT_CUTOFF','RETROSPECTIVE'):
                edges=[]
                for rec in source[cik]:
                    pos,a,b,v,acc,filed,received,doc,member,line,form,linked=rec
                    if a not in points or b not in points:continue
                    evidence[cik,pos]=(cik,pos,a,b-timedelta(days=1),*rec[3:])
                    if not linked or (mode=='RECEIPT_CUTOFF' and
                          (filed>d or datetime.fromisoformat(received.replace('Z','+00:00'))>datetime.fromisoformat(cut))):continue
                    edges.append((pos,points[a],points[b],v))
                single=matching=0
                def state(values):
                    return 'NO_PATH' if not values else ('UNIQUE' if len(values)==1 else 'CONFLICT')
                for i,idx in enumerate(ids):
                    values=solve([r for r in edges if r[2]<=i+1],i,i+1)
                    old=original[idx][1]
                    single+=len(values)==1
                    matching+=len(values)==1 and old in values
                    files['quarters']([sid,d,mode,idx,i, boundaries[i+3],ends[i]-timedelta(days=1),old,
                      sum(a==i and b==i+1 for _,a,b,_ in edges),state(values),old in values,encode(values)])
                values=solve(edges,0,4)
                amount=next(iter(values)) if len(values)==1 else None
                match=lambda x:None if x is None or x=='' or amount is None else amount==Decimal(x)
                files['audit']([sid,d,ticker,item,direct,mode,exposure,irregular,state(values),amount,total,match(total),
                              match(art),match(mr),match(isolated),single,matching,encode(values)])
        for k in sorted(evidence):files['receipts'](evidence[k])
    for name in files:
        p=tmp/(name+'.csv')
        q('create temp table '+name+' as select * from read_csv(?,header=true,all_varchar=true)',[str(p)]);p.unlink()
    check(q("select count(*),count(distinct (security_id,d,mode0)) from audit").fetchall()==[(292,292)],'覆盖')
    check(q("select count(*),count(distinct (security_id,d,mode0,idx)) from quarters").fetchall()==[(1168,1168)],'分季')
    check(not q("""select * from audit where state='UNIQUE' and same_old='True' and same_isolated='True'""").fetchall(),'单季替代差异')
    return [list(r) for r in q("""select mode0,direct,state,count(*),count(*) filter(where same_old='True'),
      count(*) filter(where same_art='True'),count(*) filter(where same_mr='True'),count(*) filter(where same_isolated='True'),
      count(*) filter(where quarter_unique='4'),count(*) filter(where calendar_review='True') from audit group by 1,2,3 order by 1,2,3""").fetchall()]
REG=[('原始事实','receipts','cik,pos'),('逐季依据','quarters','security_id,d,mode0,seq'),('期间核对','audit','security_id,d,mode0')]
def run():
    exercise()
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=read_windows(db);stats=evaluate(db,Path(tmp))
        files=persist(db,Path(tmp),REG)
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          encoding='每个金额记录一条最短复算路径。正负分别相加相减，绝对值减一为同一CIK的GrossProfit USD数组位置。',files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
