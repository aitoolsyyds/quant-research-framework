"""Independent raw archive replay of the fixed valuation-date controls."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from datetime import datetime
from zipfile import ZipFile
import csv,hashlib,io
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect
from evidence import save_new,acquisition
from form13_unit_replay import kb
from form13_valuation_dates import OUT as PRIOR,RESULT,BATCH,FOLDER,EVENTS,DATES,DAY,KB,HISTORY,REVIEW,inputs

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓估值原包回读'/sha(SCRIPT)[:16]/PRIOR.parent.name
PROOF=OUT/'原始比对.json'
def readback(tickers):
    snap=read(SNAP)
    info=acquisition()['tables']
    for t in ('stocks','actions'):
        check(sha(Path(snap[t]['path']))==info[t]['sha256'],'供应商原包')
    px={};raw=Counter();actions=defaultdict(set)
    with ZipFile(snap['stocks']['path']) as z,z.open('stocks.csv') as stream:
        check(stream.readline().decode().strip().split(',')==snap['stocks']['fields'],'股票原始字段')
        for line in stream:
            if b',2026-' not in line:continue
            code,day,*_=line.split(b',',2)
            if day.decode() not in DATES or code.decode() not in tickers:continue
            row=next(csv.reader([line.decode()],strict=True))
            key=tuple(row[:2])
            check(len(row)==10 and key not in px,'溢出或重复')
            px[key]=Decimal(row[8])
    with ZipFile(snap['actions']['path']) as z,z.open('actions.csv') as stream:
        reader=csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),strict=True)
        check(next(reader)==snap['actions']['fields'],'公司行动字段')
        for day,act,code,name,value,against,other in reader:
            if not '2026-06-30'<=day<='2026-12-31' or act not in EVENTS:continue
            for key in (code,against):
                if key in tickers:actions[key].add((day,act))
    manifest=KB/'规则与范围.json'
    check(sha(manifest)==read(KB/'核对索引.json')['binding'],'Kibot 文件清单')
    sources=read(manifest)['sources']['raw']
    independent={};bad=set()
    for ticker in tickers:
        b=(kb.BRANCH/'raw/kibot/raw'/(ticker+'.csv')).read_bytes()
        check(hashlib.sha256(b).hexdigest()==sources[ticker]['sha256'],'独立行情源')
        for line in b.splitlines():
            if b'/2026,' not in line:continue
            fields=line.decode().split(',')
            day=datetime.strptime(fields[0],'%m/%d/%Y').date().isoformat()
            if day not in DATES:continue
            o,h,l,c,v=map(Decimal,fields[1:])
            key=ticker,day
            check(key not in independent,'重复报价')
            independent[key]=c
            if not (0<l<=min(o,c)<=max(o,c)<=h and v>0 and int(v)==v):bad.add(key)
    return px,independent,bad,actions
def assess(px,parts):
    usd=all(abs(px*u-v)<=Decimal('0.5') for u,v in parts)
    k=all(abs(px*u/1000-v)<=Decimal('0.5') for u,v in parts)
    return 'B' if usd and k else 'D' if usd else 'K' if k else 'N'
def run():
    guard(OUT,4<<30)
    check(sha(RESULT)=='8cb9f7eff537a2e1b4fa2c5bbf53eee31140fbe41cce43196c64e80c5a9262cd'
          and sha(FOLDER/'日期对照.parquet')==read(RESULT)['sha256'] and
          sha(PRIOR/'条件.json')==read(RESULT)['binding'] and read(PRIOR/'条件.json')==inputs(),'试验版本')
    check(assess(Decimal('1.5'),[(1,1)])=='D' and assess(Decimal('1.5'),[(1,1),(1,3)])=='N'
          and assess(Decimal('1500'),[(1,1)])=='K','舍入边界')
    facts=read(HISTORY);facts.update(read(REVIEW/'异动申报.json'))
    parts=defaultdict(list)
    with connect() as db:
        q=db.execute
        for a,c,u,v in q('select accession_number,cusip,units,amount from read_parquet(?)',[str(BATCH/'perline.parquet')]).fetchall():
            parts[a,c].append((u,v))
        checked=q("""select accession_number,cusip,investorid,ticker,close_px,reported_qty,reported_cash,
                cash,qty from read_parquet(?)""",[str(BATCH/'checks.parquet')]).fetchall()
        raw=readback({r[3] for r in checked})
        first,second,bad,actions=raw
        totals=Counter();evidence=Counter();cross=Counter()
        expected={};companions=Counter();affected=Counter();masks=Counter()
        for a,c,i,t,close,rq,rv,v,u in checked:
            lines=parts.pop((a,c))
            n=len(lines)
            check((rq,rv)==(sum(x for x,_ in lines),sum(z for _,z in lines)),'数量')
            unit=assess(close,lines)
            alt=abs(close*rq-v)>50000+50*close and abs(rv-v)<=50000 and abs(rq-u)<=50
            masked=(abs(close*rq-rv)<=Decimal(n)/2 or abs(close*rq/1000-rv)<=Decimal(n)/2) and unit=='N'
            group='CHECK' if alt else 'AGGREGATE_ONLY' if masked else 'OTHER'
            totals[group]+=1
            doc=facts[a]
            events=actions[t]
            counts=[sum(1 for when,act in events if (when>DAY)==later and (not split or act=='split'))
                    for split in (False,True) for later in (False,True)]
            hits=[];weak=[]
            for day in DATES:
                pair=t,day
                p=first.get(pair);s=second.get(pair)
                state='MISSING' if p is None or s is None else 'INVALID' if pair in bad or p<=0 else 'SAME' if p==s else 'DIFFERENT'
                result=assess(p,lines) if state=='SAME' else 'UNTESTED'
                if day==DAY:check(result==unit and p==close,'季末价格')
                if result=='D' and unit=='N':companions[a,day,'D']+=1
                if result=='K':companions[a,day,'K']+=1
                if alt or masked:
                    evidence[group+' '+day+' '+state]+=1
                    if day<DAY and state=='DIFFERENT':
                        one=assess(p,lines);two=assess(s,lines)
                        cross[group+' '+one+' '+two]+=1
                        if one=='D' or two=='D':weak.append(day)
                    if result=='D':hits.append(day)
                expected[a,c,day]=(i,t,unit,close,group,doc['form'],doc['type'],doc['stamp'],state,p,n,result,*counts)
            if alt or masked:
                summary=affected if alt else masks
                summary['keys']+=1
                summary['prior_exact']+=any(d<DAY for d in hits)
                summary['future_exact']+=any(d>DAY for d in hits)
                summary['disputed_only']+=bool(weak and not any(d<DAY for d in hits))
                summary['prior_split']+=counts[2]>0
                summary['later_split']+=counts[3]>0
                summary['amendment']+=bool(doc['type'])
                summary['unit_'+unit]+=1
        check(not parts and len(expected)==247896,'分母')
        cur=q('select * from read_parquet(?)',[str(FOLDER/'日期对照.parquet')])
        while chunk:=cur.fetchmany(8192):
            for i,t,c,a,unit,close,group,form,amend,stamp,day,state,p,n,result,pa,la,ps,ls,d,k in chunk:
                check(expected.pop((a,c,day))==(i,t,unit,close,group,form,amend,stamp,state,p,n,result,pa,la,ps,ls),'原始交叉核查')
                check(d==companions[a,day,'D']-int(result=='D' and unit=='N') and
                      k==companions[a,day,'K']-int(result=='K'),'同一申报证据')
        check(not expected and totals=={'CHECK':841,'AGGREGATE_ONLY':61,'OTHER':40414},'核验范围')
    OUT.mkdir(parents=True,exist_ok=True)
    result=dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,source=sha(RESULT),quotes=[len(first),len(second)],
           groups=dict(totals),affected=dict(affected),aggregate_only=dict(masks),quote_coverage=dict(evidence),
           disagreement_tests=dict(cross),corrected=0,eligible=False,limits='相邻日事后诊断。报价分歧和缺失均未列为已通过。禁止用价格反推真实估值日。')
    print(PROOF,save_new(PROOF,result),affected,masks)
if __name__=='__main__':
    with external_output_lock(M/'机构持仓原包日期核验.lock'):run()
