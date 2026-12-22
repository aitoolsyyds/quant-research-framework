"""Rebuild the monthly comparison from the actual archived choices and the vendor CSV."""
import csv,io,zipfile
from pathlib import Path
from collections import Counter
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_versions_used import ROWS,MONTH,REPORT,BIND,REF,RESULT,LINKS,CHECK,GP,GP_DOC,POLICY as BASE,scope
from filing_archive_map import PROOF as MAP
from filing_case_sources import OUT as ZIP
SCRIPT=Path(__file__)
OUT=WORK/'归档披露重述原包独立复验'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,独立验收='从归档原生月度列表和快照 ZIP 重建候选，按实际输入分别比较各季的毛利及年度披露。逐一核实选取的资产、各月组成和差额。')
def stream(cur):
    while rows:=cur.fetchmany(8192):
        yield from rows
def compare(a,b,ann):
    if b is None:return 'MISSING_KEY','MISSING_KEY',None
    status='FISCAL_LABEL' if a[0]!=b[0] else None
    flow=slice(1,2) if ann else slice(2,4)
    x=a[flow];y=b[flow]
    gross=lambda v:int(v[0]) if ann else int(v[0])-int(v[1])
    effect=gross(x)-gross(y) if all(y) else None
    return (status or ('MISSING_FIELD' if not all(y) else 'SAME' if x==y else 'DIFFERENT'),
        status or ('MISSING_FIELD' if not b[4] else 'SAME' if a[4]==b[4] else 'DIFFERENT'),effect)
def run():
    guard(OUT,4<<30)
    r=read(REPORT);ref=read(REF)
    check(sha(REPORT)=='af7d81f5ebaa3f500786394c3331a94e05a26e768efe04ae2bfae059e15ca1f3' and
        r['binding']==sha(BIND) and read(BIND)==scope() and sha(MONTH)==r['months'] and sha(ROWS)==r['rows'] and
        sha(MAP)==read(RESULT)['mapping'],'索引')
    aliases={int(n):item['candidate'] for n,item in read(MAP)['diff'].items() if item['state']=='SYMBOL'}
    monthly={};used=set();source=read(ZIP/'范围.json')['files']['snapshot']
    check(sha(Path(source['path']))==source['digest']=='62d1836aa8088f9d0acd9b843b73b86701e99a83105a011d363c155d5cd1f11c','原包')
    with connect() as db:
        q=db.execute
        for sec,day,route,anchor,annual,quarter,status in stream(q("""select security_id,observation_date,route,reportperiod,
             annual_ordinals,quarter_ordinals,release_state from read_parquet(?) where exact is not null""",[list(ref['months'])])):
            ids=annual if route=='ARY' else quarter
            check(len(ids)==len(set(ids))==({'ARY':1,'ARQ':4}[route]) and status=='HELD_CLOCK' and (sec,day) not in monthly,'选用')
            monthly[sec,day]=(route,anchor,ids);used.update(ids)
        facts={};seek=set();wanted=set()
        for n,sid,t,d,day,end,cc,*v in stream(q("""select ordinal,security_id,ticker,dimension,date,reportperiod,currency,
           fiscalperiod,gp,revenue,cor,assets from read_parquet(?)""",[ref['fact']['path']])):
            if n not in used:continue
            a=(aliases.get(n,t),d,day,end)
            b=(a[0],'M'+d[1:],end,end)
            seek.update((a,b));wanted.add(a)
            check(n not in facts,'原序号')
            facts[n]=(a,b,tuple(v),sid,t,cc)
        check(len(monthly)==210700 and len(used)==len(facts)==len(wanted)==142487,'输入')
        available={}
        with zipfile.ZipFile(source['path']) as z,io.TextIOWrapper(z.open('fundamentals.csv'),encoding='utf-8-sig',newline='') as f:
            rows=csv.reader(f,strict=True)
            h=next(rows)
            idx=[h.index(k) for k in ('fiscalperiod','gp','revenue','cor','assets')]
            check(h[:5]==['ticker','dimension','calendardate','date','reportperiod'],'顺序')
            for count,line in enumerate(rows,1):
                if len(line)!=len(h):raise ValueError('行长')
                key=(line[0],line[1],line[3],line[4])
                if key in seek:
                    check(key not in available,'重复')
                    available[key]=tuple(line[i] for i in idx)
        check(count==3245355 and wanted<=available.keys() and all(available[x[0]]==x[2] for x in facts.values()),'原披露包')
        print('raw',count,len(facts),len(seek-available.keys()),flush=True)
        issuer={}
        for t,d,day,end,sec,cc in stream(q("""select ticker,dimension,date,reportperiod,security_id,currency from read_parquet(?)
           where dimension in ('ARQ','ARY')""",[str(GP)])):
            if (t,d,day,end) in wanted:issuer[t,d,day,end]=(sec,cc)
        prior={(s,d,n):x for s,d,n,x in stream(q("""select security_id,observation_date,ordinal,comparison from read_parquet(?)
             where comparison<>'NOT_USED'""",[str(LINKS)]))}
        q('set threads=1')
        cur=q("""select security_id,observation_date,ordinal,code,ticker,dimension,date,reportperiod,currency,
          fiscalperiod,gp,revenue,cor,assets,current_fp,current_gp,current_rev,current_cor,current_assets,
          mr_fp,mr_gp,mr_rev,mr_cor,mr_assets,flow,balance,gp_diff,reads_assets,reads_gp,reads_revenue_cor,prior_flag
          from read_parquet(?) order by 1,2,3""",[str(ROWS)])
        seen=set();units=Counter();actual={}
        for row in stream(cur):
            s,d,n,t,old,dim,day,end,cc=row[:9]
            a,b,v,sec,ticker,currency=facts[n]
            route,anchor,ids=monthly[s,d]
            check((s,d,n) not in seen and n in ids and a==(t,dim,day,end) and s==sec==issuer[a][0] and
                (old,cc,dim)==(ticker,currency,route) and row[9:14]==v==row[14:19],'原键回查')
            seen.add((s,d,n))
            latest=available.get(b)
            ann=route=='ARY'
            flow,balance,effect=compare(v,latest,ann)
            flag=prior.get((s,d,n))
            check(row[19:24]==(latest or (None,)*5) and
              row[24:]==(flow,balance if anchor==end else 'NOT_USED',effect,anchor==end,ann,not ann,flag),'差额')
            units[flow]+=1
            actual.setdefault((s,d),[]).append((flow,balance if anchor==end else None,effect,n in aliases,cc!=issuer[a][1],flag))
        check(len(seen)==660964 and len(actual)==len(monthly),'行数')
        counts=Counter();matrix=Counter()
        for s,d,route,group,kind,assets,alias,unit,n,ends,diff,gross in stream(q('select * from read_parquet(?)',[str(MONTH)])):
            items=actual.pop((s,d))
            roles,balances,effects,names,currencies,flags=zip(*items)
            anchor,=[v for v in balances if v]
            status='DIFF' if 'DIFFERENT' in flags else 'FP' if 'FISCAL_LABEL' in flags else 'SAME' if 'SAME' in flags else 'OUT'
            change=roles.count('DIFFERENT')
            value=sum(effects) if all(v in ('SAME','DIFFERENT') for v in roles) else None
            outcome='HOLD' if value is None else 'CHANGED' if value else 'CANCEL' if change else 'SAME'
            check((route,group,kind,assets,alias,unit,n,ends,diff,gross)==
                (monthly[s,d][0],status,outcome,anchor,any(names),any(currencies),len(items),1,change,value),'月度归并')
            counts[kind]+=1;matrix[group,kind]+=1
        check(not actual and matrix=={(x[0],x[1]):x[2] for x in r['matrix']},'范围完整')
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(REPORT),policy=POLICY,
        raw=source,total=count,units=dict(units),months=dict(counts),missing_distinct_keys=len(seek-available.keys()),
        original_keys=len(wanted),alias_candidates=len(used&aliases.keys()),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),counts,units)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
