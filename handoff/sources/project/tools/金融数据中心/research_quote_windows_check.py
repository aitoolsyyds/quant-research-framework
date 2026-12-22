"""Replay the entire observation overlay with independently indexed session arrays, without model outputs."""
from array import array
from itertools import accumulate
from operator import or_
from collections import Counter
from research_quote_windows import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,QR,config,VERSION,YEARS,REPORT as LEDGER,OUT as WINDOW,paths,POLICY as BASE)
from research_quote_precision import REPORT as CHECK
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'窗口逐键独立验证.json'
POLICY=dict(BASE,目标='从单日证据逐日累加，独立核对日月观察、证券、时钟、原始窗口与变化范围。',
 判断规则='按原始日历数组倒查ROC两端，按历史预热起点前推NATR，按实际月末重建动量十二项。缺值、换码、精度差异分别统计。以新资格候选并集查旧观察轴外差异。',
 输出='各用途、年度输入分布，资格候选内外键，增量变化与复核优先级。绝不授予资格或计算因子。')
def replay(db,days):
    sess={d:i for i,d in enumerate(days)}
    ends=list({d[:7]:i for i,d in enumerate(days)}.values())
    months={i:ends[k-12:k] for k,i in enumerate(ends) if k>=12}
    split=sess['2018-01-02']
    ids=[r[0] for r in db.execute('select distinct id from old').fetchall()]
    buf={i:array('H',[1])*(3*len(days)) for i in ids}
    prices=db.execute("""select id,d,same_bits,large_bits,split_state,full_state,raw_state,primary_zero,volume_state,
       identity_hint from bars semi join (select distinct id from old) using(id)""")
    risk={'ABSENT':2,'BAD_REFERENCE':4,'EXACT':0,'OTHER_DIFFERENCE':8,'OVER_ONE_PERCENT':16}
    count=0
    while True:
        chunk=prices.fetchmany(75000)
        if not chunk:break
        for i,d,eq,big,sp,full,raw,zero,volume,hint in chunk:
            flags=32*zero+64*(volume in ('REFERENCE_ZERO_ONLY','PRIMARY_ZERO_ONLY'))+128*(hint in ('HISTORY_DIFFERS','NO_INTERVAL','OVERLAP'))+512*(hint=='REVIEW')
            close=risk[sp];hlc=close
            if eq is not None:
                for bit in (2,4):
                    if not eq&bit:hlc|=16 if big&bit else 8
            pos=sess[d]*3;v=buf[i]
            check(v[pos]==1,'同证券日重复')
            for j,mode in enumerate((close,hlc,risk[full])):
                v[pos+j]=mode+flags+256*(mode in (8,16,24) and raw=='EXACT')
            count+=1
    check(count==8372334,'观察池报价分母')
    for a in buf.values():
        for start,stop in [(0,split),(split,len(days))]:
            a[start*3+1]=a[start*3]
            a[start*3+1:stop*3:3]=array('H',accumulate(a[start*3+1:stop*3:3],or_))
    alerts={(x[0],x[2],x[1]=='month'):x[10] for x in read(QR)['rows']}
    seen=Counter();stats=Counter();rows=0
    for y in YEARS[1:]:
        rec=db.execute("select id,d,monthly,a_risk,b_risk,asof_day,issue from result where left(d,4)=?",[y])
        while True:
            chunk=rec.fetchmany(50000)
            if not chunk:break
            for i,d,m,x,z,day,issue in chunk:
                a=buf[i];p=sess[d]
                if m:
                    first=0
                    for j in months[p]:first|=a[3*j+2]
                    second=None
                else:first,second=a[3*p]|a[3*(p-10)],a[3*p+1]
                check((first,second)==(x,z),'实际窗口或风险位不符')
                check(day==(d if m else days[p+1] if p+1<len(days) else '2026-01-02'),'资格日')
                check(issue==alerts.pop((i,d,m),None),'资格变化')
                if issue:seen[issue]+=1
                stats['month' if m else 'day']+=1;rows+=1
        print(y,rows,flush=True)
    check(stats=={'day':7265747,'month':346942} and sum(seen.values())+len(alerts)==4825,'观察总数')
    return dict(rows=rows,counts=dict(stats),inside=dict(seen),outside=dict(Counter(alerts.values())),bars=count)
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    files,obs,refs=paths();_,days=config()
    refs[str(LEDGER)]='dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f'
    refs[str(CHECK)]='6ab688944e149d335d2ec2eecb6cdabf6c561869031202490756291e35c11307'
    refs[str(WINDOW/'依据.json')]=read(LEDGER)['binding'];output=[]
    for y,h in read(LEDGER)['parts'].items():
        p=WINDOW/y/'核对.json';v=read(p)
        check(v['binding']==read(LEDGER)['binding'],'依据')
        refs[str(p)]=h;output.append(str(p.parent/'观察风险.parquet'))
        refs[output[-1]]=v['files']['观察风险.parquet']
    check(all(sha(Path(k))==v for k,v in refs.items()),'来源')
    with connect() as db:
        for n,p in [('old',obs),('result',output),('bars',files)]:db.read_parquet(p).create_view(n)
        check(db.execute("""select count(*),count(distinct (r.id,r.monthly,r.d)),countif(r.eligible or r.known_from is not null),
          countif((o.asof_day,o.cutoff_utc,o.identity_hint,o.a_state,o.b_state,o.a_change,o.b_change,o.a_zero,o.b_zero)
            is distinct from (r.asof_day,r.cutoff_utc,r.identity_hint,r.a_state,r.b_state,r.a_change,r.b_change,r.a_zero,r.b_zero))
          from old o join result r using(id,d,monthly)""").fetchall()==[(7612689,7612689,0,0)],'原观察')
        audit=replay(db,days)
        db.execute("""create temp view roles as select left(d,4) y,if(monthly,'MOM12_1','ROC10') purpose,
          id,a_risk risk,a_state state,a_change change_mask,issue from result union all
          select left(d,4),'NATR14',id,b_risk,b_state,b_change,issue from result where not monthly""")
        stats=[list(v) for v in db.execute("""select purpose,coalesce(y,'ALL'),count(*),count(distinct id),
           countif(state='PRESENT'),countif(state='PRESENT' and risk&7=0),countif(state='PRESENT' and risk&31=0),
           countif(state='PRESENT' and risk&16>0),countif(state='PRESENT' and risk&16>0 and risk&7=0),
           countif(state='PRESENT' and risk&128>0),countif(state='PRESENT' and risk&32>0),
           countif(change_mask>0),countif(issue is not null),countif(state='PRESENT' and risk&16>0 and risk&256>0)
           from roles group by grouping sets((purpose,y),(purpose)) order by 1,2""").fetchall()]
        check(len(stats)==36 and sum(v[2] for v in stats if v[1]=='ALL')==14878436,'按用途分母')
        doc=dict(program=sha(SCRIPT),manual=VERSION,snapshot=V,plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,
          audit=audit,columns=['purpose','year','keys','ids','present','reference_all','exact_all','large_any','large_with_all',
          'code_risk','zero','change_mask','prior_qualification_issue','large_and_raw_clue'],stats=stats,eligible=False,applied=0)
        print(REPORT,save_new(REPORT,doc),audit,[v for v in stats if v[1]=='ALL'])
        check(read(REPORT)==doc,'读回')
if __name__=='__main__':
    with external_output_lock(M/'首批日线对照.lock'):run()
