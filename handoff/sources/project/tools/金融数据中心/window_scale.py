"""Check whether revised input prices share one exact scale over each affected, formerly populated window."""
from collections import Counter,defaultdict
from decimal import Decimal,localcontext
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
from center import M,V,guard,read,sha,check,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new,acquisition
from session_replay import CAL
from normalize import connect
from quote_check import checked_manifest
from window_effect_check import PROOF as PRIOR
from window_inputs import bind
from window_effect import POLICY as BASE
from window_zip_check import REPORT as RAW

SCRIPT=Path(__file__)
OUT=WORK/'版本价格变动比例核查'/sha(SCRIPT)[:16]/PRIOR.parents[1].name
REPORT=OUT/'逐窗/比率一致性.json'
POLICY=dict(BASE,目标='用价格跨版交叉乘积和独立整数约分检查旧已出数窗口的输入是否按一致比例变化。禁止计算信号、收益或替换旧数据。',
    输入='逐年已复核的更版影响键，原始行情文本、证券编号、交易日历及两份行情之间新增期间的公司行动。',
    判断规则='ROC 查两端价格，动量查全 12 个依赖月末并另查首尾。NATR 查种子至观察日的高低收。单独比较每个价格新旧两版比例。相等仅表示精确同尺度，实际浮点和经济含义另验。',
    范围='历史试算 3 个价格项目中所有已出数且窗口至少有一项实值变化的记录。新可得和旧空值另外保留。动作时间取行情两次数据终点之间，不据此归因或核实当时可见。',
    输出='逐个受影响窗口、同尺度与否、首个不同尺度位置、公告线索及同码多版本冲突。只用于复核，不改变历史值。',
    独立验收='用十进制精确交叉乘法与整数有理数比值分别核实。复核旧值与新值成比例及反例，动量 12 月全查与首尾结论分开，核对分母及原始位置。')
def bind_sources(db):
    check(sha(PRIOR)=='c28892f02964fd48937511ba9a437bd435a6a545b39c7b1af73ad9be5003e336'
          and sha(RAW)=='dc05d932946cd898497fbceb428e9721ec1dc16e4e3881cb81e826755f6e26d8','变更证据')
    parts=[]
    for y,digest in read(PRIOR)['parts'].items():
        p=PRIOR.parent/y/'复核.json'
        f=p.parent/'影响.parquet'
        check(sha(p)==digest and sha(f)==read(p)['sha256'],'年度')
        parts.append(str(f))
    db.read_parquet(parts,hive_partitioning=False).create_view('all_imp')
    c=bind(db)
    q=db.execute
    q("create temp table target as select * from all_imp where previous='VALID'")
    q("""create temp table ids as select distinct x.id,x.old_code,x.new_code from target x join mapping using(id,old_code,new_code)""")
    check(q('select count(*),count(distinct id) from ids').fetchall()==[(228,228)],'证券分母')
    q("create temp table cal(day varchar primary key,i integer)")
    db.executemany('insert into cal values (?,?)',[(d,i) for i,d in enumerate(c['days'])])
    q("""create temp table prices as with a as (select id,i,close,high,low,closeadj from old_prices
         join ids on ticker=old_code join cal on day=date),
         b as (select id,i,close,high,low,closeadj from new_prices
         join ids on ticker=new_code join cal on day=date)
         select id,i,a.close c1,b.close c2,a.high h1,b.high h2,a.low l1,b.low l2,a.closeadj a1,b.closeadj a2
         from a join b using(id,i)""")
    check(q('select count(*)=count(distinct(id,i)) from prices').fetchall()==[(True,)],'重复')
    cuts=q('select (select max(date) from old_prices),(select max(date) from new_prices)').fetchall()[0]
    check(cuts==('2026-11-27','2026-12-11'),'窗口终点')
    actions=checked_manifest('actions',acquisition()['tables'])
    db.read_parquet(list(actions),hive_partitioning=False).create_view('events')
    hints=[list(r) for r in q("""select id,ticker,date,action,value,contraticker from events join ids on ticker=new_code
         where date>? and date<=? order by all""",list(cuts)).fetchall()]
    return c,dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,source=sha(PRIOR),
             raw=sha(RAW),calendar=sha(CAL),actions=actions,interval=list(cuts),hints=hints,eligible=False)

def scale(base,pair):
    a,b=base
    x,y=pair
    check(min(a,b,x,y)>0 and max(len(z.as_tuple().digits) for z in (a,b,x,y))<=36,'数值范围')
    dec=(a*y==b*x)
    rat=(Fraction(b)/Fraction(a)==Fraction(y)/Fraction(x))
    check(dec==rat,'尺度复算')
    return dec

def compare(db,c,inputs,file):
    q=db.execute
    days=c['days']
    pos={d:i for i,d in enumerate(days)}
    ends=list({d[:7]:i for i,d in enumerate(days)}.values())
    month={i:ends[k-12:k] for k,i in enumerate(ends) if k>=12}
    assert_same=tuple(map(Decimal,('3','9')))
    check(scale(assert_same,(Decimal(1),Decimal(3))) and
          not scale(assert_same,(Decimal(1),Decimal('3.0000000000000000001'))),'精度探针')
    hints=defaultdict(set)
    for sid,t,d,action,v,other in inputs['hints']:hints[sid].add(action)
    stats=Counter();by_event=Counter()
    grouped=defaultdict(list)
    for sid,signal,d in q('select id,purpose,d from target order by id,purpose,d').fetchall():
        grouped[sid].append((signal,d))
    with file.open('x',newline='') as out:
        write=csv.writer(out).writerow
        write(['id','lane','observation','from_day','to_day','uniform','endpoints','first_different_scale','late_hint'])
        for sid,items in grouped.items():
            rows={i:list(map(Decimal,values)) for i,*values in q('select * exclude(id) from prices where id=?',[sid]).fetchall()}
            cache={}
            categories=hints[sid]&{'split','dividend','tickerchangefrom'}
            clue='+'.join(sorted(categories)) or 'UNRESOLVED'
            for lane,d in items:
                i=pos[d]
                if lane=='NATR14':
                    a=0 if i<1007 else 1007
                    base=rows[a][:2]
                    through,bad=cache.get(a,(a-1,None))
                    for j in range(through+1,i+1):
                        obs=rows[j]
                        if bad is None and not all(scale(base,obs[k:k+2]) for k in (0,2,4)):bad=j
                    cache[a]=i,bad
                    z=i
                    end_matches='NA'
                else:
                    check(lane in ('ROC10','MOM12_1'),'类型')
                    which=(i-10,i) if lane=='ROC10' else month[i]
                    a,z=which[0],which[-1]
                    k=0 if lane=='ROC10' else 6
                    base=rows[a][k:k+2]
                    flags=[j for j in which if not scale(base,rows[j][k:k+2])]
                    bad=flags[0] if flags else None
                    end_matches='YES' if z not in flags else 'NO'
                tag='YES' if bad is None else 'NO'
                stats[lane,tag,end_matches]+=1
                by_event[lane,tag,clue]+=1
                write([sid,lane,d,days[a],days[z],tag,end_matches,days[bad] if bad is not None else '',clue])
    db.read_csv(str(file),all_varchar=True).create_view('audit')
    check(not q("""select id,purpose,d from target except all select id::int,lane,observation from audit limit 1""").fetchall()
       and q("select count(*),count(distinct(id,lane,observation)) from audit").fetchall()==[(90328,90328)],'全部目标')
    groups=[list(r) for r in q('select lane,uniform,endpoints,count(*) from audit group by all order by all').fetchall()]
    check(groups==[[*k,n] for k,n in sorted(stats.items())],'统计')
    return dict(groups=groups,by_event=[[*k,n] for k,n in sorted(by_event.items())],file=sha(file),corrected=0,eligible=False)
def run():
    guard(OUT,9<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,localcontext() as ctx:
        ctx.prec=80
        c,inputs=bind_sources(db)
        mark=save_new(OUT/'依据.json',inputs)
        if not REPORT.parent.exists():
            with TemporaryDirectory(dir=OUT) as temp:
                folder=Path(temp)
                stats=compare(db,c,inputs,folder/'窗口.csv')
                check(sha(SCRIPT)==inputs['program'],'版本')
                save_new(folder/REPORT.name,dict(binding=mark,**stats))
                folder.rename(REPORT.parent)
    d=read(REPORT)
    check(d['binding']==mark and d['file']==sha(REPORT.parent/'窗口.csv'),'读回')
    print(REPORT,sha(REPORT),d['groups'],d['by_event'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'版本价格换算复核.lock'):
        run()
