"""V3.2 stage 05: isolated historical order diagnostics on frozen keys. No label/return reader."""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
from center import check, guard, sha, M, read, write, external_output_lock
from trial_v32 import task_check, record, TARGET, TASK
from normalize import connect
from research_v3 import MOM, GP, ROC, NATR
from paired_inputs_v3 import INDEX
from research_unit_windows import REPORT as UNIT
from research_class_overlay import REPORT as OVERLAY
from research_separation_windows import REPORT as SEP
from research_separation_axis import REPORT as AXIS
from research_qualification import MASTER
from research_gp_links import REPORT as LINKS
from research_quote_windows import REPORT as LEDGER
from label_keys_v31 import REPORT as KEYS
from preregister_v31 import REPORT as PROTOCOL

SCRIPT=Path(__file__).resolve()
BASE=TARGET.parent/'V3.2历史诊断'/sha(SCRIPT)[:16]
CENSUS=M/'V3.1研究分级/d82ed369861f51cd/同池财报线索与独立覆盖.json'
EXCEPTIONS=M/'V3.1研究输入/632326ae87020821/交易所归属独验与资格例外.json'
PINS={
    INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
    UNIT:'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',
    OVERLAY:'f3b28eb8fc45a109b56cb315f00e4b29aff9e510980ce8e860de3f9017964a52',
    SEP:'7d22f6a7748f42b84ef8028eda6afc3e34ae5cdc34e2e571e09731f1150b5d24',
    AXIS:'7c52f9819cc9819c039635806209ab6bb489b6d24443c6e4a7d0e921d0f45f3d',
    MASTER:'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db',
    LINKS:'7def3fa3328677c25d0b41f1ee4d4c4c6d5c3c4e06feda4e4b86eee2cc086552',
    LEDGER:'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f',
    KEYS:'9e7bc750302169a104a4af4288db91f5af4be7bc2143ca09f5813f4fc0155c23',
    PROTOCOL:'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9',
    CENSUS:'751b404e04d245c5ded59d587f165e65a28cfc6512f80e6aae16e0499fe9f344',
    EXCEPTIONS:'f5670e079ab2b6dfda1553a5a139d8ecbffb89a696736b7030c9831cadadf6ec'}
RULES=dict(scope='2015–2025 原始观察集。历史资格未完整核实。永久 ID 为键，主档代码仅供定位，不能倒推当时名称。',
   eligibility='保留历史池全部键。GM 的错误交易所等资格异议、单位股类、分离与身份冲突只限制受影响窗口。池外争议另列，不纳入评分。',
   price='原价缺失、代码区间警报、主报价零量、两端或窗口存在超过 1% 差异、成交状态冲突、版本变化均单独留缺口。其他参照缺证与关系待查仍标记，分数只供 C 级诊断。',
   earnings='原财报分支，必须金额窗口核查、无表单或修订冲突，必要申报的接收时间不晚于截止。接收不能替代公开或供应商实际到达。无证不作主结果。',
   score='动量和ROC按端点价格比，毛利按原始精确分数。并列平均百分位，同池等权。按永久ID稳定展示。NATR不参与排名，原始数值保持冻结。',
   limits='不读取收益。等级 C 仅检查排序和覆盖。保留 HELD_CLOCK，D 隔离，未校准 B，无 A 级当期资格。')
TABLES={'long':'月末诊断','short':'每日诊断'}
def pin(p,h,pins):
    p=Path(p)
    check(sha(p)==h and pins.setdefault(str(p),h)==h,str(p))
    return str(p)

def load(db,year):
    pins={}
    for p,h in PINS.items():pin(p,h,pins)
    check(not read(PROTOCOL)['authority_to_open'] and not read(PROTOCOL)['returns_read']
          and not read(KEYS)['returns_read'] and not read(CENSUS)['returns_read'],'scope')
    def view(report,name,alias):
        p=report.parent/(name+'.parquet')
        db.read_parquet(pin(p,read(report)['files'][p.name],pins)).create_view(alias)
    pin(PROTOCOL.parent/'五榜验证规则.json',read(PROTOCOL)['files']['五榜验证规则.json'],pins)
    k=KEYS.parent/year/'分区.json'
    pin(k,read(KEYS)['pins'][str(k)],pins)
    check(not read(k)['returns_read'],'opened')
    view(k,'观察键','univ')
    r=LEDGER.parent/year/'核对.json'
    pin(r,read(LEDGER)['parts'][year],pins)
    view(r,'观察风险','prices')
    view(EXCEPTIONS,'限定用途资格修正','exceptions')
    view(UNIT,'用途影响','unit_keys')
    view(OVERLAY,'观察风险并集','class_keys')
    view(SEP,'有值核查','sep_keys')
    view(AXIS,'资格重查','axis_keys')
    view(CENSUS,'长线逐键','fiscal')
    view(LINKS,'原报时间引用','reports')
    db.read_parquet(str(MASTER)).create_view('identity0')
    paths=defaultdict(list)
    for s,m,p,h in db.execute('select source,month,result,result_sha256 from read_parquet(?) where left(month,4)=? order by month',
                                [str(INDEX),year]).fetchall():
        check(h==read(k)['pins'][p] and Path(p).stem==m,'batch')
        paths[s].append(pin(p,h,pins))
    for alias,s in [('mom',MOM),('gp',GP),('roc',ROC),('natr',NATR)]:
        check(len(set(paths[s]))==12,'batches')
        db.read_parquet(paths[s]).create_view(alias)
        check(db.execute(f"select countif(source_id is distinct from ? or release_state is distinct from 'HELD_CLOCK') from {alias}",[s]).fetchall()[0]==(0,),'held')
    return pins

def screen(db,year):
    q=db.execute
    q("""create temp table review as with k as (
       select id,d,monthly,admission, purpose from unit_keys
       union all select id,d,purpose='MOM12_1',false,purpose from class_keys
       union all select id,d,purpose='MOM12_1',false,purpose from sep_keys where route0!='LATER_SYMBOL'
       union all select id,d,monthly,true,null from axis_keys where old_selected and restriction is not null)
       select id,d,monthly,bool_or(admission) blocked,bool_or(purpose in ('MOM12_1','ROC10')) class_alert,
           bool_or(purpose='NATR14') risk_alert
       from k where left(d::varchar,4)=? group by all""",[year])
    q("""create temp table base as select u.signal_day::varchar d,u.security_id sid,u.cutoff,
       u.freq,x.ticker ticker_hint,p.identity_hint,p.asof_day,e.research_grade venue_grade,
       coalesce(e.issue,p.issue) venue_issue,coalesce(r.blocked,false) class_block,
       coalesce(r.class_alert,false) class_alert,coalesce(r.risk_alert,false) risk_alert,
       p.a_state,p.a_change,p.a_risk,p.a_zero,p.b_change,p.b_risk,p.b_zero,
       case when e.issue is not null or p.issue is not null then 'VENUE_OR_STATUS'
            when r.blocked then 'PRODUCT_CLASS' else null end pool_gap
       from univ u join prices p on u.security_id='SHARADAR:'||p.id and u.signal_day=p.d::date
        and p.monthly=(u.freq='long') and u.cutoff=p.cutoff_utc::timestamptz
       left join identity0 x on u.security_id=x.security_id
       left join exceptions e on u.security_id=e.security_id and u.signal_day=e.signal_day and u.freq=e.freq
       left join review r on r.id=p.id and r.d=p.d and r.monthly=p.monthly
       where not u.returns_opened and not u.eligibility_verified and not p.eligible""")
    check(q("""select count(*)=count(distinct(freq,d,sid)) and count(*)=(select count(*) from univ)
         and countif(a_risk is null or a_change is null or d[:4]<>?)=0 from base""",[year]).fetchall()[0]==(True,),'identity keys')
    q("""create temp view screened as select *,
       case when pool_gap is not null then pool_gap
            when class_alert then 'CLASS_WINDOW'
            when a_state!='PRESENT' or a_risk&1<>0 then 'MISSING_PRICE'
            when a_risk&128<>0 then 'IDENTITY_WINDOW'
            when a_zero or a_risk&96<>0 then 'VOLUME_REVIEW'
            when a_change<>0 then 'REVISION'
            when a_risk&16<>0 then 'PRICE_DISPUTE' end price_hold from base""")

def inputs(db,year):
    q=db.execute
    q("""create temp table report_check as with evidence as (
         select security_id,dimension,idx,min(received_from) received,
          count(*)=1 and bool_and(coalesce(not amended and not clock_conflict and subjects=1
            and accession is not null and received_from is not null,false)) ok from reports group by all),
       leg as (select security_id,d,route,cutoff,unnest(ids) idx from fiscal
          where phase='FINITE' and left(d,4)=?)
       select l.security_id as sid,d,count(*) legs,max(received) last_receipt,
        bool_and(coalesce(ok and received<=l.cutoff,false)) received_ok
        from leg l left join evidence e on e.security_id=l.security_id and e.dimension=l.route and e.idx=l.idx
        group by all""",[year])
    q("""create temp table mon as
        select s.*,coalesce(s.venue_grade,'C') diagnostic_grade, m.formula_version mom_version,g.formula_version gp_version,
         m.closeadj[1] x,m.closeadj[12] y,m.modeled_return momentum_raw,g.modeled_ratio gp_raw,g.exact,
         g.route,g.reportperiod,g.reason,g.notice_review,f.phase,f.amount_review,f.timing_review,
         rc.last_receipt,rc.received_ok,
         coalesce(price_hold,if(m.modeled_return is null,m.numerical_status,null)) mom_gap,
         case when pool_gap is not null then pool_gap when g.modeled_ratio is null then g.reason
              when g.notice_review or f.remaining<>0 or f.versions<>0 then 'VERSION_OR_NOTICE'
              when f.amount_review is distinct from 'WINDOW_AMOUNT_CHECKED' then coalesce(f.amount_review,'AMOUNT_UNKNOWN')
              when not coalesce(rc.received_ok and rc.legs=if(g.route='ARY',1,4),false) then 'RECEIPT_OR_TIME'
              when g.reportperiod is null or g.reportperiod>s.d then 'PERIOD_ERROR'
              end gp_gap
        from screened s join mom m on m.security_id=s.sid and m.observation_date=s.d and m.cutoff_utc::timestamptz=s.cutoff
        join gp g on g.security_id=s.sid and g.observation_date=s.d and g.cutoff_utc::timestamptz=s.cutoff
        join fiscal f on f.security_id=s.sid and f.d=s.d and f.cutoff=s.cutoff
        left join report_check rc on rc.sid=s.sid and rc.d=s.d
        where s.freq='long' and not f.released and f.joint_timing_grade='C'""")
    q("""create temp table dy as
        select s.*,coalesce(s.venue_grade,'C') diagnostic_grade,r.formula_version roc_version,r.lag_day,r.lag_close x,r.current_close y,
         r.modeled_roc_pct roc_raw,n.seed_date,n.formula_version risk_version,n.modeled_natr_pct held_natr,
         n.numerical_status natr_state,
         coalesce(price_hold,if(r.modeled_roc_pct is null,r.numerical_status,null)) roc_gap,
         case when pool_gap is not null then pool_gap when risk_alert then 'CLASS_WINDOW'
              when n.modeled_natr_pct is null then n.numerical_status
              when b_change<>0 or b_risk&241<>0 or b_zero then 'RISK_INPUT_REVIEW'
              else 'HELD_CLOCK' end risk_status
        from screened s join roc r on r.security_id=s.sid and r.observation_date=s.d and r.cutoff_utc::timestamptz=s.cutoff
        join natr n on n.security_id=s.sid and n.observation_date=s.d and n.cutoff_utc::timestamptz=s.cutoff
        where s.freq='short' and not r.strict_known_at_proven and not n.strict_known_at_proven""")
    for freq,table,gap in [('long','mon','mom_gap'),('short','dy','roc_gap')]:
        check(q(f"""select count(*)=count(distinct(d,sid)) and count(*)=(select count(*) from univ where freq=?)
          and countif({gap} is null and (x is null or y is null or x<=0 or y<=0 or not isfinite(y/x)))=0
          from {table}""",[freq]).fetchall()==[(True,)],'frozen keys '+freq)
    check(q("""select countif(gp_gap is null and (gp_raw is null or exact is null or not received_ok
       or last_receipt>cutoff or amount_review!='WINDOW_AMOUNT_CHECKED')) from mon""").fetchall()==[(0,)],'financial inputs')

from decimal import Decimal
from fractions import Fraction
from itertools import groupby
from functools import lru_cache

@lru_cache(150000)
def decimal_ratio(value):
    return Decimal(str(value)).as_integer_ratio()

def ratio(x,y):
    a,b=decimal_ratio(y)
    c,d=decimal_ratio(x)
    return Fraction(a*d,b*c)

def twice(vals):
    ranks={}
    order=sorted(vals,key=vals.get)
    for _,members in groupby(order,vals.get):
        ids=list(members)
        r=2*len(ranks)+len(ids)+1
        ranks.update(dict.fromkeys(ids,r))
    return ranks

def positions(vals):
    return {s:i for i,s in enumerate(sorted(vals,key=lambda k:(-vals[k],k)),1)}

def append(q,name,rows):
    if not rows:return
    cols=list(map(list,zip(*rows)))
    q('insert into '+name+' select '+','.join('unnest(?::'+('varchar' if i<2 else 'integer')+'[])' for i in range(len(cols))),cols)

def rank(db,monthly):
    q=db.execute
    table='mon' if monthly else 'dy'
    names=('m2 g2 cm2 cg2 m_pos g_pos cm_pos cg_pos eq_pos' if monthly else 'up2 down2 up_pos down_pos').split()
    q('create temp table ranks(d varchar,sid varchar,'+','.join(n+' integer' for n in names)+')')
    raw=q('select d,sid,x,y,'+('mom_gap,exact,gp_gap' if monthly else 'roc_gap,null,null')+
          ' from '+table+' order by d,sid').fetchall()
    output=[]
    for dt,chunk in groupby(raw,lambda x:x[0]):
        rows=list(chunk)
        a=twice({s:ratio(x,y) for _,s,x,y,g,_,_ in rows if g is None})
        if monthly:
            b=twice({s:Fraction(v) for _,s,_,_,_,v,g in rows if g is None})
            ids=set(a)&set(b)
            c=twice({s:a[s] for s in ids})
            e=twice({s:b[s] for s in ids})
            scores=[a,b,c,e]
            order=[positions(t) for t in scores]+[positions({s:c[s]+e[s] for s in ids})]
        else:
            b={s:2*(len(a)+1)-a[s] for s in a}
            scores=[a,b]
            order=[positions(t) for t in scores]
        metrics=scores+order
        output.extend((dt,r[1],*(m.get(r[1]) for m in metrics)) for r in rows)
        if len(output)>50000:
            append(q,'ranks',output)
            output=[]
    append(q,'ranks',output)
    dest='longboard' if monthly else 'shortboard'
    if monthly:
        fields="""count(m_pos) over w m_n,count(g_pos) over w g_n,count(eq_pos) over w paired_n,
              m2*50./nullif(m_n,0) m_score,g2*50./nullif(g_n,0) g_score,
              cm2*50./nullif(paired_n,0) cm_score,cg2*50./nullif(paired_n,0) cg_score,
              (cm2+cg2)*25./nullif(paired_n,0) eq_score"""
    else:
        fields="""count(up_pos) over w paired_n,up2*50./nullif(paired_n,0) up_score,
              down2*50./nullif(paired_n,0) down_score"""
    q(f"""create temp table {dest} as select t.*,r.* exclude (d,sid),count(*) over w pool_n,
           {fields} from {table} t join ranks r using(d,sid) window w as (partition by d)""")
    q('drop table ranks')
    check(q(f"""select count(*)=count(distinct(d,sid)) and count(*)=(select count(*) from {table})
        and countif(pool_gap is not null and paired_n>0 and {'(m_pos is not null or g_pos is not null)' if monthly else 'up_pos is not null'})=0
        from {dest}""").fetchall()==[(True,)],'rank denominator')

def materialize(db,folder,write_tables):
    q=db.execute
    q("""create temp table population as
       select 'long' freq,d,max(pool_n) total,max(m_n) m,max(g_n) g,max(paired_n) n,countif(venue_grade='D') quarantined,
       countif(pool_gap is not null) roster_review from longboard group by d union all
       select 'short',d,max(pool_n),null,null,max(paired_n),countif(venue_grade='D'),
       countif(pool_gap is not null) from shortboard group by d""")
    files={}
    for name,table,order in [('月末诊断','longboard','d,sid'),('每日诊断','shortboard','d,sid'),('逐期分母','population','freq,d')]:
        p=folder/(name+'.parquet')
        guard(p)
        if write_tables:
            q(f"copy (select * from {table} order by {order}) to ? (format parquet,compression zstd)",[str(p)])
        db.read_parquet(str(p)).create_view('checked',replace=True)
        cols=[r[0] for r in q('describe '+table).fetchall()]
        check(cols==[r[0] for r in q('describe checked').fetchall()],'column drift')
        match=' and '.join(f'a."{k}" is not distinct from b."{k}"' for k in cols if k not in order.split(','))
        check(not q(f"""select 1 from {table} a full join checked b using({order})
             where a.d is null or b.d is null or not ({match}) limit 1""").fetchall(),'readback')
        check(q(f'select count(*)=count(distinct({order})) and count(*)=(select count(*) from {table}) from checked').fetchall()==[(True,)],'distinct')
        files[p.name]=sha(p)
    return files

def run_year(year,replay):
    guard(BASE,6<<30)
    p=BASE/year
    with connect() as db:
        q=db.execute
        q("set timezone='UTC'")
        pins=load(db,year)
        header=dict(version=sha(SCRIPT),year=year,pins=pins,task=sha(TASK),rules=RULES,
                    returns_read=False,formal=False,usable=False)
        saved=None
        if p.exists():
            saved=read(p/'核对.json')
            check(all(saved[k]==v for k,v in header.items()) and len(saved['files'])==3 and
                  all(sha(p/k)==h for k,h in saved['files'].items()),'existing partition')
            if not replay:
                record('05',p/'核对.json')
                print('verified',year,flush=True)
                return
        screen(db,year)
        inputs(db,year)
        rank(db,True)
        rank(db,False)
        with TemporaryDirectory(dir=BASE) as td:
            temp=Path(td)/'block'
            temp.mkdir()
            files=materialize(db,p if saved else temp,not saved)
            stats=[list(r) for r in q("""select freq,count(*),sum(total),sum(m),sum(g),sum(n),
                min(n),countif(n<20),sum(quarantined),sum(roster_review)
                from population group by freq order by freq""").fetchall()]
            check(len(stats)==2 and stats[0][1]==12 and all(x[1]==x[8] for x in stats),'coverage')
            meta=dict(header,files=files,stats=stats,
              columns=['line','days','frozen','momentum','gross','paired','min','below20','D','membership_review'])
            if saved:check(meta==saved,'replay changed')
            else:
                write(temp/'核对.json',meta)
                guard(p)
                temp.rename(p)
            check(read(p/'核对.json')==meta,'receipt')
            record('05',p/'核对.json')
            print(year,stats,flush=True)

def main():
    with external_output_lock(M/'V3.2.lock'):
        task_check()
        guard(BASE,6<<30)
        BASE.mkdir(parents=True,exist_ok=True)
        print(BASE,flush=True)
        for year in map(str,range(2015,2026)):
            run_year(year,'--replay' in sys.argv)

if __name__=='__main__':main()
