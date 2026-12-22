"""Replay the three dependency sets using relational calendar joins, cumulative envelopes and independent event support."""
from research_price_scale import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,VERSION,init,original,config,REPORT as SCALE,DEST as Z,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'跨窗口倍率复验.json'
POLICY=dict(BASE,独立验收='重新从日期序号和原始报价构造依赖。SQL浮点上下限与十进制逐项算法比较，独立核对极值位置、完整性与事件依据。临界点单列，不以浮点数改变精确结论。',
 容差='极值相对容差1e-12，单一倍率带宽边界101/99。极值相等的数值边界按原精确交叉乘积记录。',
 完成条件='原范围每键一次，证据未变，无越界、丢失或额外键，主算法精度与独立近似结论一致。')
def prepare(db):
    refs=init(db)
    path=Z/'范围诊断.parquet'
    check(sha(SCALE)=='435620a4b37b914a733025d9907af9267dc8a813b35047f41bb82fb52623fa34'
          and sha(path)==read(SCALE)['files'][path.name],'输入变动')
    refs.update({str(f):sha(f) for f in [SCALE,path]})
    db.read_parquet(str(path)).create_view('z')
    q=db.execute
    check(q("""select count(*),countif(z.id is null or t.id is null or z.eligible or
        (z.risk,z.changed,z.issue) is distinct from (t.risk,t.changed,t.issue)) from targets t full join z using(id,d,lane)
        """).fetchall()==[(2760567,0)],'观察键')
    _,days=config()
    q("create temp table cal as select unnest(?) d,unnest(?) i",[days,list(range(len(days)))])
    q("create temp table marks as select max(i) i,row_number() over(order by max(i)) mo from cal group by left(d,7)")
    check(days[0]=='2014-01-02' and days[1007]=='2018-01-02','种子')
    original(db)
    q("""create temp table g as select m.permaticker::int id,c.i,
          p.close::double/r.cl::double cl,p.high::double/r.hi::double hi,p.low::double/r.lo::double lo,
          p.closeadj::double/f.ref_close::double adj,
          case when coalesce(e.large_bits,0)&8=0 then 0 when e.residual&8=0 then 3-e.corroborated else 3 end cc,
          case when coalesce(e.large_bits,0)&14=0 then 0 when e.residual&e.large_bits&14=0 then 3-e.corroborated else 3 end hc
       from p join m on m.price_role='stocks' and m.ticker=p.ticker join cal c on p.date=c.d
       semi join (select distinct id from targets) t on t.id=m.permaticker::int
       left join ref r on r.ticker=p.ticker and r.date=p.date and r.flags&15=0
       left join kb_full f on f.ticker=p.ticker and f.date=p.date and f.flags&15=0
       left join event_days e on e.id=m.permaticker::int and e.d=c.d""")
    q("""create temp table needed as select z.*,i from z join cal using(d)""")
    return refs
def replay(db):
    q=db.execute
    q("""create temp table results as
          select a.id,a.i,1 lane,least(b.cl,c.cl) bottom,greatest(b.cl,c.cl) top_val,
             greatest(b.cc,c.cc) support from needed a join g b using(id,i)
          join g c on c.id=b.id and c.i=b.i-10 where a.lane=1 and b.cl>0 and c.cl>0""")
    q("""insert into results with series as (
       select id,i,if(i>=1007,1007,0) seed,
        min(if(i in (0,1007),cl,least(cl,hi,lo))) over seq bottom,
        max(if(i in (0,1007),cl,greatest(cl,hi,lo))) over seq top_val,
        max(if(i in (0,1007),cc,hc)) over seq support,
        countif(cl>0 and (i in (0,1007) or (hi>0 and lo>0))) over seq n
        from g window seq as (partition by id,(i>=1007) order by i rows unbounded preceding))
       select s.id,s.i,2,bottom,top_val,support from series s join needed a using(id,i)
       where a.lane=2 and n=s.i-seed+1""")
    q("""insert into results select a.id,a.i,3,min(g.adj),max(g.adj),0 from needed a
        join marks t on t.i=a.i cross join range(1,13) as r(n)
        join marks b on b.mo=t.mo-r.n join g on g.id=a.id and g.i=b.i
        where a.lane=3 group by a.id,a.i having countif(g.adj>0)=12""")
    q("""create temp table verified as select a.*,x.bottom,x.top_val,x.support,
       list_extract([l.cl,l.hi,l.lo,l.adj],1+a.small_pos%4) lval,
       list_extract([h.cl,h.hi,h.lo,h.adj],1+a.big_pos%4) hval
       from needed a join results x using(id,i,lane) join g l on l.id=a.id and l.i=a.small_pos//4
       join g h on h.id=a.id and h.i=a.big_pos//4""")
    stats=q("""select lane,count(*),count(distinct (id,d)),countif(support is distinct from event_support),
       countif(lval is null or hval is null or abs(bottom/lval-1)>1e-12 or abs(top_val/hval-1)>1e-12),
       countif(bottom<=0 or top_val<bottom or case category
         when 1 then top_val/bottom>1+1e-12 when 2 then top_val/bottom>101/99+1e-12
         when 3 then top_val/bottom<101/99-1e-12 else true end),
       countif(abs(top_val/bottom-101/99)<=1e-12),countif(abs(top_val/bottom-1)<=1e-12 and category<>1)
       from verified group by lane order by lane""").fetchall()
    check([v[:6] for v in stats]==[(1,741672,741672,0,0,0),(2,1951303,1951303,0,0,0),
                                   (3,67592,67592,0,0,0)],str(stats))
    return [list(v) for v in stats]
def run():
    guard(OUT,10<<30)
    with connect() as db:
        refs=prepare(db);stats=replay(db)
        doc=dict(snapshot=V,manual=VERSION,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),source=refs,policy=POLICY,
            columns=['lane','total','unique','support_error','endpoint_error','band_error','near_band','near_equal_nonexact'],
            stats=stats,eligible=False,applied=0)
        OUT.mkdir(exist_ok=True,parents=True)
        print(REPORT,save_new(REPORT,doc),stats)
        check(read(REPORT)==doc,'复验回读')
if __name__=='__main__':
    with external_output_lock(M/'首批倍率核对.lock'):run()
