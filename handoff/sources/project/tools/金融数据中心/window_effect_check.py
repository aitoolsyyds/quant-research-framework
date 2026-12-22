"""Reconstruct daily and monthly input transitions with direct relational joins and running counts."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
from center import M, V, read, sha, check, guard, external_output_lock
from governance import PLAN, RULE, WORK
from normalize import connect
from window_effect import OUT as SOURCE, pin, POLICY as BASE
from window_inputs import bind
from window_zip_check import REPORT as RAW
from evidence import save_new

SCRIPT=Path(__file__)
OUT=WORK/'历史输入变化独立重建'/sha(SCRIPT)[:16]/SOURCE.parent.name
PROOF=OUT/'独立重建.json'
POLICY=dict(BASE,目标='从同版主档和两份实际价格分区重新匹配全部历史研究窗口。不读取先前的逐日数值标记作为输入。',
    判断规则='按可见行数、连续交易日序号和种子判定前缀。逐个核三个价格窗口的更版差异。读回真实试算核对旧状态及所有受影响证券。',
    输出='按永久编号及旧状态保留受影响的记录数、首末时间和命中窗口。分开数值变化和完整性变化。仅限重查，未授予交易或补齐资格。')

def flat(db,query):
    return [list(v) for v in db.execute(query).fetchall()]

def truth(db,c):
    q=db.execute
    q("create temp table days(d varchar primary key,i smallint,seed smallint)")
    db.executemany("insert into days values (?,?,?)",[(d,i,0 if i<1007 else 1007) for i,d in enumerate(c['days'])])
    q("create temp table raw(id integer,i smallint,f utinyint)")
    for y in range(2014,2026):
        q("""insert into raw with earlier as (
            select id,date,close,high,low,closeadj from old_prices join mapping on ticker=old_code where date between ? and ?),
           later as (
            select id,date,close,high,low,closeadj from new_prices join mapping on ticker=new_code where date between ? and ?)
           select coalesce(a.id,b.id),i,case when a.close is null then 2 when b.close is null then 1 else
              3 + if(a.close::double!=b.close::double,4,0) +
              if(a.high::double!=b.high::double or a.low::double!=b.low::double,8,0) +
              if(a.closeadj::double!=b.closeadj::double,16,0) end
           from earlier a full join later b using(id,date) join days on d=coalesce(a.date,b.date)""",
            [str(y)+'-01-01',str(y)+'-12-31']*2)
    summary=flat(db,"select f,count(*) from raw group by 1 order by 1")
    check(summary==[row for row in read(RAW)['flags'] if row[0]>0],'对比')
    q("""create temp table length_check as select id,i,f,
         countif(f&1=1) over w as n1, countif(f&2=2) over w as n2,
         countif(f&1=1) over win as recent1, countif(f&2=2) over win as recent2
         from raw window w as (partition by id,i>=1007 order by i rows unbounded preceding),
         win as (partition by id order by i range between 14 preceding and current row)""")
    q("""create temp table affected as select id,(i>=1007) late,min(i) first_hit from raw where f&12<>0 group by all""")
    q("""create temp table front as select id,(i>=1007) late,
         coalesce(max(i) filter(where f&1=1 and n1=i+1-if(i>=1007,1007,0)),-1) a,
         coalesce(max(i) filter(where f&2=2 and n2=i+1-if(i>=1007,1007,0)),-1) b
         from length_check group by all""")
    return summary

def work(db,files,year,folder):
    q=db.execute
    for lane in ['price188','price77','month56']:
        rows=[v for v in files.values() if v['month'][:4]==year and v['lane']==lane]
        for flag,key in (('k','scope'),('v','output')):
            db.read_parquet([r[key]['path'] for r in rows],hive_partitioning=False).create_view(flag+lane,replace=True)
        check(not q(f"""select security_id,observation_date from k{lane} except all
              select security_id,observation_date from v{lane} limit 1""").fetchall(),'真实候选')
    q("""create or replace temp table daily as
          with observed as (select split_part(r.security_id,':',2)::int id,d,i,seed,r.numerical_status oldr,
           n.numerical_status oldn,r.lag_day lagdate,r.modeled_roc_pct is not null rv,n.modeled_natr_pct is not null nv,
           n.first_missing_day miss,n.seed_date start_day from vprice188 r join vprice77 n using(security_id,observation_date)
           join days on d=observation_date)
          select o.*,m.old_code,m.new_code,x.f currentf,y.f lagf,x.recent1,x.recent2,
          coalesce(g.a,-1) stop1,coalesce(g.b,-1) stop2,
          (coalesce(x.f,0)&coalesce(y.f,0)&1)=1 old_roc,
          case when m.new_code is null then 'NO_MASTER' when coalesce(x.f,0)&coalesce(y.f,0)&2=2 then 'READY' else 'MISSING' end newr,
          case when m.new_code is null then 'NO_MASTER' when coalesce(g.b,-1)<seed then 'MISSING_SEED'
              when g.b<o.i then 'BROKEN_PREFIX' when o.i-seed<14 then 'WARMUP' else 'READY' end newn,
          ((coalesce(x.f,0)|coalesce(y.f,0))&4<>0)::int rc,coalesce(first_hit<=o.i,false)::int nc
          from observed o join mapping m using(id)
          left join length_check x on o.id=x.id and x.i=o.i
          left join raw y on o.id=y.id and y.i=o.i-10
          left join affected z on z.id=o.id and z.late=(o.i>=1007)
          left join front g on g.id=o.id and g.late=(o.i>=1007)""")
    bad=q("""select count(*) from daily e join days l on l.i=e.i-10 join days s on s.i=e.seed
          left join days b on b.i=greatest(e.seed,e.stop1+1)
          where lagdate<>l.d or start_day<>s.d or rv<>old_roc or rv<>(oldr='VALID')
          or oldn<>case when stop1<e.seed then 'MISSING_SEED' when stop1<e.i then 'BROKEN_PREFIX'
              when e.i-e.seed<14 then 'WARMUP' else 'VALID' end or nv<>(oldn='VALID')
          or miss is distinct from if(stop1<e.i,b.d,null)""").fetchall()[0][0]
    check(bad==0,'旧窗口错误 '+str((year,bad)))
    q("""create or replace temp table monthly as
        with months as (select left(d,7) ym, max(i) j, row_number() over(order by left(d,7)) slot from days group by 1),
        m as (select split_part(security_id,':',2)::int id,observation_date d,slot,numerical_status prior,
          modeled_return is not null has_value from vmonth56 join months on left(observation_date,7)=ym),
        expanded as (select m.id,m.d,m.prior,m.has_value,count(*) terms,countif((f&1)=1) oldcount,countif((f&2)=2) newcount,
        max(if(f&16<>0,1,0)) changed from m join months h on h.slot between m.slot-12 and m.slot-1
        left join raw t on t.id=m.id and h.j=t.i group by all)
        select e.*,old_code,new_code,case when new_code is null then 'NO_MASTER' when newcount=12 then 'READY' else 'MISSING' end current_state
        from expanded e join mapping using(id)""")
    check(not q("select * from monthly where terms<>12 or has_value<>(oldcount=12) or has_value<>(prior='VALID') limit 1").fetchall(),'月末')
    stats=dict(roc=flat(db,'select oldr,newr,rc,count(*) from daily group by all order by all'),
        natr=flat(db,'select oldn,newn,nc,count(*) from daily group by all order by all'),
        diagnostic=flat(db,"""select seed=0,coalesce(recent1=15,false),coalesce(recent2=15,false),count(*) from daily
            where oldn='MISSING_SEED' group by all order by all"""),
        momentum=flat(db,'select prior,current_state,changed,count(*) from monthly group by all order by all'))
    dest=folder/'影响.parquet'
    q("""create or replace temp table scope as select * from (
       select 'ROC10' purpose,id,old_code,new_code,d,oldr as previous,newr as present,rc difference from daily
       union all select 'NATR14',id,old_code,new_code,d,oldn,newn,nc from daily
       union all select 'MOM12_1',id,old_code,new_code,d,prior,current_state,changed from monthly)
       where difference=1 or present='NO_MASTER' or (previous='VALID')<>(present='READY')""")
    q("copy (select * from scope order by purpose,id,d) to ? (format parquet,compression zstd)",[str(dest)])
    db.read_parquet(str(dest)).create_view('saved',replace=True)
    for a,b in [('scope','saved'),('saved','scope')]:
        check(not q(f"select * from {a} except all select * from {b} limit 1").fetchall(),'影响反查')
    return stats,sha(dest)

def run():
    guard(OUT,13<<30)
    p=SOURCE/'窗口复查.json'
    doc=read(p)
    c,prior=pin()
    check(sha(p)=='be8f02908b3c76ab0fefd70f44d858ae5451a58a7e6048a1dfa2a96e4e8f7027' and doc['binding']==sha(SOURCE/'范围.json')
          and prior==read(SOURCE/'范围.json'),'前置')
    OUT.mkdir(parents=True,exist_ok=True)
    key=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,version=RULE,snapshot=V,source=sha(p)))
    with connect() as db:
        check(bind(db)==c,'版本')
        summary=truth(db,c)
        print('价格比对',summary,flush=True)
        files={};refs={}
        for year,h in sorted(doc['parts'].items()):
            a=SOURCE/year/'年度.json'
            old=read(a)
            check(sha(a)==h and sha(a.parent/'输入标记.bin')==old['file'],'原分区')
            path=OUT/year
            guard(path,8<<30)
            if not path.exists():
                with TemporaryDirectory(dir=OUT) as name:
                    f=Path(name)
                    stats,mark=work(db,prior['files'],year,f)
                    check(all(stats[k]==old['stats'][k] for k in stats),'独立方法差异 '+str((year,stats,old['stats'])))
                    save_new(f/'复核.json',dict(binding=key,stats=stats,year=year,sha256=mark))
                    f.rename(path)
            part=read(path/'复核.json')
            check(part['binding']==key and part['year']==year and part['sha256']==sha(path/'影响.parquet')
                 and all(part['stats'][k]==old['stats'][k] for k in part['stats']),'年度复核')
            files[year]=str(path/'影响.parquet')
            refs[year]=sha(path/'复核.json')
            print(year,flush=True)
        db.read_parquet(list(files.values()),hive_partitioning=False).create_view('items')
        groups=flat(db,'select purpose,previous,present,difference,count(*),count(distinct id),min(d),max(d) from items group by all order by all')
        newly=flat(db,"""select purpose,id,old_code,new_code,count(*),min(d),max(d) from items where present='READY' and previous<>'VALID' group by all order by all""")
        check(len(refs)==11 and sha(SCRIPT)==read(OUT/'范围.json')['program'],'完整性')
        print(PROOF,save_new(PROOF,dict(binding=key,parts=refs,groups=groups,eligible=False,newly=newly,grid=summary,corrected=0)),groups,newly,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'历史窗口独立复核.lock'):
        run()
