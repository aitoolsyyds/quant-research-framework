"""Reconcile the updated common-pool panels to the sealed calendar and endpoint flags."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,sha,guard,read,write,external_output_lock
from trial_v32 import record,csvfile,bind
from normalize import connect
from comparison_scope_v321 import a,BASE,H,setup,METRICS,counts,KEY,FAMILY,REPORT as OLD,compare
from qualified_panel_v321 import REPORT as PANEL,BRIDGE

CODE=Path(__file__).resolve()
OUT=a.OUT/('资格合并窗口-'+sha(CODE)[:12])
REPORT=OUT/'复核.json'


def year_check(db,yr,pins):
    q=db.execute
    for folder,meta,files in [(BASE,H,['月末诊断','每日诊断']),(a.OUT,a.REPORT,['日期证据']),(OLD.parent,OLD,['同池对照'])]:
        f=folder/yr/('回执.json' if meta==OLD else '核对.json')
        bind(f,read(meta)['parts'][yr],pins)
        for name in files:
            fn=name+'.parquet'
            path=bind(f.parent/fn,read(f)['files'][fn],pins)
            db.read_parquet(path).create_view(name,replace=True)
    for name in ['月末','每日']:
        fn=yr+name+'.parquet'
        db.read_parquet(bind(PANEL.parent/fn,read(PANEL)['files'][fn],pins)).create_view(name,replace=True)
    q("""create or replace temp table paired as
        select freq,d::date signal_day,split_part(sid,':',2)::int sid,pool_n total,cutoff,paired_n old_n,eq_count new_n,
            cm_pos o1,cg_pos o2,eq_pos o3,cm_rank n1,cg_rank n2,eq_rank n3
            from 月末诊断 join 月末 using(d,sid) where cm_pos is not null
        union all select freq,d::date,split_part(sid,':',2)::int,pool_n,cutoff,paired_n,up_count,
           up_pos,down_pos,null,up_rank,down_rank,null from 每日诊断 join 每日 using(d,sid) where up_pos is not null""")
    check(not q("""select 1 from paired group by freq,signal_day having count(*)<>max(old_n)
        or count(n1)<>max(new_n) or count(n2)<>max(new_n) or (freq='long' and count(n3)<>max(new_n)) limit 1""").fetchall(),'roster')
    q("""create or replace temp table e as select freq,signal_day,horizon,reason,cohort,r.sid,o1,o2,o3,n1,n2,n3,
        d.entry::date start_d,d.endpoint::date stop_d,x.state entry_key,coalesce(y.state,'NO_CALENDAR') exit_key,
        x.primary_zero zero1,y.primary_zero zero2,x.invalid_open bad1,y.invalid_open bad2,
        x.invalid_volume vbad1,y.invalid_volume vbad2,x.cmp cmp1,y.cmp cmp2,y.c2-x.c2 n_end_event
        from paired r join dates d using(freq,signal_day,cutoff)
        join 日期证据 x on r.sid=x.sid and x.d=d.entry::date
        left join 日期证据 y on r.sid=y.sid and y.d=d.endpoint::date""")
    check(q('select count(*)=4*(select count(*) from paired) from e').fetchall()[0][0],'window coverage')
    selected=[]
    for freq,branchset in FAMILY.items():
        for i,b in enumerate(branchset,1):
            selected.append(f"select *, '{b}' branch,o{i} oldpos,n{i} newpos from e where freq='{freq}' and (o{i}<=20 or n{i}<=20)")
    q("create or replace temp table picked as "+" union all ".join(selected))
    for flag,p in [('old','o'),('new','n')]:
        q(f"""create or replace temp table bench as select {KEY},count(*) scored,{counts('true')}
              from e where {p}1 is not null group by all""")
        q(f"""create or replace temp table top as select {KEY},branch,count(*) seats,{counts('true')}
              from picked where {flag}pos<=20 group by all""")
        detail=','.join(f'coalesce(b.{k},0) {k},coalesce(t.{k},0) top_{k}' for k in METRICS)
        q(f"""create or replace temp table {flag}matrix as select {KEY},branch,m.start_d,m.stop_d,m.total,
              coalesce(b.scored,0) scored,coalesce(t.seats,0) seats,{detail}
              from 同池对照 m left join bench b using({KEY}) left join top t using({KEY},branch)""")
    cols=','.join(r[0] for r in q('describe oldmatrix').fetchall())
    q('create or replace temp view before as select '+cols+' from 同池对照')
    compare(db,'oldmatrix','before')
    check(not q(f"""select 1 from newmatrix n join oldmatrix o using({KEY},branch) where n.scored>o.scored
             or n.seats<>least(20,n.scored) or n.top_missing>n.missing or n.missing>o.missing limit 1""").fetchall(),'denominator')
    q("""create or replace temp table changed as select freq,signal_day,horizon,reason,cohort,branch,sid,oldpos,newpos,
        start_d,stop_d,entry_key,exit_key,zero1,zero2,bad1,bad2,vbad1,vbad2,cmp1,cmp2,n_end_event
        from picked where oldpos is distinct from newpos""")
    q("""create or replace temp table excluded as select freq,signal_day,horizon,reason,cohort,sid,
          start_d,stop_d,entry_key,exit_key,zero1,zero2,bad1,bad2,vbad1,vbad2,cmp1,cmp2,n_end_event
          from e where n1 is null""")
    check(q("""select sum(old_n-new_n)*4=(select count(*) from excluded)
        from (select distinct freq,signal_day,old_n,new_n from paired)""").fetchall()[0][0],'removed')
    q('drop table e')


def run():
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True)
    with connect() as db:
        pins=setup(db)
        bind(OLD,'2c22f8ca693687bf604d135742bfe99aed6b03fb6df488175aa3fb72da499b1c',pins)
        bind(PANEL,'4d2cc499335bfd0c168d72c271ec2d0afad161b985b45ac522108c7d33a349f3',pins)
        bind(PANEL.parent/'独立重算-c340e4388625.json','c8b6b09b1954678c0115827b6a68eda447d0a38fd98c7e2957df3792b169f202',pins)
        parts={}
        for yr in a.YEARS:
            dest=OUT/yr
            receipt=dest/'回执.json'
            if not receipt.exists():
                p={}
                year_check(db,yr,p)
                with TemporaryDirectory(dir=OUT) as td:
                    tmp=Path(td)/'part'
                    tmp.mkdir()
                    for tab,key in [('newmatrix','branch'),('changed','branch,sid'),('excluded','sid')]:
                        path=tmp/(tab+'.parquet')
                        db.execute(f"copy (select * from {tab} order by freq,signal_day,horizon,{key}) to ? (format parquet,compression zstd)",[str(path)])
                        db.read_parquet(str(path)).create_view('restored',replace=True)
                        compare(db,tab,'restored')
                    write(tmp/receipt.name,dict(code=sha(CODE),pins=p,files={f.name:sha(f) for f in sorted(tmp.iterdir())},returns_read=False))
                    tmp.rename(dest)
            rec=read(receipt)
            check(not rec['returns_read'] and rec['code']==sha(CODE) and all(sha(Path(k))==v for k,v in rec['pins'].items())
                  and all(sha(dest/k)==v for k,v in rec['files'].items()),'part')
            parts[yr]=sha(receipt)
            print(yr,flush=True)
        for tab in ['newmatrix','changed','excluded']:
            db.read_parquet([str(OUT/y/(tab+'.parquet')) for y in parts]).create_view('all_'+tab)
        q=db.execute
        check(q("select count(*),count(distinct(branch,signal_day,horizon)) from all_newmatrix").fetchall()==[(23712,23712)],'all windows')
        grouped=q("""select branch,horizon,cohort,reason,count(*),count(*) filter(seats<20),
         count(*) filter(seats=20 and top_missing>0),count(*) filter(seats=20 and top_missing=0 and missing>0),
         count(*) filter(seats=20 and missing=0),count(*) filter(seats=20 and missing=0 and zero_volume+bad_open+bad_volume=0),
         sum(scored),sum(missing),sum(top_zero_volume) from all_newmatrix group by all order by 1,2,3,4""").fetchall()
        check(all(r[4]==sum(r[5:9]) for r in grouped),'accounting')
        primary=q("""select branch,count(*),count(*) filter(seats<20),count(*) filter(seats=20 and top_missing>0),
         count(*) filter(seats=20 and top_missing=0 and missing>0),count(*) filter(seats=20 and missing=0),
         count(*) filter(seats=20 and missing=0 and zero_volume+bad_open+bad_volume=0)
         from all_newmatrix where horizon=1 and reason='IN_PERIOD' group by branch order by branch""").fetchall()
        totals=q("""select (select count(*) from all_excluded),count(*),count(*) filter(oldpos>20),count(*) filter(newpos is null or newpos>20)
                  from all_changed""").fetchall()[0]
        with TemporaryDirectory(dir=OUT) as td:
            s=Path(td)/'观察期缺口.csv'
            csvfile(s,['分支 期限 样本 边界 总期数 先不足20 足20但前20缺端点 前20齐但同池缺端点 满20且同池端点齐 其中无零量或开盘量价异常 同池窗口 同池缺端点 前20零量'.split(),*grouped])
            h=sha(s)
            if not (OUT/s.name).exists():s.rename(OUT/s.name)
            check(sha(OUT/s.name)==h,'csv')
        proof=dict(code=sha(CODE),pins=pins,parts=parts,primary=list(map(list,primary)),changes=list(totals),files={s.name:h},
           scope='签发收益前的固定日历和端点状态复查。保留原始版本，未修复身份待核、公司行动结算、缺口或成交限制。',
           grade='C',formal=False,returns_read=False,authority_to_open=False)
        if not REPORT.exists():write(REPORT,proof)
        check(read(REPORT)==proof,'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),primary,totals)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
