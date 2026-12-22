"""Preserve all original gaps, with separate review and arithmetic columns for the merger diagnostic."""
from tempfile import TemporaryDirectory
from pathlib import Path
from center import guard,sha,read,write,check,M,external_output_lock
from trial_v32 import task_check,record,bind,csvfile
from normalize import connect
from verify_merger_review_v321 import AUDIT
from verify_gap_clock_v321 import PROOF as SOURCE
from merger_review_v321 import RESULT

CODE=Path(__file__).resolve()
OUT=RESULT.parent/('缺口分流-'+sha(CODE)[:12])
DOC=OUT/'缺口复核.json'


def main(db):
    guard(OUT)
    task_check()
    pins={}
    for meta,h in [(AUDIT,'d06459c7ac39c42fdf28046df70f7fdc833c3c65a720b55f6781489a7b69d2f1'),
                   (RESULT,'f035040d6d1de6325f474e468348269429e9ccb957dfc7c6aeeb7822135225e3'),
                   (SOURCE,'f960e619258f48986309080dcd83176bd35b2d140d6445ec2b58dc13f9d53442')]:
        bind(meta,h,pins)
        check(read(meta)['returns_read'] is False and not read(meta)['formal'],'sealed')
    for meta,k in [(RESULT,'combined'),(RESULT,'patch'),(SOURCE,'同池缺口复验')]:
        f=k+'.parquet'
        db.read_parquet(bind(meta.parent/f,read(meta)['files'][f],pins)).create_view(k)
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table revised as select g.*,p.sid is not null replayed,
          if(p.sid is null,g.p1,if(g.freq='long',cm_rank,up_rank)) n1,
          if(p.sid is null,g.p2,if(g.freq='long',cg_rank,down_rank)) n2,
          if(p.sid is null,g.p3,eq_rank) n3,coalesce(p.reason='SEC_IDENTITY_REVIEW',false) isolated
        from 同池缺口复验 g left join patch p on 'SHARADAR:'||g.sid=p.sid and g.freq=p.freq and g.signal_day=p.d::date""")
    check(q("""select count(*),count(distinct(sid,freq,signal_day,horizon)),countif(isolated),countif(
       isolated is distinct from (n1 is null) or isolated is distinct from (n2 is null) or
       (freq='long' and isolated is distinct from (n3 is null))) from revised""").fetchall()==[(67222,67222,248,0)],'all keys')
    for b,i in [('cm',1),('cg',2),('eq',3),('up',1),('down',2)]:
        line='short' if b in ['up','down'] else 'long'
        check(not q(f"""with seen as (select signal_day,horizon,count(*) n,countif(n{i}<=20) m
            from revised where freq='{line}' and not isolated group by all)
            select 1 from (select * from combined where branch='{b}') c full join seen using(signal_day,horizon)
            where missing is distinct from coalesce(n,0) or top_missing is distinct from coalesce(m,0) limit 1""").fetchall(),'gap '+b)
    q("""create temp view primary0 as select *,coalesce(n1<=20 or n2<=20 or n3<=20,false) newtop
         from revised where reason='IN_PERIOD' and horizon=1""")
    summary=q("""select freq,stage,clock_bucket,count(*),countif(isolated),countif(not isolated),countif(newtop)
        from primary0 group by all order by 1,2,3""").fetchall()
    with TemporaryDirectory(dir=OUT.parent) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        q("""copy (select freq,signal_day,horizon,sid,n1,n2,n3,isolated from revised where replayed
            order by freq,signal_day,horizon,sid) to ? (format parquet,compression zstd)""",[str(tmp/'缺口增量.parquet')])
        csvfile(tmp/'主期限分流.csv',['频率 阶段 时间线索 原窗口 隔离 仍缺口 其中前20'.split(),*summary])
        result=q("""select freq,signal_day,cohort,sid,ticker,p1,p2,p3,n1,n2,n3,isolated,stage,cutoff,entry,endpoint,last_d,
          clock_bucket,by_cutoff,by_open,later from primary0 where affects_top or newtop order by freq,signal_day,sid""")
        csvfile(tmp/'主期限前20原缺口与现状.csv',[[n[0] for n in result.description],*result.fetchall()])
        totals=q("""select freq,count(*),countif(isolated),countif(newtop),countif(affects_top)
            from primary0 group by all order by 1""").fetchall()
        doc=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in tmp.iterdir()},primary=list(map(list,totals)),
           scope='原缺口逐键保留。合并复核仅覆盖缺口增量里的整组键，包括空名次。不能用原名次填补已隔离项。隔离不计修复。核对全部同池方法和期限，未验证可用时点、真实结算和独立性。',
           formal=False,returns_read=False,labels_released=False)
        write(tmp/DOC.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(DOC)==doc and all(sha(OUT/k)==h for k,h in doc['files'].items()),'archive')
        record('04',DOC)
        print(DOC,sha(DOC),totals,summary)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:main(db)
