from whole_pool_clock_v321 import REPORT as NOTICES
from verify_coverage_layers_v321 import REPORT
from zero_cap_v321 import layers
from coverage_layers_v321 import *
from verify_coverage_layers_v321 import REPORT
from registration_pool_v32 import RAW as DOCROOT,verify_doc,clean
from label_evidence_v32 import OUT as LABELROOT
CODE=Path(__file__).resolve()
DEST=LABELROOT/('开发段名单冻结-'+sha(CODE)[:12])
PROOF=DEST/'开封前核对.json'
from history_members_v321 import CAL,FIXED
def clocks(db,pins):
    for meta,h in [(NOTICES,'887ed9b89a7e3df85aadb8114cd24d59fc91102ce29b461e991aaf5ed5397389'),(CAL,FIXED[CAL]),(REPORT,'c02ff1a9675abb6fd45ab1ac73426c86867b4c38448fe3dea1ba0321efbcf8ec')]:
        bind(meta,h,pins)
        check(not read(meta).get('returns_read'),'seal')
    def f(p,k):return bind(p.parent/k,read(p)['files'][k],pins)
    for alias in ['scope','registry','link']:
        db.read_parquet(f(NOTICES,alias+'.parquet')).create_view(alias)
    db.read_parquet(f(CAL,'观察起止时间.parquet')).create_view('cal')
    db.read_csv(f(REPORT,'末日逐窗.csv')).create_view('raw0')
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table target as select a.*,c.cutoff,c.entry,s.cik,least(cm,cg,eq,up_r,down_r)<=20 leader
       from raw0 a join cal c on c.freq=a.lane and c.signal_day=a.d and c.horizon=1 and not opened
       left join scope s on s.sid=a.sid and s.ticker=a.ticker
       where a.required and a.horizon=1""")
    q("""create temp table notices0 as
       select t.sid,t.d,t.lane,l.accession ref,l.form kind,l.accepted25::timestamptz ts,
       (l.title_kind='SHARE_TITLE' and l.linked_ids=1) focused from target t join link l using(sid)
       where l.accepted25::timestamptz::date between t.ended-14 and t.ended+45
       union all
       select t.sid,t.d,t.lane,r.acc,r.form,r.ts::timestamptz,(r.had_early and r.had_late)
       from target t join registry r using(cik)
       where r.filed::date between t.ended-7 and t.ended+14 and list_has_any(string_split(r.items,','),['2.01','3.01'])""")
    q("""create temp table timing as with firsts as (select lane,sid,d,min(ts) first_seen,
        min(ts) filter(focused) first_focus from notices0 group by all)
        select t.*,f.first_seen,f.first_focus,case when first_seen<=cutoff then 'BY_CUTOFF'
         when first_seen<=entry then 'BY_ENTRY' when first_seen is not null then 'LATER' else 'NONE' end timing_group
        from target t left join firsts f using(lane,sid,d)""")
    return q

def run(db,td):
    pins={}
    q=clocks(db,pins)
    layers(db,pins)
    check(q("select count(*),count(distinct (lane,d,sid)),countif(k1='ABSENT' and t1>ended and t1=entry::date and cutoff::date=ended),countif(leader) from timing").fetchall()==[(1532,1532,1532,84)],'timing')
    check(q("""select count(*),countif(first_seen<=cutoff),countif(first_seen>cutoff and first_seen<=entry),
        countif(first_seen>entry),countif(first_seen is null) from timing where leader""").fetchall()==[(84,36,14,11,23)],'screen')
    q("copy (select * from timing order by lane,d,sid) to ? (format csv,header)",[str(td/'末日时点.csv')])
    q("""copy (select a.*,b.cik,b.cohort,b.reason,b.leader,b.cutoff,b.entry from notices0 a join timing b using(lane,d,sid)
      order by lane,d,sid,ts,ref) to ? (format csv,header)""",[str(td/'同窗申报索引.csv')])
    cases=q("""select distinct t.ticker,t.eval_d,t.t1,t.cik,n.ref,r.doc,n.ts,t.cutoff from timing t join notices0 n using(sid,d,lane)
        join registry r on r.acc=n.ref and r.cik=t.cik where t.leader and t.reason='IN_PERIOD' and n.ts<=t.cutoff order by 2,5""").fetchall()
    docs=['代码 截止日 拟入场日 申报号 受理时间 评分截止 证据类型 原件 地址'.split()]
    for t,d,entry,cik,acc,doc,ts,cut in cases:
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        p=DOCROOT/rel
        info=verify_doc(rel)
        bind(p,info['sha256'],pins)
        bind(p.with_suffix('.htm.json'),info['receipt'],pins)
        body=clean(p.read_text(errors='replace')).lower()
        date=entry.strftime('%B %d, %Y').replace(' 0',' ').lower()
        if t=='NWBO':
            check(date in body and 'suspended at that time' in body,'expectation')
            label='预计，未确认生效'
        elif t=='BBIG' or acc=='0001437749-23-001076':
            check('panel' in body,'panel')
            label='程序进展，不据此认定暂停'
        else:
            i=body.index(date)
            check('suspen' in body[max(0,i-225):i+120] or ('suspend' in body and 'on '+date in body),t)
            label='原件载明拟入场日停牌安排'
        docs.append([t,d,entry,acc,ts.isoformat(),cut.isoformat(),label,info['sha256'],'https://www.sec.gov/Archives/edgar/data/'+rel])
    check(len(docs)==13 and sum(x[6].startswith('原件') for x in docs)==9,'sources')
    csvfile(td/'当时已受理的申报.csv',docs)
    q("""create temp table dates0 as select freq lane,signal_day d,horizon,cutoff,entry,endpoint from cal
      where cohort='development' and reason='IN_PERIOD' and opened is false""")
    check(not q("""select 1 from dates0 where not(cutoff<entry and entry<endpoint) or year(endpoint)>2020
        or year(d)<2015 limit 1""").fetchall(),'embargo')
    q("""create temp table snap0 as select s.lane,s.d::date d,s.sid,s.ticker_hint ticker,s.cm,s.cg,s.eq,s.up_r,s.down_r,
        coalesce(s.eq,s.up_r) is not null as scored,s.outlier,s.gap_m,s.gap_g,s.gap_s
        from layers s semi join dates0 t on s.lane=t.lane and s.d::date=t.d""")
    check(not q("""select 1 from snap0 where scored and (outlier or ticker is null or
      (lane='long' and least(cm,cg,eq) is null) or (lane='short' and least(up_r,down_r) is null)) limit 1""").fetchall(),'invalid scope')
    q("""create temp view counts0 as select lane,d,countif(not outlier) observed,countif(outlier) outside_n,
      countif(scored) scored_n,countif(cm<=20) m,countif(cg<=20) g,countif(eq<=20) e,countif(up_r<=20) u,countif(down_r<=20) r
      from snap0 group by 1,2""")
    check(not q("""select * from counts0 where (lane='long' and (m<>20 or g<>20 or e<>20))
          or (lane='short' and (u<>20 or r<>20)) limit 1""").fetchall(),'full top')
    stats=q("""select lane,horizon,count(*),sum(observed),sum(outside_n),sum(scored_n),sum(coalesce(m,0)+coalesce(g,0)+coalesce(e,0)+coalesce(u,0)+coalesce(r,0))
      from dates0 join counts0 using(lane,d) group by 1,2 order by 1,2""").fetchall()
    check(len(stats)==8 and [tuple(x[2:4])+tuple(x[5:]) for x in stats if x[1]==1]==[(70,166408,27698,4200),(1508,3589461,2462365,60320)],'denominators')
    q("copy (select * from snap0 order by lane,d,sid) to ? (format parquet,compression zstd)",[str(td/'开发段固定名单.parquet')])
    q("copy (select * from dates0 join counts0 using(lane,d) order by lane,d,horizon) to ? (format csv,header)",[str(td/'开发段日期与分母.csv')])
    return dict(pins=pins,code=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},stats=[list(r) for r in stats],
      grade='C',formal=False,returns_read=False,authority_to_open=False,primary=1,benchmark='同池等权',weight='每榜前20等权',
      basis='原年报直核同池三榜及已核两次日线修订的双榜。只限 2015–2020 同段。仅隔离诊断，禁用跨界、比较段或回顾段。沿用原五榜预注册；未授权开收益。未将事后行业、退市、缺价、场所假设或复排分支用于选股。',
      missing='开盘无有效价量、退市结算或权益未核等保留原权重和缺口。不得以零、换股、延后或剔除方式替代。可核部分只报已知权重贡献及覆盖，整体缺项不得当作完整收益。')
if __name__=='__main__':
    guard(DEST,6<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=LABELROOT) as tmp:
        td=Path(tmp)
        doc=run(db,td)
        write(td/PROOF.name,doc)
        if not DEST.exists():td.rename(DEST)
        check(read(PROOF)==doc and all(sha(DEST/k)==h for k,h in doc['files'].items()),'readback')
        record('04',PROOF)
        print(DEST,sha(PROOF),doc['stats'])
