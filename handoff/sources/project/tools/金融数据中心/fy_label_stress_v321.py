"""05/04. Isolate the twelve additional legacy XBRL label conflicts. Keep all unscored rows."""
from fy_replay_v321 import *
from fy_replay_v321 import OUT as ORIGIN,REPORT as ORIGINAL
from fy_xml_context_v321 import REPORT as XML
from verify_fy_replay_v321 import AUDIT as REVIEW
from verify_direct_ary_v321 import audit_windows,relative
from statistics import mean
SCRIPT2=Path(__file__).resolve()
DEST=ORIGIN/('标签分歧隔离-'+sha(SCRIPT2)[:12])
RECEIPT=DEST/'隔离复核.json'
def verify(db,tmp,holds,pins):
    q=db.execute
    db.read_parquet(str(tmp/'月末全榜.parquet')).create_view('r')
    db.read_parquet(str(tmp/'同池窗口.parquet')).create_view('windows0')
    bind(ORIGINAL,'9a6831f01673f65c61c42c076399372b6a8f34436996a7c8d7b9ababf3c49df1',pins)
    for n,v in [('月末全榜','before0'),('同池窗口','windows1')]:
        p=ORIGIN/(n+'.parquet')
        db.read_parquet(bind(p,read(ORIGINAL)['files'][p.name],pins)).create_view(v)
    q('create temp table held as select unnest(?::varchar[]) accession',[list(holds)])
    check(q("""select count(*),countif(b.g_rank is not null and r.g_rank is null),
      countif(b.eq_rank is not null and r.eq_rank is null),
      countif(r.sid is null or b.sid is null or r.m_rank is distinct from b.m_rank or r.idx is distinct from b.idx or
         r.added is distinct from (b.added and h.accession is null) or
         r.g_rank is not null and r.added and h.accession is not null)
      from r full join before0 b using(d,sid) left join held h on b.accession=h.accession""").fetchall()==[(346942,93,63,0)],'isolation')
    data=q("""select d,sid,gp,assets,m_pct,g_rank,g_pct,cm_rank,cm_pct,cg_rank,cg_pct,eq_rank,eq_pct
        from r where g_rank is not null order by d,sid""").fetchall()
    for day,batch in groupby(data,key=lambda r:r[0]):
        vals=list(batch)
        gp={r[1]:Fraction(int(r[2]),int(r[3])) for r in vals}
        mom={r[1]:r[4] for r in vals if r[4] is not None}
        a0,b0,c0=relative(gp),relative(mom),relative({s:gp[s] for s in mom})
        eq={s:mean([b0[s][1],c0[s][1]]) for s in mom}
        d0={s:(i,eq[s]) for i,s in enumerate(sorted(eq,key=lambda s:(-eq[s],s)),1)}
        for r in vals:
            for j,m in enumerate((a0,b0,c0,d0)):
                pos,pct=r[5+2*j:7+2*j]
                if r[1] in m:check(pos==m[r[1]][0] and abs(pct-float(m[r[1]][1]))<1e-8,'rank')
                else:check(pos is None and pct is None,'missing')
    audit_windows(db)
    effects={}
    out=['榜单 月末 主档代码 永久ID 隔离前 隔离后 方向 申报编号'.split()]
    for k,title in zip(METH,NAMES):
        entries=q(f"""select b.d,b.ticker_hint,b.sid,b.{k}_rank,r.{k}_rank,if(r.{k}_rank<=20,'进入','退出'),b.accession
            from before0 b join r using(d,sid)
            where (coalesce(b.{k}_rank,21)<=20)<>(coalesce(r.{k}_rank,21)<=20) order by b.d,b.sid""").fetchall()
        out.extend([[title,*x] for x in entries])
        check(Counter(x[0] for x in entries if x[5]=='进入')==Counter(x[0] for x in entries if x[5]=='退出'),'balance')
        effects[k]=[len({x[0] for x in entries}),len(entries)//2]
    csvfile(tmp/'与实际期间对照的席位差.csv',out)
    q("""copy (select r.d,r.sid,r.ticker_hint,r.accession,r.idx,r.old_status,r.before_g,b.g_rank,r.before_eq,b.eq_rank,
      r.m_rank,r.post_update,'财年原标记与摘要不同，另版隔离' gap from r join before0 b using(d,sid)
      where b.added and not r.added order by r.d,r.sid) to ? (format csv,header)""",[str(tmp/'93条未评分原因.csv')])
    return effects
def main():
    guard(DEST,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=ORIGIN) as tmp:
        pins,allow=inputs(db)
        bind(REVIEW,'c2d1a7fbec62392db8519b7d8ffbc92564fcd930e00083b14084c6eb3488794a',pins)
        bind(XML,'9a72a412fde4e537c41607d0c8880aaa8e1a823726f82160c9edff52d43ec935',pins)
        p=XML.parent/'旧报重核.csv'
        bind(p,read(XML)['files'][p.name],pins)
        holds=sorted({r['申报编号'] for r in rows(p) if r['原报财年']!=r['结构摘要财年']})
        idx={int(r['idx']) for r in rows(FS/'季包逐份.csv') if r['申报编号'] in holds}
        check(len(idx)==len(holds)==12 and idx<=allow,'focus')
        td=Path(tmp)
        n,metrics,stats=build(db,pins,allow-idx,td)
        effects=verify(db,td,holds,pins)
        data=dict(code=sha(SCRIPT2),pins=pins,program=sha(CODE),files={p.name:sha(p) for p in td.iterdir()},
           strict_vs_prior=effects,stats=stats,counts=list(n),metrics=metrics,held=holds,
           formal=False,returns_read=False,grade='C',labels_released=0,
           scope='仅衡量原件财年标签与摘要差异的影响。其余未核实的申报不视为已通过。93条保留原始键并单列，复算同池、名次及全部观察窗口。只对照，不替代冻结主研究。')
        write(td/RECEIPT.name,data)
        if not DEST.exists():td.rename(DEST)
        check(read(RECEIPT)==data and all(sha(DEST/k)==v for k,v in data['files'].items()),'readback')
        record('05',RECEIPT)
        print(RECEIPT,sha(RECEIPT),n,effects,metrics)
if __name__=='__main__':main()
