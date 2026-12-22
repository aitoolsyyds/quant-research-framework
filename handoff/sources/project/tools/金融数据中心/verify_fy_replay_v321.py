"""05 / 04. Replay aliases, SEC accession periods and every paired observation key independently."""
from fy_replay_v321 import *
from fy_replay_v321 import OUT as BEFORE, REPORT as INPUT
from verify_direct_ary_v321 import timing,audit_windows
from fy_primary_v321 import schedule
from bisect import bisect_left,bisect_right
from datetime import date
import json
VERIFY=Path(__file__).resolve()
OUT=BEFORE/('独立复算-'+sha(VERIFY)[:12])
AUDIT=OUT/'验算.json'
def review(db):
    pins=prep(db)
    pins.update(setup(db))
    bind(INPUT,'9a6831f01673f65c61c42c076399372b6a8f34436996a7c8d7b9ababf3c49df1',pins)
    doc=read(INPUT)
    check(not doc['formal'] and not doc['labels_released'] and not doc['returns_read'] and sha(CODE)==doc['code'] and sha(SCRIPT)==doc['sort'],'isolation')
    for p,h in doc['pins'].items():check(sha(Path(p))==h,p)
    for p,h in doc['files'].items():bind(BEFORE/p,h,pins)
    for p,h in read(PKG)['files'].items():bind(FS/p,h,pins)
    db.read_parquet(str(BEFORE/'月末全榜.parquet')).create_view('r')
    db.read_parquet(str(BEFORE/'同池窗口.parquet')).create_view('windows0')
    timing(db)
    q=db.execute
    check(q("""select count(*),countif(b.sid is null or r.sid is null or b.m_rank is distinct from r.m_rank or r.status is null or
      b.m_pct is distinct from r.m_pct or r.cutoff!=b.cutoff or b.idx is distinct from r.idx or r.gp is distinct from b.gp or
      b.assets is distinct from r.assets or r.before_g is distinct from b.g_rank or r.before_eq is distinct from b.eq_rank)
      from r full join baseline b using(sid,d)""").fetchall()==[(346942,0)],'keys')
    check(not q("""select 1 from r where g_rank is not null and (pool_gap is not null or hold_issue is not null and hold_issue!='CROSSING'
         or accepted>cutoff or anchor>cutoff or first_close>cutoff or versions!=1 or revisions!=0 or origins!=1
         or assets::bigint<=0 or (m_rank is null)<>(eq_rank is null)) limit 1""").fetchall(),'criteria')
    archive,=[Path(k) for k in read(SAMPLE)['pins'] if k.endswith('/companyfacts.zip')]
    bind(archive,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    candidates=schedule()
    keyed={x['申报编号']:x for x in rows(FS/'季包逐份.csv')}
    ready=set()
    with ZipFile(archive) as z:
        for cik,items in groupby(sorted(candidates,key=lambda x:x['CIK']),lambda x:x['CIK']):
            d=json.loads(z.read('CIK'+cik+'.json'),parse_float=D)
            check(int(d['cik'])==int(cik),'facts')
            for x in items:
                k=x['申报编号']
                line=keyed[k]
                hits=[]
                for tag,field in [('Assets','资产USD'),('GrossProfit','毛利USD')]:
                    values=set()
                    for v in d['facts']['us-gaap'][tag]['units']['USD']:
                        if v['accn']!=k or v['end']!=x['期末'] or v['form']!='10-K' or v['filed']!=x['披露日'] or v['fp']!='FY':continue
                        first=v.get('start','')
                        if tag=='GrossProfit' and (not first or not 349<=(date.fromisoformat(x['期末'])-date.fromisoformat(first)).days<=379):continue
                        if tag=='Assets' and first:continue
                        values.add((str(v['fy']),first,D(v['val'])))
                    check(values=={(x['SEC年度'],x['起日'] if tag=='GrossProfit' else '',D(x[field].lstrip("'")))},k)
                if line['季包财年']==x['SEC年度'] and line['主体数']=='1' and all(line[k]=='True' for k in ('毛利相符','资产相符','利润表列示','资产负债表列示')):
                    ready.add(int(x['idx']))
    check(len(ready)==369,'annual set')
    expected={(d,s) for d,s,i,a,g in q('select d,sid,idx,extra,g_rank from cases0').fetchall() if g or (a and i in ready)}
    panel=q("""select d,sid,gp,assets,m_pct,g_count,paired,g_rank,g_pct,cm_rank,cm_pct,cg_rank,cg_pct,eq_rank,eq_pct,added
        from r where g_rank is not null order by d,sid""").fetchall()
    check({r[:2] for r in panel}==expected and len(panel)==92827,'eligibility')
    def percent(mapping):
        ordered=sorted(mapping.values())
        return {s:Fraction(50*(bisect_left(ordered,v)+bisect_right(ordered,v)+1),len(ordered)) for s,v in mapping.items()}
    totals=0
    for d,rs in groupby(panel,key=lambda r:r[0]):
        group=list(rs)
        raw={r[1]:Fraction(int(r[2]),int(r[3])) for r in group}
        momentum={r[1]:r[4] for r in group if r[4] is not None}
        g=percent(raw)
        a0=percent(momentum)
        b0=percent({s:raw[s] for s in momentum})
        eq={s:(a0[s]+b0[s])/2 for s in momentum}
        for offset,sc in enumerate([g,a0,b0,eq]):
            position={s:j for j,s in enumerate(sorted(sc,key=lambda k:(-sc[k],k)),1)}
            for r in group:
                check(r[5:7]==(len(g),len(eq)),'denominator')
                s=r[1]
                n,v=r[7+offset*2:9+offset*2]
                if s not in sc:check(n is None and v is None,'NA')
                else:
                    check(position[s]==n and abs(float(sc[s])-v)<1e-8,d+' '+s)
                    totals+=1
    audit_windows(db)
    return pins,totals
if __name__=='__main__':
    guard(OUT,2<<30)
    with external_output_lock(M/'V3.2年度复排.lock'),connect() as db,TemporaryDirectory(dir=BEFORE) as tmp:
        pins,n=review(db)
        summary=dict(pins=pins,code=sha(VERIFY),originals=405,months=132,rows=346942,ranks=n,windows=1584,formal=False,
                     returns_read=False,labels_released=0,scope='本项只验证年度标签对照与封闭窗口，不覆盖原件正文、收件历史和下游方法有效性。')
        write(Path(tmp)/AUDIT.name,summary)
        if not OUT.exists():Path(tmp).rename(OUT)
        check(read(AUDIT)==summary,'readback')
        print(AUDIT,sha(AUDIT),n)
