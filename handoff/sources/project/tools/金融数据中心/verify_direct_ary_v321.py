"""Independent direct-concept, calendar, score and rank audit. No outcome returns."""
from rank_direct_ary_v321 import *
from verify_qualified_windows_v321 import flags,KEYS
from datetime import date
from statistics import mean
from research_gp_replay import month,roster
CHECKER=Path(__file__).resolve()
AUDIT0=ROOT0/('独立复核-'+sha(CHECKER)[:12]+'.json')

def timing(db):
    q=db.execute
    sessions,anchors,after=roster()
    assert len(sessions)>2766
    facts=defaultdict(list)
    for sid,idx,end,filed in q('select sid,idx,reportperiod,file_day from evidence').fetchall():
        when=after(filed)
        anchor=anchors.get(month(end)+4)
        if anchor and when:facts[sid].append((end,filed,idx,max(anchor,when)))
    for key in facts:facts[key].sort(reverse=True)
    n=0
    for s,d,c,i in q('select sid,d,cutoff,idx from complete').fetchall():
        pick=next((r for r in facts[s] if r[3]<=c and month(d)-month(r[0])<=18 and r[0]<=d),None)
        check((pick[2] if pick else None)==i,'selected filing '+s+' '+d)
        n+=1
    check(n==346942,'all keys')

def recheck_archive(db,path):
    q=db.execute
    docs=defaultdict(dict)
    for cik,acc,idx,g,a,period,day,fy in q("""select distinct cik,accession,idx,gp,assets,reportperiod,file_day,fiscalperiod
          from evidence semi join (select idx from r where g_rank is not null) using(idx)""").fetchall():
        check(acc not in docs[cik],'duplicate report')
        docs[cik][acc]=(idx,Decimal(g),Decimal(a),period,day,fy[:4])
    verified=0
    with ZipFile(path) as z:
        for cik,group in docs.items():
            raw=json.loads(z.read('CIK'+cik+'.json'),parse_float=Decimal)
            check(int(raw['cik'])==int(cik),'identity')
            for tag in ('Assets','GrossProfit'):
                seen=defaultdict(set)
                for row in raw['facts']['us-gaap'][tag]['units']['USD']:
                    acc=row['accn']
                    if acc not in group:continue
                    _,gp,a,end,filed,fy=group[acc]
                    if (row['form'],row['end'],row['filed'],str(row['fy']),row['fp'])!=('10-K',end,filed,fy,'FY'):continue
                    dt=row.get('start')
                    if tag=='Assets':
                        if dt:continue
                    elif not dt or not 349<=(date.fromisoformat(end)-date.fromisoformat(dt)).days<=379:continue
                    seen[acc].add((dt,Decimal(row['val'])))
                for acc,x in group.items():
                    check(len(seen[acc])==1 and next(iter(seen[acc]))[1]==x[1 if tag=='GrossProfit' else 2],acc)
            verified+=len(group)
    check(verified==9114,'all FY reports')
    return verified

def relative(scores):
    # Use descending tied blocks to recover the mean percentile.
    by={}
    start=1
    for val,grp in groupby(sorted(scores,key=lambda k:(-scores[k],k)),scores.get):
        members=list(grp)
        pct=Fraction(100*(2*(len(scores)-start+1)-len(members)+1),2*len(scores))
        for s in members:
            by[s]=start,pct
            start+=1
    return by

def orders(db):
    q=db.execute
    check(not q("""select 1 from r full join board b using(sid,d) where r.sid is null or b.sid is null or
        r.m_rank is distinct from b.m_rank or r.m_pct is distinct from b.m_pct or r.g_rank is not null and
        (r.pool_gap is not null or r.hold_issue not in ('CROSSING') or r.direct_gp!='EQUAL' or r.direct_assets!='EQUAL'
        or r.accepted>r.cutoff or r.versions<>1 or r.revisions<>0 or r.origins<>1) limit 1""").fetchall(),'eligibility')
    check(not q("""select 1 from r join board b using(d,sid) where r.g_rank is not null and (r.eq_rank is null)<>(b.m_rank is null)
          or (r.g_rank is not null)<>(r.status='DIRECT_ARY') limit 1""").fetchall(),'missing')
    data=q("""select d,sid,r.gp,r.assets,r.g_rank,r.g_pct,r.cm_rank,r.cm_pct,r.cg_rank,r.cg_pct,r.eq_rank,r.eq_pct,
       r.m_rank,b.m_pct,r.g_count,r.paired from r join board b using(d,sid) where r.g_rank is not null order by d,sid""").fetchall()
    checked=0
    for d,grp in groupby(data,lambda x:x[0]):
        rows0=list(grp)
        gp={x[1]:Fraction(int(x[2]),int(x[3])) for x in rows0}
        m={x[1]:x[13] for x in rows0 if x[12]}
        g={s:gp[s] for s in m}
        mr,gr=relative(m),relative(g)
        avg={s:mean([mr[s][1],gr[s][1]]) for s in m}
        combo={s:(i,avg[s]) for i,s in enumerate(sorted(avg,key=lambda s:(-avg[s],s)),1)}
        a=[relative(gp),mr,gr,combo]
        for r in rows0:
            check(r[-2:]==(len(gp),len(m)),'size')
            for j,t in enumerate(a):
                pos,pct=r[4+j*2:6+j*2]
                if r[1] not in t:check(pos is None and pct is None,'null');continue
                rank0,score=t[r[1]]
                check(pos==rank0 and abs(float(score)-pct)<1e-8,'rank '+d+' '+r[1])
                checked+=1
    check(checked==89716+3*54732,'total')
    return checked

def audit_windows(db):
    q=db.execute
    r=q('select * from windows0')
    names=[v[0] for v in r.description]
    matrix={(str(x[1]),x[2],x[5]):dict(zip(names,x)) for x in r.fetchall()}
    for y in sorted(read(H)['parts']):
        db.read_parquet(str(a.OUT/y/'日期证据.parquet')).create_view('pts',replace=True)
        samples=q("""select r.d,d.horizon,r.cm_rank,r.cg_rank,r.eq_rank,x.state,y.state,x.primary_zero,y.primary_zero,
             x.invalid_open,y.invalid_open,x.invalid_volume,y.invalid_volume,x.cmp,y.cmp,y.c2-x.c2
             from r join dates d on d.signal_day=r.d::date and d.freq='long' and r.cutoff=d.cutoff
             join pts x on x.sid=split_part(r.sid,':',2)::int and x.d=d.entry::date
             left join pts y on y.sid=x.sid and y.d=d.endpoint::date
             where left(r.d,4)=? and r.eq_rank is not null""",[y]).fetchall()
        for d,h,cm,cg,eq,*z in samples:
            ff=flags(*z)
            for pos,k in [(cm,'cm'),(cg,'cg'),(eq,'eq')]:
                col=matrix[d,h,k]
                col['seats']-=pos<=20
                col['scored']-=1
                for field,v in zip(KEYS,ff):
                    if v:
                        col[field]-=1
                        if pos<=20:col['top_'+field]-=1
    check(len(matrix)==1584 and all(all(v[k]==0 for k in ['scored','seats',*KEYS,*['top_'+field for field in KEYS]]) for v in matrix.values()),'matrix')
def main():
    guard(ROOT0,4<<30)
    with connect() as db:
        pins=setup(db)
        bind(RANKS,'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd',pins)
        check(sha(SCRIPT)==read(RANKS)['program'],'code')
        for report in (RANKS,PROOF0):
            for k,v in read(report)['files'].items():bind(report.parent/k,v,pins)
            for k,v in read(report)['pins'].items():check(sha(Path(k))==v,k)
        archive=sources(db,pins)
        db.read_parquet(str(DATA/'complete.parquet')).create_view('complete')
        db.read_parquet(str(DATA/'evidence.parquet')).create_view('evidence')
        db.read_parquet(str(ROOT0/'月末全榜.parquet')).create_view('r')
        db.read_parquet(str(ROOT0/'同池窗口.parquet')).create_view('windows0')
        timing(db)
        print('calendar OK',flush=True)
        n=orders(db)
        audit_windows(db)
        print('ranks and windows OK',flush=True)
        filings=recheck_archive(db,archive)
        doc=dict(code=sha(CHECKER),source=sha(RANKS),reports=filings,keys=346942,positions=n,windows=1584,
            formal=False,returns_read=False,labels_released=False,scope='原件直接项目重查、选报时间、分母和同池名次独立复算；窗口只复核日期质量标记。没有历史可交易或有效性结论。')
        if not AUDIT0.exists():write(AUDIT0,doc)
        check(read(AUDIT0)==doc,'readback')
        record('04',AUDIT0)
        print(AUDIT0,sha(AUDIT0))
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
