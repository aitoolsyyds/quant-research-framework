from pool_filings_v321 import *
from settlement_index_check import BRANCH,review_xml
from gap_notices_v321 import PROOF as PRIMARY,MERGED
from qualified_windows_v321 import REPORT as WINDOWS,a
from gap_clock_v321 import FAMILY
from comparison_scope_v321 import setup
from tempfile import TemporaryDirectory
from trial_v32 import csvfile
from collections import Counter

def eligible(db,pins):
    rows=locate(db,pins)
    for k in ['交易所原件','同档候选']:
        n=k+'.parquet'
        db.read_parquet(bind(LINKS.parent/n,read(LINKS)['files'][n],pins)).create_view(k)
    return db.execute("""select distinct p.sid,p.ticker,p.acc,p.cik,p.doc,n.accession,p.accepted,n.accepted_utc
        from pending p join 同档候选 x using(sid,acc) join 交易所原件 n on n.sid=x.sid and n.accession=x.accession
        join allkeys ak on ak.sid='SHARADAR:'||p.sid and ak.ticker_hint=p.ticker and ak.cutoff>=greatest(p.accepted::timestamptz,n.accepted_utc::timestamptz)
        where n.registry_ok and n.matched_ids=1 and n.title_kind='SHARE_TITLE' and x.clear_hint and ak.scored order by p.ticker""").fetchall()

from pool_filings_v321 import PROOF as SOURCES
from gap_clock_v321 import BOUND
from center import write
CODE=Path(__file__).resolve()
DEST=SOURCES.parent/('合并边界-'+sha(CODE)[:12])
RESULT=DEST/'核对.json'
def classify(s):
    tags=[r'\b(?:completed (?:the |its )?(?:previously announced )?(?:acquisition|merger|business combination)|merged (?:with and )?into|merger (?:was (?:completed|consummated)|became effective)|wholly.owned subsidiary of)',
          r'\b(?:was |were |been )?(?:cancell?ed|converted|exchanged|extinguished).{0,90}?(?:right to receive|merger consideration)',
          r'\b(?:each (?:issued and outstanding |outstanding )?share|shares? of (?:company |the company.s )?common stock)']
    return [m.start() if (m:=re.search(p,s,re.I)) else None for p in tags]

SPECIAL={
 '0001193125-15-380282':'Sigma is now an indirect, wholly-owned subsidiary of Merck',
 '0001193125-18-339023':'was deemed transferred to Purchaser in exchange for the right to receive',
 '0001341004-16-001043':'the Company is now an indirect, wholly-owned subsidiary of DSV',
 '0001437749-19-017748':"MBT's stockholders are entitled to receive, in exchange for each share of MBT common stock"}
def boundaries(db,pins):
    pairs=eligible(db,pins)
    for p,h in [(SOURCES,'5dfb5211bdc2121a000c5c982d3fc1797176ae54f096cc983fdea8fe5c123882'),
                (PRIMARY,'e15491362f7cd187d08d8812bd69b4c8d2d77523baa352a3bd6e5ed10085ab86'),
                (WINDOWS,BOUND[WINDOWS])]:bind(p,h,pins)
    q=db.execute
    verified={}
    for acc,v in read(SOURCES)['filings'].items():
        rel=v['relative']
        check(verify_doc(rel)['sha256']==v['sha256'],acc)
        f=RAW/rel
        bind(f,v['sha256'],pins)
        src=clean(f.read_text(errors='replace'))
        verified[acc]=[src.index(SPECIAL[acc])] if acc in SPECIAL else classify(src)
    r=q('select * from 交易所原件')
    cols=[c[0] for c in r.description]
    forms={(x['sid'],x['accession']):x for x in [dict(zip(cols,t)) for t in r.fetchall()]}
    refs=[]
    for sid,t,acc,cik,doc,x,ts,t25 in pairs:
        form=forms[sid,x]
        review_xml(form)
        bind((BRANCH/form['source']).resolve(),form['source_sha256'],pins)
        check(form['issuer_cik']==cik and all(i is not None for i in verified[acc]),'joint review '+t)
        refs.append([sid,t,acc,ts,x,t25,'PAIRED_REVIEW'])
    for sid,acc in MERGED.items():
        f=read(PRIMARY)['filings'][acc]
        check(f['kind']=='CLOSED' and f['sid']==sid and f['sha256']==read(SOURCES)['filings'][acc]['sha256'],'closed')
        refs.append([sid,f['issuer'],acc,f['accepted'],None,None,'DIRECT_CLOSED'])
    q('create temp table checks(sid0 int,t varchar,acc varchar,ts timestamptz,x varchar,t25 timestamptz,k varchar)')
    db.executemany('insert into checks values(?,?,?,?,?,?,?)',refs)
    q("""create temp table records as select a.freq,a.d,a.sid,a.ticker_hint,a.cutoff,a.scored,p.acc,p.accepted,c.x,c.t25,c.k
       from pending p join allkeys a on a.sid='SHARADAR:'||p.sid and p.ticker=a.ticker_hint and p.accepted::timestamptz<=a.cutoff
       left join checks c on c.sid0=p.sid and c.t=p.ticker and c.acc=p.acc and c.ts=p.accepted::timestamptz
          and (c.t25 is null or c.t25<=a.cutoff)""")
    q("""create temp table holds as select freq,d,sid,string_agg(distinct k,',' order by k) hold_kind
          from records where k is not null group by all""")
    check(not q('select 1 from records where accepted::timestamptz>cutoff or t25>cutoff limit 1').fetchall(),'leak')
    return verified

def recalculate(db,pins,tmp):
    from comparison_scope_v321 import counts,KEY,METRICS,compare
    from qualified_windows_v321 import a,REPORT as WINDOWS
    from history_boards_v32 import twice,positions,ratio
    from itertools import groupby
    from fractions import Fraction
    q=db.execute
    q("""create temp table affected as select distinct freq,d from allkeys join holds using(freq,d,sid) where scored""")
    q("""create temp table patch(freq varchar,d varchar,sid varchar,ticker_hint varchar,reason varchar,
        m_rank int,m_pct double,m_count int,g_rank int,g_pct double,g_count int,
        cm_rank int,cm_pct double,cm_count int,cg_rank int,cg_pct double,cg_count int,
        eq_rank int,eq_pct double,eq_count int,up_rank int,up_pct double,up_count int,
        down_rank int,down_pct double,down_count int)""")
    changes=[['频率','日期','分支','原编号','代码','原名次','现名次']]
    for name,fields in [('每日',['up','down']),('月末',['m','g','cm','cg','eq'])]:
        monthly=name=='月末'
        cols=','.join('p.'+k+'_rank' for k in fields)
        result=q(f"""select o.freq,o.d,o.sid,o.ticker_hint,p.reason,h.sid is not null held,x,y,
            {'exact' if monthly else 'null'},{cols} from base{name} o join rank{name} p using(d,sid)
            join affected using(freq,d) left join holds h using(freq,d,sid) order by o.d,o.sid""").fetchall()
        for day,block in groupby(result,lambda r:r[1]):
            records=list(block)
            price=twice({r[2]:ratio(r[6],r[7]) for r in records if not r[5] and r[9]})
            if monthly:
                gp=twice({r[2]:Fraction(r[8]) for r in records if not r[5] and r[10]})
                joint=price.keys() & gp.keys()
                x,y=(twice({s:v[s] for s in joint}) for v in (price,gp))
                sets=[price,gp,x,y,{s:(x[s]+y[s])/2 for s in joint}]
            else:
                sets=[price,{s:2*(len(price)+1)-v for s,v in price.items()}]
            ranks=[positions(v) for v in sets]
            data=[]
            for freq,d,sid,t,why,held,_,_,_,*old in records:
                values=[]
                for i,(v,order) in enumerate(zip(sets,ranks)):
                    pos=order.get(sid)
                    values.extend([pos,50.*v[sid]/len(v) if pos else None,len(v)])
                    if pos!=old[i] and min(pos or 99999,old[i] or 99999)<=20:
                        changes.append([freq,d,fields[i],sid,t,old[i],pos])
                data.append([freq,d,sid,t,'SEC_IDENTITY_REVIEW' if held else why]+
                    (values+[None]*6 if monthly else [None]*15+values))
            names=['varchar']*5+['integer','double','integer']*7
            q('insert into patch select '+','.join('unnest(?::'+k+'[])' for k in names),[list(c) for c in zip(*data)])
    check(q('select count(*)=count(distinct(freq,d,sid)) and count(*)=(select count(*) from allkeys join affected using(freq,d)) from patch').fetchall()==[(True,)],'patch key coverage')
    csvfile(tmp/'前20影响.csv',changes)
    matrices=[]
    days=[]
    for y,h in read(WINDOWS)['parts'].items():
        r=WINDOWS.parent/y/'回执.json'
        bind(r,h,pins)
        matrices.append(bind(r.parent/'newmatrix.parquet',read(r)['files']['newmatrix.parquet'],pins))
        if not q("select 1 from affected where left(d,4)=? limit 1",[y]).fetchall():continue
        r=a.OUT/y/'核对.json'
        bind(r,read(a.REPORT)['parts'][y],pins)
        days.append(bind(r.parent/'日期证据.parquet',read(r)['files']['日期证据.parquet'],pins))
    db.read_parquet(matrices).create_view('matrix')
    db.read_parquet(days,filename=True).create_view('dayfile')
    q("""create temp table dayflags as select *,regexp_extract(filename,'/([0-9]{4})/日期证据',1) yr from dayfile""")
    q("""create temp table paired_ranks as select freq,d::date signal_day,split_part(p.sid,':',2)::int sid,
        cm_rank n1,cg_rank n2,eq_rank n3,m.old_cm o1,m.old_cg o2,m.old_eq o3 from
        (select freq,d,sid,cm_rank,cg_rank,eq_rank from patch where freq='long') p
          join (select d,sid,cm_rank old_cm,cg_rank old_cg,eq_rank old_eq from rank月末) m using(d,sid)
        union all select freq,d::date,split_part(p.sid,':',2)::int,p.up_rank,p.down_rank,null,
        s.up_rank,s.down_rank,null from patch p join rank每日 s using(d,sid) where freq='short'""")
    q("""create temp table flags as select freq,signal_day,horizon,reason,cohort,r.sid,o1,o2,o3,n1,n2,n3,
        x.state entry_key,coalesce(y.state,'NO_CALENDAR') exit_key,
        x.primary_zero zero1,y.primary_zero zero2,x.invalid_open bad1,y.invalid_open bad2,
        x.invalid_volume vbad1,y.invalid_volume vbad2,x.cmp cmp1,y.c2-x.c2 n_end_event,y.cmp cmp2
        from paired_ranks r join dates d using(freq,signal_day)
        join dayflags x on x.yr=year(signal_day)::varchar and r.sid=x.sid and x.d=d.entry::date
        left join dayflags y on y.yr=year(signal_day)::varchar and r.sid=y.sid and y.d=d.endpoint::date
        where o1 is not null""")
    check(q("select count(*)=(select count(*)*4 from paired_ranks where o1 is not null) from flags").fetchall()==[(True,)],'window keys')
    q('create temp table split as '+' union all '.join(f"select *, '{b}' branch,o{i} o,n{i} n from flags where freq='{freq}'" for freq,arr in FAMILY.items() for i,b in enumerate(arr,1)))
    q("create temp view earlier as select m.* from matrix m join affected a on m.freq=a.freq and m.signal_day=a.d::date")
    for table,k in [('control0','o'),('updated','n')]:
        q(f"""create temp table stats as select {KEY},branch,count({k}) scored,countif({k}<=20) seats,
          {counts(k+' is not null')},{','.join(f'countif({k}<=20 and ({v})) top_{u}' for u,v in METRICS.items())}
          from split group by all""")
        q(f"""create temp table {table} as select {KEY},branch,start_d,stop_d,total,s.scored,s.seats,
          {','.join('s.'+v+',s.top_'+v for v in METRICS)}
          from earlier m join stats s using({KEY},branch)""")
        q('drop table stats')
    compare(db,'earlier','control0')
    q("""create temp table combined as select * from updated union all select m.* from matrix m anti join affected a
       on m.freq=a.freq and m.signal_day=a.d::date""")
    check(q("select count(*),count(distinct(branch,signal_day,horizon)),countif(seats<>least(20,scored)) from combined").fetchall()==[(23712,23712,0)],'window accounting')
    for k,sort in [('patch','freq,d,sid'),('combined','branch,signal_day,horizon')]:
        q(f'copy (select * from {k} order by {sort}) to ? (format parquet,compression zstd)',[str(tmp/(k+'.parquet'))])
    summary=q("""select branch,count(*) filter (e.scored<>u.scored),sum(e.scored-u.scored),sum(e.missing-u.missing),
             sum(e.top_missing-u.top_missing),sum(e.top_zero_volume-u.top_zero_volume)
             from earlier e join updated u using(branch,signal_day,horizon) group by all order by 1""").fetchall()
    seats=q('select freq,count(distinct d),count(*) from patch group by 1 order by 1').fetchall()
    return dict(affected=list(map(list,seats)),windows=list(map(list,summary)),changes=len(changes)-1)

def main():
    guard(DEST,4<<30)
    with connect() as db,TemporaryDirectory(dir=DEST.parent) as td:
        pins=setup(db)
        offsets=boundaries(db,pins)
        q=db.execute
        tmp=Path(td)/'out'
        tmp.mkdir()
        tab=q('select * from records order by d,freq,sid,acc')
        csvfile(tmp/'申报影响.csv',[[k[0] for k in tab.description],*tab.fetchall()])
        stats=q('select k,count(*),count(distinct sid),countif(scored) from records group by 1 order by 1').fetchall()
        n=q('select count(*),count(distinct sid),countif(scored) from holds join allkeys using(freq,d,sid)').fetchall()[0]
        print(stats,n,flush=True)
        summary=recalculate(db,pins,tmp)
        doc=dict(code=sha(CODE),pins=pins,offsets=offsets,files={f.name:sha(f) for f in tmp.iterdir()},
            counts=list(map(list,stats)),held=list(n),summary=summary,formal=False,returns_read=False,labels_released=False,
            scope='在原排名上做 C 级身份冲突隔离。直接核实的三份完成申报按受理时间下限，其余同时存在同档普通股25表和公司交易原件条款线索的键仅列待核隔离，按两者较晚的受理时间下限。只重排受影响完整截面。无匹配保留原限制。未证明当时到达、实际支付或独立样本。不得用后续价格缺失筛选。')
        write(tmp/RESULT.name,doc)
        if not DEST.exists():tmp.rename(DEST)
        check(read(RESULT)==doc and all(sha(DEST/k)==v for k,v in doc['files'].items()),'persist')
        record('05',RESULT)
        print(RESULT,sha(RESULT),summary)

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
