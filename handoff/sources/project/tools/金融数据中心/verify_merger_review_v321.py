"""Independently subtract held ranks and reconcile window deltas to sealed endpoint flags."""
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from center import guard,M,check,read,write,sha,external_output_lock
from trial_v32 import task_check,record,csvfile
from verify_trial_v32 import rows
from verify_qualified_windows_v321 import flags,KEYS
from comparison_scope_v321 import setup
from merger_review_v321 import RESULT,DEST,PANEL,WINDOWS,SOURCES,PRIMARY,a,connect
from terminal_docs_v32 import RAW
from filing_history import clean

CODE=Path(__file__).resolve()
OUT=DEST/('独立复核-'+sha(CODE)[:12])
AUDIT=OUT/'独立复算.json'


def subtract(db):
    history=rows(DEST/'申报影响.csv')
    sources=read(SOURCES)['filings']
    held=set()
    for r in history:
        if not r['k']:continue
        s=r['sid']
        key=(r['d'],s,r['freq'])
        f=sources[r['acc']]
        check(any('SHARADAR:'+str(x[0])==s and x[1]==r['ticker_hint'] and x[2]==r['accepted'] for x in f['matches']),'identity')
        cutoff=datetime.fromisoformat(r['cutoff'])
        check(datetime.fromisoformat(r['accepted'].replace('Z','+00:00'))<=cutoff,'filing late')
        if r['k']=='PAIRED_REVIEW':
            check(r['x'] and datetime.fromisoformat(r['t25'])<=cutoff,'exchange late')
        else:
            check(read(PRIMARY)['filings'][r['acc']]['kind']=='CLOSED','status')
        if r['scored']=='True':held.add(key)
    q=db.execute
    db.read_parquet(str(DEST/'patch.parquet')).create_view('patch')
    actual=set(q("select d,sid,freq from patch where reason='SEC_IDENTITY_REVIEW'").fetchall())
    check(actual==held and len(held)==64,'held set')
    receipts={}
    for name,tag,options in [('月末','long',['m','g','cm','cg','eq']),('每日','short',['up','down'])]:
        years=sorted({x[0][:4] for x in held if x[2]==tag})
        db.read_parquet([str(PANEL.parent/(y+name+'.parquet')) for y in years]).create_view('prior',replace=True)
        q(f"""create or replace temp table cur as select * from patch where freq='{tag}'""")
        check(q("""select count(distinct(d,sid))=count(*) and count(*)=(select count(*) from prior semi join cur using(d))
                from cur join prior using(d,sid,ticker_hint)""").fetchall()==[(True,)],'population')
        for b in options:
            # In this patch both monthly holds were outside the common pool.
            # The equal-weight score is the mean of component percentiles.
            if b=='eq':
                check(not q("""select 1 from cur c join prior p using(d,sid)
                  where c.eq_rank is distinct from p.eq_rank or c.eq_pct is distinct from p.eq_pct
                    or c.eq_count<>p.eq_count or abs(c.eq_pct-(c.cm_pct+c.cg_pct)/2)>1e-8 limit 1""").fetchall(),'joint')
                continue
            check(not q(f"""with a as (
                select d,sid,p.{b}_rank r,p.{b}_pct v,c.{b}_rank nowpos,c.{b}_pct nowpct,c.{b}_count n,
                coalesce(c.reason='SEC_IDENTITY_REVIEW',false) skiprow
                from prior p join cur c using(d,sid)),
               kept as (select *,row_number() over(partition by d order by r) adjusted,
                rank() over(partition by d order by v)*2-1+count(*) over(partition by d,v) expected,
                count(*) over(partition by d) n0 from a where not skiprow and r is not null)
               select 1 from a left join kept k using(d,sid) where a.nowpos is distinct from k.adjusted or
                  ((a.nowpct is null)<>(k.adjusted is null)) or a.n<>k.n0 or abs(a.nowpct-50.*k.expected/k.n0)>1e-8 limit 1""").fetchall(),'rank '+b)
            changes=q(f"""select d,c.sid,c.ticker_hint,p.{b}_rank r,c.{b}_rank j from cur c join prior p using(d,sid)
               where (p.{b}_rank<=20 or c.{b}_rank<=20) and p.{b}_rank is distinct from c.{b}_rank""").fetchall()
            for d,s,t,r,j in changes:receipts[tag,d,b,s]=(t,r,j)
    expected={(r['频率'],r['日期'],r['分支'],r['原编号']):(r['代码'],int(r['原名次']),int(r['现名次']) if r['现名次'] else None) for r in rows(DEST/'前20影响.csv')}
    check(receipts==expected,'all changes')
    return receipts


def windows(db,edits):
    q=db.execute
    db.read_parquet([str(WINDOWS.parent/y/'newmatrix.parquet') for y in read(WINDOWS)['parts']]).create_view('original')
    db.read_parquet(str(DEST/'combined.parquet')).create_view('combined')
    def load(tab):
        r=q('select * from '+tab)
        names=[k[0] for k in r.description]
        records={(x[5],str(x[1]),x[2]):dict(zip(names,x)) for x in r.fetchall()}
        check(len(records)==23712,'calendar')
        return records
    target=load('original')
    delta=[]
    for (freq,d,b,s),(_,before,after) in edits.items():
        if b in ('m','g'):continue
        sign=int(bool(after and after<=20))-int(before<=20)
        if sign:delta.append((d,int(s.split(':')[1]),b,0,sign))
    for d,s in q("""select d,sid from patch where freq='short' and reason='SEC_IDENTITY_REVIEW'""").fetchall():
        for b in ('up','down'):delta.append((d,int(s.split(':')[1]),b,-1,0))
    check(not q("""select 1 from patch p join read_parquet(?) o using(d,sid) where p.freq='long'
         and p.reason='SEC_IDENTITY_REVIEW' and o.eq_rank is not null limit 1""",
         [[str(PANEL.parent/(y+'月末.parquet')) for y in read(WINDOWS)['parts']]]).fetchall(),'monthly common unaffected')
    q('create temp table delta(d varchar,sid int,branch varchar,bench int,topchange int)')
    db.executemany('insert into delta values(?,?,?,?,?)',delta)
    n=0
    for y in sorted({d[:4] for d,*_ in delta}):
        db.read_parquet(str(a.OUT/y/'日期证据.parquet')).create_view('dt',replace=True)
        for d,b,bench,top,h,*z in q("""select r.d,branch,bench,topchange,t.horizon,x.state,y.state,
             x.primary_zero,y.primary_zero,x.invalid_open,y.invalid_open,x.invalid_volume,y.invalid_volume,
             x.cmp,y.cmp,y.c2-x.c2 from delta r join dates t on t.freq='short' and t.signal_day=r.d::date
             join dt x on x.sid=r.sid and x.d=t.entry::date join dt y on y.sid=r.sid and y.d=t.endpoint::date
             where left(r.d,4)=?""",[y]).fetchall():
            r=target[b,d,h]
            n+=1
            r['scored']+=bench
            r['seats']+=top
            for key,v in zip(KEYS,flags(*z)):
                r[key]+=bench*v
                r['top_'+key]+=top*v
    check(n==len(delta)*4 and target==load('combined'),'every window field')
    return n


def main():
    task_check()
    guard(OUT)
    check(sha(RESULT)=='f035040d6d1de6325f474e468348269429e9ccb957dfc7c6aeeb7822135225e3','revision')
    v=read(RESULT)
    check(not any(v[k] for k in ['formal','labels_released','returns_read']),'scope')
    for k,h in v['pins'].items():check(sha(Path(k))==h,'binding')
    for k,h in v['files'].items():check(sha(DEST/k)==h,'output')
    with connect() as db:
        setup(db)
        edits=subtract(db)
        n=windows(db,edits)
    exits={t for t,_,j in edits.values() if not j}
    refs=read(SOURCES)['filings']
    proof=[]
    for acc,phrase in [('0001193125-16-731179','automatically canceled and converted into the right to receive'),
                        ('0001193125-18-153631','each outstanding share of Impax Common Stock was converted'),
                        ('0001104659-22-089067','trading of the shares of Company Common Stock on NASDAQ was suspended prior'),
                        ('0001193125-18-232463','On July 31, 2018, following consummation of the Offer, Merger Sub merged with and into the Company')]:
        f=refs[acc]
        text=clean((RAW/f['relative']).read_text(errors='replace'))
        s,t,*_=f['matches'][0]
        (freq,d,b,sid),=[k for k in edits if k[3]=='SHARADAR:'+str(s) and not edits[k][2]]
        new,=[u for (l,i,o,_),(u,r,j) in edits.items() if l==freq and i==d and b==o and r>20 and j==20]
        proof.append([d,b,t,s,edits[freq,d,b,sid][1],new,acc,text.index(phrase),'https://www.sec.gov/Archives/edgar/data/'+f['relative']])
    check(exits=={r[2] for r in proof},'all exits')
    with TemporaryDirectory(dir=DEST) as td:
        tmp=Path(td)/'data'
        tmp.mkdir()
        f=tmp/'成员替换.csv'
        csvfile(f,['信号日 分支 暂缓代码 永久号 原名次 重排第20名 申报号 正文位置 原件'.split(),*sorted(proof)])
        doc=dict(code=sha(CODE),source=sha(RESULT),positions=len(edits),changes=len(proof),endpoint_contributions=n,
             windows=23712,files={f.name:sha(f)},formal=False,returns_read=False,labels_released=False,
             scope='原名次扣减及同分复核，逐席核对全部变动，独立增减同池窗口。事后发现的身份问题仅用于隔离诊断，未证明实际收件，不能回填主检验。')
        write(tmp/AUDIT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(AUDIT)==doc and sha(OUT/f.name)==doc['files'][f.name],'readback')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT),n,len(edits),len(exits))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
