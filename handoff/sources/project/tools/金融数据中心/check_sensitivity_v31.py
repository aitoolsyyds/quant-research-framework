"""Independent two-source replay by original row locator and Python sorted lists."""
from collections import defaultdict, Counter
from study_v31 import study,M,PINS,Path,check,read,pin
from diagnostic_v31 import source
from research_price_reference import K,RAW
from coverage_v31 import INDEX,ROC
from check_price_v31 import CAT

PRE=M/'V3.1研究输入/c52342240b2e2576/ROC两源同池敏感性.json'
RULES=K/'规则与范围.json'
PINS.update({PRE:'d39f5a2ca9dc0e448246b9ee08ba98f1e3ae57efe0a353bbef4310de5c5583d5',
             RULES:'1f5b928b10f41c141b83c063aa6f4822fd1cf7bdee61ec94904b5bc6d3932d49'})


def prepare(db):
    q=db.execute
    pv=read(PRE)['pins']
    for p in (CAT,INDEX,K/'split.parquet'):
        pin(p,pv[str(p)])
    manifest=Path(read(CAT)['price']['path'])
    pin(manifest,pv[str(manifest)])
    source(db,PRE,'按日同池敏感性','baseline')
    source(db,PRE,'极端窗口同池敏感性','initial_tail')
    from roc_sensitivity_v31 import TAIL
    pin(TAIL,pv[str(TAIL)])
    source(db,TAIL,'ROC两端行情','original_tail')
    q("""create temp view tail as select a.*,b.lag_day from initial_tail a join original_tail b
        on a.security_id=b.security_id and a.d=b.observation_date""")
    checked=read(RULES)['sources']['split']
    tickers=set(x[0] for x in q("select distinct former from tail where status='PAIRED'").fetchall())
    originals=[pin(RAW/(s+'.csv'),checked[s]['sha256']) for s in sorted(tickers)]
    q("""create temp table actual as select regexp_extract(filename,'/([^/]+).csv$',1) sym,
        strftime(strptime(t,'%m/%d/%Y'),'%Y-%m-%d') d,cl::double px from read_csv(?,header=false,
        columns={'t':'varchar','o':'varchar','h':'varchar','l':'varchar','cl':'varchar','v':'varchar'},
        filename=true)""",[originals])
    matched,bad=q("""select count(*),countif(l.px is distinct from t.ref_start or r.px is distinct from t.ref_end)
         from tail t left join actual l on l.sym=t.former and l.d=t.lag_day
         left join actual r on r.sym=t.last_ticker and r.d=t.d where t.status='PAIRED'""").fetchone()
    check(matched==q("select count(alt) from tail").fetchone()[0]==100 and bad==0,'raw CSV pairs')
    paths=[pin(Path(r['path']),pv[r['path']]) for r in read(manifest)['partitions']]
    q("""create temp table keys0 as select p.source_row_id rid,p.ticker,p.date::varchar day0,
          s.ref_close::double cp from read_parquet(?) p join read_parquet(?) s
          on p.ticker=s.ticker and p.date=s.date::date where p.date between '2014-12-01' and '2025-12-31'
          and s.flags&15=0 and s.ordinal is not null and s.ref_close>0""",[paths,str(K/'split.parquet')])
    check(q("select count(*)=count(distinct rid) from keys0").fetchone()[0],'reference keys')
    expected={r[0]:r[1:] for r in q("select d,paired,trend_changes,reversal_changes from baseline").fetchall()}
    out=[]
    for year in range(2015,2026):
        files=[pin(Path(p),pv[p]) for p, in q("""select result from read_parquet(?)
              where left(month,4)=? and source=?""",[str(INDEX),str(year),ROC]).fetchall()]
        monthly=defaultdict(list)
        for day,sid,v,a,b in q("""select r.observation_date,r.security_id,r.modeled_roc_pct,x.cp,y.cp
            from read_parquet(?) r join keys0 x on r.lag_source_row_id=x.rid
            join keys0 y on r.current_source_row_id=y.rid and x.ticker=y.ticker
            where r.modeled_roc_pct is not null""",[files]).fetchall():
            monthly[day].append((sid,v,(b/a-1)*100))
        for day,rows in sorted(monthly.items()):
            changed=[]
            for sign in (-1,1):
                tops=[set(s[0] for s in sorted(rows,key=lambda item:(sign*item[i],item[0]))[:20]) for i in (1,2)]
                changed.append(len(tops[0]-tops[1]))
            check(expected.pop(day)==(len(rows),*changed),day)
            out.append((day,len(rows),*changed))
    check(len(out)==2766 and not expected,'dates')
    q('create temp table verified(d varchar,paired int,trend int,reversal int)')
    db.executemany('insert into verified values(?,?,?,?)',out)
    return dict(days=len(out),raw_tail_pairs=matched,total=sum(r[1] for r in out),
        turnover_frequency=[dict(sorted(Counter(str(row[i]) for row in out).items())) for i in (2,3)]),[
        ('双源前20席位独立核对','verified','d')]


if __name__=='__main__':
    study(__file__,'双源敏感性独立验算','原始报价行号和 Python 独立排序全期核对，极端可配对样本另读 Kibot 原件，未核实身份连续性或供应商口径，不授予使用资格。',prepare,'03')
