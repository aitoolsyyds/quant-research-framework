"""View the latest C-only history using whole-section replacements. Keep every original row."""
from tempfile import TemporaryDirectory
from collections import defaultdict
import sys,re,json
from pathlib import Path
from center import check,guard,sha,read,write,M,external_output_lock
from trial_v32 import task_check,record,csvfile
from normalize import connect
from show_history_boards_v32 import SCRIPT,HTML,PAGE,OUT as OLD,LONG,SHORT,NAMES,selection
from issuer_recheck_v321 import PANEL,BASE,H,DEST,PROOF as RESULT
from verify_issuer_recheck_v321 import VERIFY as AUDIT
from verify_merger_review_v321 import AUDIT as ORIGINAL_AUDIT

CODE=Path(__file__).resolve()
OUT=DEST/('历史视图-'+sha(CODE)[:12])
INDEX=OUT/'视图.json'

def prepare():
    task_check()
    guard(OUT)
    check(sha(SCRIPT)=='c088306c345e4aae97dbc3c8f8f9a40b344ef6de3ff73bbc4701f8d5d87d2873','template')
    check(sha(RESULT)=='f6f6e199d3a6f329ec9ef15219b1dc2ddc2ea40a453f4d580e4f0b09e01a5972'
          and sha(AUDIT)=='3ab4619c76a45cb26d4fd5ff5906c49d3cc675338efdba4be961811941cd07ea'
          and sha(ORIGINAL_AUDIT)=='d06459c7ac39c42fdf28046df70f7fdc833c3c65a720b55f6781489a7b69d2f1','audit')
    for m in [PANEL,RESULT,ORIGINAL_AUDIT,H]:
        r=read(m)
        check(not r['formal'] and not r['returns_read'],'diagnostic')
        for k,h in r['files'].items():check(sha(m.parent/k)==h,k)
    check(all(sha(m)==read(RESULT)['pins'][str(m)] for m in [PANEL,H]),'binding')


def attach(db,lane,years):
    long=lane=='long'
    label='月末' if long else '每日'
    keys=LONG if long else SHORT
    base=[]
    for y in years:
        doc=BASE/y/'核对.json'
        f=doc.parent/(label+'诊断.parquet')
        check(sha(doc)==read(H)['parts'][y] and sha(f)==read(doc)['files'][f.name],'annual')
        base.append(str(f))
    db.read_parquet(base).create_view('src',replace=True)
    db.read_parquet([str(PANEL.parent/(y+label+'.parquet')) for y in years]).create_view('r0',replace=True)
    db.read_parquet(str(DEST/'patch.parquet')).create_view('patch',replace=True)
    cols=','.join(f'{k}_{part}' for k in keys for part in ['rank','pct','count'])
    db.execute(f"""create or replace temp view ranked as with p as (select * from patch where freq='{lane}' and left(d,4) in (select distinct left(d,4) from r0))
         select d,sid,ticker_hint,reason hold_issue,{cols} from r0 anti join p using(d)
         union all select d,sid,ticker_hint,reason,{cols} from p""")
    check(db.execute("""select count(*)=count(distinct(d,sid)) and count(*)=(select count(*) from src)
           and count(*)=(select count(*) from ranked) and countif(src.ticker_hint is distinct from ranked.ticker_hint)=0 from src join ranked using(d,sid)""").fetchall()==[(True,)],'loss')
    db.execute('create or replace temp view board as select r.*,s.* exclude(d,sid,ticker_hint) from ranked r join src s using(d,sid)')


def build(db,tmp):
    periods={'long':{},'short':{}}
    seats=defaultdict(list)
    lines=['日期 分支 名次 永久ID 主档代码 分数 动量小数或ROC百分数 毛利资产比 可评分 原观察集 口径或起算日'.split()]
    coverage=['日期 频率 原观察集 动量或ROC 毛利 同池'.split()]
    for lane,keys in [('long',LONG),('short',SHORT)]:
        attach(db,lane,sorted(read(H)['parts']))
        long=lane=='long'
        cols='count(m_rank),count(g_rank),count(eq_rank)' if long else 'count(up_rank),0,count(down_rank)'
        for d,n,p,g,j in db.execute('select d,count(*),'+cols+' from ranked group by d order by d').fetchall():
            periods[lane][d]=[n,p,g,j]
            coverage.append([d,lane,n,p,g,j])
        tests=' or '.join(k+'_rank<=20' for k in keys)
        raw='momentum_raw,gp_raw,route' if long else 'roc_raw,null as empty_gp,seed_date'
        db.execute(f'create or replace temp table topdata as select r.*,{raw} from (select * from ranked where {tests}) r join src s using(d,sid)')
        for k in keys:
            price='null' if k in ['g','cg'] else 'momentum_raw' if long else 'roc_raw'
            profit='gp_raw' if k in ['cg','g','eq'] else 'null'
            version='route' if long else 'seed_date'
            for d,i,s,t,pct,x,g,v,n in db.execute(f"""select d,{k}_rank,sid,ticker_hint,{k}_pct,{price},{profit},{version},{k}_count
                from topdata where {k}_rank<=20 order by d,{k}_rank""").fetchall():
                _,total,count=selection(periods,k,d)
                check(len(seats[k+d])+1==i and n==count and s.startswith('SHARADAR:'),'rank')
                arr=[s[9:],t,round(pct,9),float(x) if x is not None else None,float(g) if g is not None else None,str(v) if v and k!='m' else '']
                seats[k+d].append(arr)
                lines.append([d,k,i,s,t,*arr[2:5],n,total,arr[5]])
            for d in periods[lane]:
                check(len(seats[k+d])==min(20,selection(periods,k,d)[2]),'seats')
    check(len(coverage)==2899 and len(seats)==6192,'dates')
    csvfile(tmp/'历史诊断前20.csv',lines)
    csvfile(tmp/'逐期诊断覆盖.csv',coverage)
    payload=dict(names=NAMES,periods=periods,top=seats,keys=dict(long=LONG,short=SHORT))
    page=HTML.replace('V3.2　','V3.2.1　').replace('2015–2025 年历史五榜','2015–2025 年历史五榜 · 全池事件复核')
    page=page.replace('../逐期','逐期').replace('../历史诊断','历史诊断').replace('../池外待核.csv',(OLD/'池外待核.csv').as_uri())
    page=page.replace('../历史排名核对.json',AUDIT.as_uri()).replace('</footer>','<a href="'+(ORIGINAL_AUDIT.parent/'成员替换.csv').as_uri()+'">四次成员变更</a></footer>')
    page=page.replace('</footer>','<a href="'+(DEST/'原件与影响.csv').as_uri()+'">21 份申报与影响</a><a href="'+(DEST/'财报归属待核.csv').as_uri()+'">9 条跨主体财报待核</a></footer>')
    page=page.replace('26 个月的长线同池',str(sum(v[3]<20 for v in periods['long'].values()))+' 个月的长线同池')
    page=page.replace('仅检查历史输入和排序','已隔离 ONCE 两期评分。MSON 2019 年 11、12 月毛利榜第 11 名的报表归属待核。实际收件未证实。仅检查历史输入和排序')
    page=page.replace('__DATA__',json.dumps(payload,ensure_ascii=False,separators=(',',':'),allow_nan=False).replace('<',r'\u003c'))
    (tmp/PAGE).write_text(page,encoding='utf8')
    check(json.loads((tmp/PAGE).read_text().split('application/json">')[1].split('</script>')[0])==payload,'data')
    doc=dict(code=sha(CODE),audit=sha(AUDIT),template=sha(SCRIPT),files={f.name:sha(f) for f in tmp.iterdir()},variant_dates=len(seats),seats=len(lines)-1,formal=False,returns_read=False)
    write(tmp/INDEX.name,doc)
    if not OUT.exists():tmp.rename(OUT)
    check(read(INDEX)==doc and all(sha(OUT/n)==v for n,v in doc['files'].items()),'readback')
    record('05',INDEX)
    print(OUT/PAGE,sha(INDEX),doc)


def extract(db,k,d,tmp):
    check(sha(CODE)==read(INDEX)['code'] and k in NAMES and re.fullmatch(r'20[0-9]{2}-[0-9]{2}-[0-9]{2}',d) and d[:4] in read(H)['parts'],'arguments')
    long=k in LONG
    attach(db,'long' if long else 'short',[d[:4]])
    db.execute("set timezone='UTC'")
    fields='momentum_raw,gp_raw,route,reportperiod' if long else 'roc_raw,null,null,null'
    gap={'m':'mom_gap','g':'gp_gap','up':'roc_gap','down':'roc_gap'}.get(k,"concat_ws(' / ',mom_gap,gp_gap)")
    data=db.execute(f"""select d,sid,ticker_hint,diagnostic_grade,{k}_rank,{k}_pct,{fields},
       if({k}_rank is null,concat_ws(' / ',hold_issue,nullif({gap},'')),null),venue_issue,cutoff::varchar,a_risk,identity_hint,{k}_count
       from board where d=? order by {k}_rank nulls last,sid""",[d]).fetchall()
    check(data and [r[4] for r in data if r[4]]==list(range(1,data[0][-1]+1)) and all(r[4] or r[10] for r in data),'export')
    path=tmp/(d+'-'+k+'.csv')
    csvfile(path,[['观察日','永久ID','主档代码','级别','名次','百分位','动量小数' if long else 'ROC百分数','毛利资产比','财报分支','报告期','未评分原因','资格异议','截止UTC','价格风险位','身份','可评分数'],*data])
    h=sha(path)
    dst=OUT/path.name
    if not dst.exists():path.rename(dst)
    check(sha(dst)==h,'digest')
    print(dst,h,len(data))


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=DEST) as td:
        prepare()
        tmp=Path(td)/'out'
        tmp.mkdir()
        if len(sys.argv)==1:build(db,tmp)
        else:extract(db,*sys.argv[1:],tmp)

