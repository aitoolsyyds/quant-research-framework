"""Compare sealed historical lists and window coverage. No realized returns, execution or price reader."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from html import escape
import csv,statistics as st
from center import M,check,guard,read,sha,write,external_output_lock
from normalize import connect
from trial_v32 import bind,record,csvfile,task_check
from preregister_v31 import validate,REPORT as PROTOCOL
from comparison_scope_v321 import CAL
from show_issuer_history_v321 import INDEX,RESULT,AUDIT
from show_direct_ary_v321 import RANKS,AUDIT0,PROOF
CODE=Path(__file__).resolve()
OUT=RANKS.parent/('五榜历史比较-'+sha(CODE)[:12])
REPORT=OUT/'范围.json'
FIXED={
 PROTOCOL:'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9',
 CAL:'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',
 INDEX:'9a1ba47538b0102b58c2bdf7280cba935685a1176872763ba942308ae3262f5a',
 RESULT:'f6f6e199d3a6f329ec9ef15219b1dc2ddc2ea40a453f4d580e4f0b09e01a5972',
 AUDIT:'3ab4619c76a45cb26d4fd5ff5906c49d3cc675338efdba4be961811941cd07ea',
 RANKS:'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd',
 AUDIT0:'b7d7e77982461c921490ecb625e1897f342bbea83bed47831f144ff8b3530477',
 PROOF:'696234e160bc6be815b787f6f8350816f68d08dc52d6ce12a272d2252b212292'}
LABEL={'cm':'动量','cg':'毛利资产比','eq':'等权','up':'追涨','down':'反转'}
BRANCH={'年报直核':['cm','cg','eq'],'日线':['up','down'],'原年季混合':['cm','cg','eq']}
SEG={'development':'开发','comparison':'比较','retrospective':'回顾'}
def prepare(db):
    task_check()
    pins={}
    for p,h in FIXED.items():
        bind(p,h,pins)
        doc=read(p)
        check(not doc.get('formal') and not doc.get('returns_read') and not doc.get('labels_released'),'boundary')
    def source(meta,n):return bind(meta.parent/n,read(meta)['files'][n],pins)
    validate(read(Path(source(PROTOCOL,'五榜验证规则.json'))))
    check(read(PROTOCOL)['authority_to_open'] is False,'sealed')
    db.execute("set timezone='America/New_York'")
    for meta,name,alias in [(CAL,'观察起止时间.parquet','cal'),(RANKS,'同池窗口.parquet','annual'),(RESULT,'combined.parquet','legacy')]:
        db.read_parquet(source(meta,name)).create_view(alias)
    q=db.execute
    check(q("select count(*),count(distinct(freq,signal_day,horizon)),countif(opened is distinct from false or cutoff>=entry or entry>=endpoint) from cal").fetchall()==[(11592,11592,0)],'dates')
    q("""create temp view w as select '年报直核' ver,* from annual union all
       select if(freq='short','日线','原年季混合'),* from legacy""")
    check(q("""select count(*),count(distinct(ver,branch,signal_day,horizon)),countif(c.reason<>w.reason or c.cohort<>w.cohort
        or c.entry::date<>start_d or c.endpoint::date is distinct from stop_d or w.seats<>least(scored,20))
        from w join cal c using(freq,signal_day,horizon)""").fetchall()==[(25296,25296,0)],'join')
    check(not q("""select 1 from w group by ver,signal_day,horizon having count(*)<>if(ver='日线',2,3)
      or count(distinct(scored,total,missing,zero_volume,bad_open,bad_volume,large_diff,two_refs,has_end_event))<>1 limit 1""").fetchall(),'paired')
    groups=defaultdict(dict)
    for meta,n,field in [(PROOF,'月末前20.csv','永久号'),(INDEX,'历史诊断前20.csv','永久ID')]:
        with open(source(meta,n),encoding='utf-8-sig') as f:
            for r in csv.DictReader(f):
                b=r['分支']
                if b in ('m','g'):continue
                v='年报直核' if meta==PROOF else ('日线' if b in ('up','down') else '原年季混合')
                g=groups[v,b,r['日期']]
                rank=int(r['名次'])
                check(rank not in g and r[field] not in g.values(),'seat')
                g[rank]=r[field]
    check(len(groups)==6324,'roster')
    return pins,groups

def changes(db,groups,tmp):
    rows=['版本 分支 日期 样本段 单期时间状态 同池 前列数 上期日期 同段可比 留存 新增 移出 新增占20席% 新增永久号 移出永久号'.split()]
    chain={}
    samples=defaultdict(list)
    counts=defaultdict(int)
    for v,b,d,cohort,reason,score,n in db.execute("select ver,branch,signal_day::varchar,cohort,reason,scored,seats::int from w where horizon=1 order by 1,2,3").fetchall():
        positions=groups[v,b,d]
        check(set(positions)==set(range(1,n+1)),'completeness')
        cur=set(positions.values())
        prev,earlier,seg=chain.get((v,b),('',set(),None))
        chain[v,b]=d,cur,cohort
        paired=seg==cohort and len(earlier)==len(cur)==20
        stats=['']*6
        if paired:
            a,z=cur-earlier,earlier-cur
            stats=[len(cur&earlier),len(a),len(z),len(a)*5,'|'.join(sorted(a)),'|'.join(sorted(z))]
            for span in [cohort,'all']:samples[v,b,span].append(len(a))
        for span in [cohort,'all']:counts[v,b,span]+=int(seg==cohort)
        rows.append([v,b,d,cohort,reason,score,n,prev,int(paired),*stats])
    csvfile(tmp/'相邻名单.csv',rows)
    summary=['版本 分支 样本段 同段相邻期 两期满20席 可比期平均新增 每期新增比例% 新增中位数 全部更换次数 完全保留次数 单边5bp 双边合计10bp情景 单边25bp 单边50bp'.split()]
    summary[0][-4:]=[f'单边{x}bp假设下双向摩擦bp' for x in (5,10,25,50)]
    for v,bs in BRANCH.items():
        for b in bs:
            for k in ['all',*SEG]:
                a=samples[v,b,k]
                mu=st.mean(a)
                summary.append([v,b,k,counts[v,b,k],len(a),round(mu,6),round(mu*5,6),st.median(a),a.count(20),a.count(0),*[round(mu*x/10,6) for x in (5,10,25,50)]])
    csvfile(tmp/'更替汇总.csv',summary)
    return summary
def windows(db,tmp):
    keys=['missing','zero_volume','bad_open','bad_volume','large_diff','has_end_event']
    indicators=[p+k for p in ('','top_') for k in keys]
    agg=','.join('countif('+a+'>0)' for a in indicators)
    header='版本 分支 样本段 期限 时间状态 窗口数 前20不足数 同池缺键 同池零量 同池开盘异常 同池量异常 同池价差异 同池终止提示 前列缺键 前列零量 前列开盘异常 前列量异常 前列价差异 前列终止提示 同池缺键或零量 前列缺键或零量'.split()
    stats=db.execute(f"""select ver,branch,cohort,horizon,reason,count(*),countif(seats<20),{agg},
       countif(missing>0 or zero_volume>0),countif(top_missing>0 or top_zero_volume>0)
       from w group by all order by 1,2,3,4,5""").fetchall()
    check(sum(r[5] for r in stats)==25296 and len(stats[0])==len(header),'aggregate')
    csvfile(tmp/'分段与期限.csv',[header,*stats])
    db.execute("copy (select * from w order by ver,branch,signal_day,horizon) to ? (format csv,header)",[str(tmp/'逐窗核对.csv')])
    return { (v,b):[sum(r[i] for r in stats if r[:2]==(v,b) and r[3:5]==(1,'IN_PERIOD')) for i in (5,6,7,8,13,14,19,20)] for v,bs in BRANCH.items() for b in bs}
def render(summary,sc):
    page=['''<!doctype html><html lang="zh-CN"><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>历史名单更替与收益证据</title><style>body{font:16px/1.65 system-ui;background:#f4f6f7;margin:3% auto;color:#183441;max-width:1050px;padding:16px}b,a{color:#08675d}header,section{background:white;border-radius:14px;padding:20px;margin:14px 0;overflow:auto}table{width:100%;min-width:740px;font-variant-numeric:tabular-nums;border-collapse:collapse;text-align:right}td,th{padding:10px 6px;border-bottom:1px solid #dde5e8}th{background:#16394c;color:white}th:first-child,td:first-child{text-align:left}small{color:#496775}p{max-width:85ch}</style>
<header><b>2015–2025　/　132 个月　/　2,766 个交易日　/　C 级</b>
<h1>五种方法多久换一批股票？</h1>
<p>按永久证券编号比较相邻两期前 20。长线三种方法使用动量和毛利均有值的同一股票池，短线两种方法使用同一日线股票池。年度口径和原年季混合口径分开保存。历史收件时点尚未证实，未读取后续收益。</p>
<p>开发期 2015–2020、比较期 2021–2023、回顾期 2024–2025。更替统计仅比较同段且两端均满 20 席的相邻名单。保留其余全部日期，不跨缺口接续。</p></header>''']
    for seg,title in [('all','全期名单变动'),*SEG.items()]:
        page.append(f'<section><h2>{title}</h2><table><tr><th>口径与方法</th><th>可比 / 相邻</th><th>平均新入</th><th>更替比例</th><th>全部更换</th><th>假设摩擦</th></tr>')
        for v,b,k,n,m,mu,pct,median,allnew,same,c5,c10,c25,c50 in summary[1:]:
            if k==seg:page.append(f'<tr><td>{v} · {LABEL[b]}</td><td>{m:,} / {n:,}</td><td>{mu:.2f} 只</td><td>{pct:.1f}%</td><td>{allnew:,} 期</td><td>{c10:.2f} bp</td></tr>')
        page.append('</table><small>仅估算换名单的摩擦。假定换前换后都等权，卖出和买入各收 10 个基点（0.1%），只计换出的席位和新席位。不含权重漂移、建仓、清仓或基准成本，不能当作实际换手、实际费用或净收益。</small></section>')
    page.append('''<section><h2>为何还不能报告历史超额收益</h2>
<p>下表只列开发和比较期内起止都在同段的主期限，即长线一个月、短线一个交易日。每项按受影响窗口计数，同一窗口可同时有多种情况。缺键指入场或退出记录没有唯一匹配，零量为原始成交量提示。两者都需核查证券沿革、成交场所与实际结算，不能直接当成亏损。</p>
<table><tr><th>口径与方法</th><th>窗口</th><th>不足20</th><th>前列缺键</th><th>前列零量</th><th>同池缺键</th><th>同池零量</th></tr>''')
    for (v,b),(n,small,missing,zero,tm,tz,union,tu) in sc.items():
        page.append(f'<tr><td>{v} · {LABEL[b]}</td><td>{n:,}</td><td>{small}</td><td>{tm}</td><td>{tz}</td><td>{missing:,}</td><td>{zero:,}</td></tr>')
    page.append('''</table><p>前列和同池均需验证。没有提示也不能证明时间、权益、许可或独立样本已通过。旧试点 2025 年未通过的结论保留。只作隔离研究，不接入交易。</p>
<a href="相邻名单.csv">每期进出</a>　<a href="更替汇总.csv">更替与摩擦假设</a>　<a href="分段与期限.csv">各期限缺口</a>　<a href="逐窗核对.csv">逐窗依据</a></section></html>''')
    return ''.join(page)
def run():
    guard(OUT,3<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as td:
        tmp=Path(td)
        pins,groups=prepare(db)
        summary=changes(db,groups,tmp)
        sc=windows(db,tmp)
        (tmp/'历史五榜对照.html').write_text(render(summary,sc),encoding='utf-8')
        hashes={f.name:sha(f) for f in sorted(tmp.iterdir())}
        proof=dict(program=sha(CODE),pins=pins,files=hashes,windows=25296,board_dates=len(groups),seats=sum(map(len,groups.values())),
             main=[r for r in summary[1:] if r[2]=='all'],grade='C',returns_read=False,formal=False,authority_to_open=False,labels_released=0,
             scope='05 同段相邻名单构成，不含实际成交或收益。04 同池窗口元数据。08 等权不漂移、单边交易摩擦假设，仅作算术分解。主检验缺 A 级时点、结算等证据。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(proof==read(REPORT) and all(sha(OUT/n)==h for n,h in hashes.items()),'readback')
        record('05',REPORT)
        print(REPORT,sha(REPORT))
        print(proof['main'])
        print(sc)
if __name__=='__main__':run()
