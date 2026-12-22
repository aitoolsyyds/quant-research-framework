"""Check vendor adjustment behavior against all split events, with SEC control cases."""
import csv
import os
from collections import Counter
from decimal import Decimal, getcontext
from pathlib import Path

from center import V, M, O, guard, sha, read, check, external_output_lock
from governance import RULE, PLAN, WORK, QUEUE, QDIR
from evidence import acquisition, save_new, commit
from normalize import connect
from quote_check import checked_manifest
from review_amounts import clean

KROOT = WORK/'行情参照/Kibot-19fd7479ec3c7f02'
SEC = O/'01_原始数据源/SEC/原始申报文件'
CONTROLS = {
    'AAPL':('199059','320193','2020-08-31',4,[
        ('000032019320000060/a8-kexhibit991q3202062.htm','approved a four-for-one stock split',
         'trading will begin on a split-adjusted basis on August 31, 2020'),
        ('000032019320000096/aapl-20200926.htm','On August 28, 2020, the Company effected a four-for-one stock split')]),
    'LRCX':('198922','707549','2024-10-03',10,[
        ('000070754924000123/lrcx-20241002.htm','ten-for-one forward split',
         'Stock Split-adjusted basis at the market open on October 3, 2024'),
        ('000070754924000128/lrcx-20240929.htm','ten -for-one stock split which was effective October 2, 2024')]),
    'TSCO':('197511','916365','2024-12-20',5,[
        ('000091636524000114/ex991-december52024pressre.htm','approved a 5-for-1 stock split',
         'stock-split adjusted basis at the market open on December 20, 2024'),
        ('000091636525000076/tsco-20241228.htm','five-for-one Stock Split effective December 20, 2024')]),
}
RULES = {
    '目标':'检验请求名能否代表实际拆股处理，解释调整基准不同造成的交叉差异',
    '范围':'D007 action=split 全部事件，D003 与 D004 全期，Kibot split 与 raw 对应收盘。ADR 比例另报，不再作为第二次拆股。',
    '业务边界':'SEC 法律生效日、交易调整日和申报时间分开。前一观测不一定是上一交易日。跨合并及复用代码须按主体复核。',
    '输入':'冻结 D002、D003、D004、D007、旧 Q08 重放、Kibot 两种独立读取的同一来源口径和原始 SEC 控制文件',
    '输出':'每一事件在两表的匹配、相邻交易观测、隐含相对倍率、旧规则重放、无对应日等差异和对照原件',
    '判断规则':'前日未调整价乘当日调整价，除以前日调整价乘当日未调整价。分别与一、事件倍率比对，重叠区间列为不确定。',
    '核验依据':'以两份各自带日期的 SEC 文件核对三个控制事件，其他事件按来源分别计算。请求名不证明实际调整。',
    '容差':'十进制交叉乘积，沿用旧 2% 仅作线索。三类按有效倍率、未出现相对变化、口径不明分列。',
    '异常分类':'无对应报价、无前日、参照缺失、参照异常、两种基准出现不同变化均隔离。非正式通过。',
    '修复方法':'按法律主体、公告、交易所生效时间、历史代码、换股比例和两版行情校准具体区间',
    '修复边界':'禁止按大多数或相邻比例直接改价格、删除事件、全局套用除数。价格和量须分别核实。',
    '关联影响':'Q06、Q08、Q09、Q21 和依赖复权序列的研究。多次拆股及合并不得按一次累乘自动认定。',
    '独立验收':'既有 SQL 时间窗与新按事件取最近前日交叉核对。三组 SEC 档案、同口径和异口径、缺值、反向拆股、阈值重叠反例',
    '失败恢复':'固定输入摘要，原始观测与判断分开，保留受影响分区和旧结果，变化后重核',
    '完成条件':'每一 split 事件按股票及其他产品分别登记。分红、分拆、主体与真实可交易时点未核实，Q08 保持部分。',
    '持续维护':'在新行情截止时间、交易所事件或调整定义变化后重验，不覆盖旧证据',
}


def assess(factor,raw,adjusted,prev_raw,prev_adjusted):
    if raw is None or adjusted is None:
        return 'NO_EVENT_QUOTE',None
    if prev_raw is None or prev_adjusted is None:
        return 'NO_PRIOR_QUOTE',None
    m,a,n,b=map(Decimal,(raw,adjusted,prev_raw,prev_adjusted))
    if min(m,a,n,b)<=0:
        return 'INVALID',None
    top,bottom=n*a,b*m
    target=bottom*Decimal(factor)
    fit=abs(top-target)*100<=target*2
    flat=abs(top-bottom)*100<=bottom*2
    reason='AMBIGUOUS' if fit and flat else 'SPLIT_STEP' if fit else 'NO_RELATIVE_STEP' if flat else 'OTHER_STEP'
    return reason,str(top/bottom)


def verify_docs():
    docs={}
    for ticker,(perma,cik,day,ratio,items) in CONTROLS.items():
        evidence=[]
        for doc,*phrases in items:
            path=SEC/cik/doc
            record=read(path.with_suffix(path.suffix+'.json'))
            check(sha(path)==record['sha256'] and record['url']=='https://www.sec.gov/Archives/edgar/data/'+cik+'/'+doc,'document')
            text=clean(path.read_bytes().decode('utf8','replace'))
            check(all(x in text for x in phrases), 'SEC anchors '+ticker)
            evidence.append(dict(**record,anchors=[dict(phrase=x,position=text.index(x)) for x in phrases]))
        docs[ticker]=dict(permaticker=perma,cik=cik,day=day,ratio=ratio,documents=evidence)
    return docs


def tests():
    cases=[((4,25,25,100,25),'SPLIT_STEP'),((4,25,25,100,100),'NO_RELATIVE_STEP'),
           (('0.1',100,100,10,100),'SPLIT_STEP'),((4,25,25,None,100),'NO_PRIOR_QUOTE'),
           (('1.01',25,25,100,100),'AMBIGUOUS'),((4,0,25,100,25),'INVALID'),
           ((4,25,25,50,25),'OTHER_STEP'),((4,None,None,100,25),'NO_EVENT_QUOTE')]
    for args,label in cases:
        check(assess(*args)[0]==label,'basis regression')
    return len(cases)


def extract(db,files,t):
    db.read_parquet(list(files),hive_partitioning=False).create_view('quotes',replace=True)
    db.execute("""create or replace temp table neighbors as
             select a.ticker,a.date,a.factor,
                    max(q.date) filter(q.date<a.date) prev_day,
                    arg_max(q.closeunadj,q.date) filter(q.date<a.date) prev_raw,
                    arg_max(q.close,q.date) filter(q.date<a.date) prev_adjusted,
                    max(q.closeunadj) filter(q.date=a.date) event_raw,
                    max(q.close) filter(q.date=a.date) event_adjusted
             from events a left join quotes q on a.ticker=q.ticker and q.date<=a.date group by 1,2,3""")
    old=QDIR/(t+'_split_replay.parquet')
    ref=read(QDIR/('Q08_replay_'+t+'.json'))
    check(sha(old)==ref['inputs']['sha256'],'prior split check')
    db.read_parquet(str(old)).create_view('previous',replace=True)
    check(db.sql("""select count(*) from neighbors n full join (select * from previous where ratio is not null) p
          using(ticker,date) where (p.ratio is not null or n.event_raw is not null)
          and (n.factor::double is distinct from p.ratio or n.event_raw::double is distinct from p.raw
            or n.event_adjusted::double is distinct from p.px or n.prev_raw::double is distinct from p.prior_raw
            or n.prev_adjusted::double is distinct from p.prior_px)""").fetchall()==[(0,)],'neighbor mismatch')
    # Restrict the four joins to event keys. Unknown observations stay NULL.
    db.execute("""create or replace temp table days as
              select ticker,date from neighbors where event_raw is not null
              union select ticker,prev_day from neighbors where event_raw is not null and prev_day is not null""")
    db.execute("""create or replace temp table at_event as select d.ticker,d.date,
              r.ref_close as nominal,s.ref_close as split_px,r.flags as raw_bits,s.flags as split_bits
              from days d left join mode_raw r using(ticker,date) left join mode_split s using(ticker,date)""")
    cur=db.execute("""select n.*,c.nominal,c.split_px,p.nominal prior_nominal,p.split_px prior_split,
             c.raw_bits,c.split_bits,p.raw_bits prior_raw_bits,p.split_bits prior_split_bits
             from neighbors n left join at_event c using(ticker,date)
             left join at_event p on p.ticker=n.ticker and p.date=n.prev_day order by n.ticker,n.date""")
    columns=[x[0] for x in cur.description]
    rows=cur.fetchall()
    counts=Counter()
    all_rows=[]
    legacy=Counter()
    for record in rows:
        r=dict(zip(columns,record,strict=True))
        primary,fac=assess(r['factor'],r['event_raw'],r['event_adjusted'],r['prev_raw'],r['prev_adjusted'])
        ref_state,other=assess(r['factor'],r['nominal'],r['split_px'],r['prior_nominal'],r['prior_split'])
        if any(x is not None and x&15 for x in record[-4:]):
            ref_state='INVALID_REFERENCE'
        if primary not in ('NO_EVENT_QUOTE','NO_PRIOR_QUOTE'):
            legacy['within_screen' if primary in ('SPLIT_STEP','AMBIGUOUS') else 'investigate']+=1
        elif primary=='NO_PRIOR_QUOTE':
            legacy['missing_prior']+=1
        counts[primary,ref_state]+=1
        all_rows.append(dict(**{k:str(x) if isinstance(x,Decimal) else x for k,x in r.items()},
                         primary_state=primary,reference_state=ref_state,primary_factor=fac,reference_factor=other))
    prev=ref['rows'][0]
    check(all(legacy[k]==prev[k] for k in ('within_screen','investigate','missing_prior')),'screen or boundary changed')
    return all_rows,[[a,b,n] for (a,b),n in sorted(counts.items())]


def run():
    getcontext().prec=80
    acq=acquisition()['tables']
    files={t:checked_manifest(t,acq) for t in ('actions','tickers','stocks','funds')}
    indexes=read(KROOT/'核对索引.json')
    check(sha(KROOT/'核对索引.json')=='7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7','Kibot binding')
    docs=verify_docs()
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'frozen queue')
    with QUEUE.open(encoding='utf-8-sig') as f:
        tasks=[x for x in csv.DictReader(f) if x['parent']=='Q08']
    check(all(files[x['dataset']][x['input']]==x['expected_sha256'] for x in tasks),'expected input')
    out=WORK/'行情参照'/('拆股口径-'+sha(Path(__file__))[:16])
    guard(out,4<<30)
    out.mkdir(exist_ok=True)
    reports={}
    with connect() as db:
        db.read_parquet(list(files['actions']),hive_partitioning=False).create_view('actions')
        db.read_parquet(list(files['tickers']),hive_partitioning=False).create_view('master')
        db.execute("create temp table events as select ticker,date,value factor from actions where action='split'")
        total,distinct,invalid=db.sql("select count(*),count(distinct (ticker,date)),countif(factor::double<=0) from events").fetchall()[0]
        check(total==distinct and not invalid,'event keys')
        adr=db.sql("select count(*) from actions where action='adrratiosplit'").fetchall()[0][0]
        prior={t:sha(QDIR/('Q08_replay_'+t+'.json')) for t in ('stocks','funds')}
        binding=save_new(out/'规则与范围.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,rule=RULES,
                  program=sha(Path(__file__)),files=files,tasks=tasks,controls=docs,tests=tests(),previous=prior,
                  events=total,adr_excluded=adr,kibot=indexes))
        for mode in ('raw','split'):
            path=KROOT/(mode+'.json')
            item=read(path)
            check(sha(path)==indexes['receipts'][mode] and sha(Path(item['file']))==item['sha256'],'Kibot mode')
            db.read_parquet(item['file']).create_view('mode_'+mode)
        matched={}
        controls={}
        for t in ('funds','stocks'):
            rows,counts=extract(db,files[t],t)
            check(len(rows)==total,'event coverage')
            controls_t={r['ticker']:r for r in rows if r['ticker'] in docs and r['date']==docs[r['ticker']]['day']}
            if t=='stocks':
                for symbol,control in docs.items():
                    master=db.execute("""select permaticker,secfilings,category from master where ticker=? and "table"='stocks'""",[symbol]).fetchall()
                    check(len(master)==1 and master[0][0]==control['permaticker'] and master[0][1].endswith(control['cik'].zfill(10))
                          and 'Common Stock' in master[0][2],'identity')
                    r=controls_t[symbol]
                    check(Decimal(r['factor'])==control['ratio'] and r['primary_state']=='SPLIT_STEP','issuer split')
                    check(r['reference_state']==('SPLIT_STEP' if symbol=='AAPL' else 'NO_RELATIVE_STEP'),'reference control')
                    controls[symbol]=r
            matched[t]={(r['ticker'],r['date']) for r in rows if r['event_raw'] is not None}
            dst=out/(t+'.json')
            digest=save_new(dst,dict(binding=binding,counts=counts,rows=rows))
            reports[t]=dict(sha256=digest,on_date=len(matched[t]),counts=counts)
            print(t,counts,flush=True)
    check(verify_docs()==docs and all(checked_manifest(t,acq)==files[t] for t in files),'input change')
    states={x['id']:'PARTIAL' for x in tasks}
    unique=matched['stocks']|matched['funds']
    summary=out/'拆股基准核对.json'
    save_new(summary,dict(plan=sha(PLAN),snapshot=V,version=RULE,states=states,binding=binding,tables=reports,
         controls=controls,events=total,same_day=len(unique),unmatched=total-len(unique),
         both_products=len(matched['stocks']&matched['funds']),published=False,
         limits='仅验证相对价格基准，记录当日和最近的前一观测。未确认所有事件主体、除权日、无成交原因或分红调整，不能认定任一整库正确。'))
    commit({id:(state,summary) for id,state in states.items()})
    print(summary,sha(summary),total,len(unique),len(states))


if __name__=='__main__':
    guard()
    with external_output_lock(M/'拆股基准.lock'):
        run()
