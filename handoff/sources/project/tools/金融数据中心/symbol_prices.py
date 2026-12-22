"""Read all prior-only quote days, separate role-level renames from weaker action-only matches."""
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import csv,tempfile
from center import M,V,read,sha,guard,check,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from field_lookup import Review
from symbol_delta import OUT as SIDES
from symbol_replay import OUT as REPLAY,POLICY as BASE
from security_timeline import FILES
from kibot_reference import BRANCH,inventory,flags,LEDGER
SCRIPT=Path(__file__)
OUT=WORK/'换码行情回查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='拆开上市代码变化、不同证券代码重用、未复权价格修订与其他行情变化。逐日保留交易代码、身份和外部参照的限制。',
 范围='最早归档的股票和基金行情旧侧独有日期。全部受影响代码，按角色匹配及公司行动线索分别核对。',
 输入='归档旧值、现行分区、新旧差异键、已复核的换码记录、观察区间和公司行动、Kibot 未复权原件。',
 输出='每条旧键的匹配类型、当日代码提示、永久号、价格和成交量变化、Kibot 参照及行号、缺口原因。',
 判断规则='优先角色映射。无角色映射且公司行动指向唯一同日期新增键时仅作对照，多义不选。不同编号不可拼接。外部参照仅使用区间内部当日代码提示。',
 核验依据='核对历史区间左右端点。旧侧记录、公司行动和参照行可逐件复读。价格文本转十进制，未知时段或缺项单列。',
 容差='原始未复权收盘价与同日参照用十进制精确比较。不按差异率、大多数意见或推测复权因子放行。',
 异常分类='无新键、事件候选、跨号、名称复用、区间冲突、无报价、代码歧义、参照与新旧各方不同、成交量改变。',
 独立验收='旧键与落盘逐条互查，逐列结果对照独立版本映射，Kibot 原行对照历史已读索引，例外单列。',
 完成条件='所有旧侧键可回查且未匹配不丢失。公司行为、交易身份和来源口径未证实前不可发布。')
def prepare():
    p=REPLAY/'独立对照.json'
    summary=read(p)
    check(sha(p)=='fffcc9c67f592e1467372de04dd62a79a3ece0c5438194746e69f5e29cb6efc9','独立回读')
    cfg=read(FILES/'区间.json')
    inputs={str(p):sha(p),str(FILES/'区间.json'):sha(FILES/'区间.json'),str(LEDGER):sha(LEDGER)}
    for name in ('periods','edges','master'):
        path=FILES/(name+'.parquet')
        inputs[str(path)]=cfg['files'][path.name]
    for t in ['stocks','funds']:
        for f in [REPLAY/('base-'+t+'.json'),SIDES/('base-'+t)/'回读.json']:
            inputs[str(f)]=summary['outputs'][f.stem] if f.parent==REPLAY else read(SIDES/'所有历史键.json')['receipts'][f.parent.name]
    root=WORK/'行情参照'/('Kibot-'+sha(SCRIPT.with_name('kibot_reference.py'))[:16])
    r=read(root/'核对索引.json')
    check(sha(root/'raw.json')==r['receipts']['raw'] and read(root/'raw.json')['binding']==r['binding'],'Kibot')
    inputs[str(root/'raw.parquet')]=read(root/'raw.json')['sha256']
    check(all(sha(Path(k))==h for k,h in inputs.items()),'原件摘要')
    return dict(inputs=inputs,index=str(root/'raw.parquet'),policy=POLICY,snapshot=V,plan=sha(PLAN),version=RULE,script=sha(SCRIPT))
def bind(db,t,review):
    q=db.execute
    root=SIDES/('base-'+t)
    pair=read(root/'回读.json')
    s=pair['source']
    check(pair['result']['original']==sha(root/'旧侧.parquet'),'旧侧')
    from version_delta import OUT as DELTA
    from vintage_restore import OUT as HISTORY
    for f in s['keys']+s['prior']:
        p=Path(f)
        if f in s['prior']:
            a=HISTORY/t/s['ref']['digest']
            field='payload'
            h=read(a/'还原.json')['parts'][p.parent.name]
        else:
            a=DELTA/t/s['ref']['digest']
            field='digest'
            h=read(a/'版本差异.json')['parts'][p.parent.name]
        b=p.parent/'回读.json'
        check(a==p.parent.parent and sha(b)==h and sha(p)==read(b)[field],'旧值层')
    files=[]
    for x in review.cfg['parts'].values():
        if x['table']==t:
            check(sha(Path(x['path']))==x['sha256'],'现行分区')
            files.append(x['path'])
    q("""create temp table earlier as select p.*,m.target,m.num,m.reused,m.paired,m.result_class
       from read_parquet(?,hive_partitioning=false) p join read_parquet(?) m using(ticker,date)""",
       [s['prior'],str(root/'旧侧.parquet')])
    q("""create temp table later as select c.* from read_parquet(?,hive_partitioning=false) c semi join
      (select ticker,date from read_parquet(?,hive_partitioning=false) where state='NEW_ONLY') m using(ticker,date)""",[files,s['keys']])
    for tab,key in [('earlier','old'),('later','new')]:
        n=pair['result'][key]
        check(q('select count(*),count(distinct (ticker,date)) from '+tab).fetchone()==(n,n),'单侧行数')
    q("""create temp table alias_options as select a.ticker,a.date,count(distinct b.ticker) choices,
          min(b.ticker) candidate
       from earlier a join read_parquet(?) e on e.action='tickerchangefrom' and e.contraticker=a.ticker
       join later b on b.date=a.date and b.ticker=e.ticker where not a.paired group by 1,2""",[str(FILES/'edges.parquet')])
    q("""create temp table joined as with selected as
        (select a.*,case when a.paired then a.target when x.choices=1 then x.candidate end target_code,
           case when a.paired then 'ROLE' when x.choices=1 then 'EVENT_ONLY' when x.choices>1 then 'MULTIPLE' else 'NO_MATCH' end route
        from earlier a left join alias_options x using(ticker,date)),
        candidates as (select a.*,b.closeunadj new_raw,b.close new_close,b.volume new_volume,m.security_id new_id
          from selected a left join later b on a.target_code=b.ticker and a.date=b.date
          left join read_parquet(?) m on a.target_code=m.ticker)
        select c.ticker,c.date,c.route,c.target_code,c.num,c.new_id,c.reused,c.result_class,
               c.closeunadj old_raw,c.new_raw,c.close old_close,c.new_close,c.volume old_volume,c.new_volume,
               v.symbol_hint,v.valid_from,v.valid_to,v.symbol_gap,v.issue from candidates c
        left join read_parquet(?) v on c.new_id=v.security_id and c.date>=v.valid_from and c.date<v.valid_to""",
        [str(FILES/'master.parquet'),str(FILES/'periods.parquet')])
    n=pair['result']['old']
    check(q("select count(*),count(distinct (ticker,date)),countif(route='ROLE' and ('SHARADAR:'||num is distinct from new_id)),countif(target_code is not null and new_raw is null) from joined").fetchone()==(n,n,0,0),'区间')
    check(q("select count(*) from (select target_code,date from joined where target_code is not null group by all having count(*)>1)").fetchone()==(0,),'多解')
    return n
def raw_data(db,cfg,ledger):
    q=db.execute
    names={v for v, in q("select distinct symbol_hint from joined where symbol_gap='0' and issue=''").fetchall()}
    entries=[]
    refs={}
    for name in sorted(names&ledger.keys()):
        f=BRANCH/'raw/kibot/raw'/(name+'.csv')
        refs[name]=h=sha(f)
        check(h==ledger[name]['sha256'],'报价证据')
        with f.open(encoding='utf-8-sig',newline='') as stream:
            for i,row in enumerate(csv.reader(stream,strict=True),1):
                day=datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()
                invalid=flags(*map(Decimal,row[1:]))
                entries.append((name,day,i,row[4],row[5],invalid))
            check(i==ledger[name]['rows'],'参照行数')
    q('create temp table ref(ticker varchar,date varchar,ref_line integer,ref_price varchar,ref_volume varchar,ref_flags integer)')
    if entries:q('insert into ref select unnest(?),unnest(?),unnest(?),unnest(?),unnest(?),unnest(?)',[list(x) for x in zip(*entries)])
    check(q('select count(distinct (ticker,date)) from ref').fetchone()==(len(entries),),'参照唯一')
    check(q("""select count(*) from ref r join read_parquet(?) k using(ticker,date) where
             k.ref_close=cast(r.ref_price as decimal(36,12)) and r.ref_flags=k.flags""",[cfg['index']]).fetchone()==(len(entries),),'参照独立索引')
    return refs

def run():
    guard(OUT,4<<30)
    cfg=prepare()
    review=Review()
    ledger=inventory()['raw']
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'范围.json',cfg)
    receipts={}
    for t in ('stocks','funds'):
        with connect() as d,tempfile.TemporaryDirectory(dir=OUT) as x:
            n=bind(d,t,review)
            refs=raw_data(d,cfg,ledger)
            q=d.execute
            q("""create temp table audit as select j.*,r.ref_line,r.ref_price,r.ref_volume,r.ref_flags,
                 j.old_raw is distinct from j.new_raw and j.new_raw is not null as raw_changed,
                 j.old_close is distinct from j.new_close and j.new_close is not null as close_changed,
                 j.old_volume is distinct from j.new_volume and j.new_volume is not null as volume_changed,
                 case when j.new_id is null then 'NO_CURRENT_LINK'
                   when j.symbol_hint is null or j.symbol_gap<>'0' or j.issue<>'' then 'INTERVAL_REVIEW'
                   when r.ref_price is null then 'NO_REFERENCE'
                   when r.ref_flags&15<>0 then 'REFERENCE_REVIEW'
                   when r.ref_price::decimal(36,12)=j.old_raw::decimal(36,12) then
                     if(r.ref_price::decimal(36,12)=j.new_raw::decimal(36,12),'BOTH','EARLIER')
                   when r.ref_price::decimal(36,12)=j.new_raw::decimal(36,12) then 'LATER' else 'NEITHER' end cross_state
                from joined j left join ref r on j.symbol_hint=r.ticker and j.date=r.date and j.symbol_gap='0' and j.issue=''""")
            check(q('select count(*),count(distinct (ticker,date)) from audit').fetchone()==(n,n),'输出数')
            p=Path(x)/'逐日.parquet'
            q('copy (select * from audit order by ticker,date) to ? (format parquet,compression zstd)',[str(p)])
            for pair in ('select * from audit except all select * from read_parquet(?)','select * from read_parquet(?) except all select * from audit'):
                check(not q(pair+' limit 1',[str(p)]).fetchall(),'复读')
            stats={}
            for route in ('ROLE','EVENT_ONLY','MULTIPLE','NO_MATCH'):
                r=q('select count(*),countif(raw_changed),countif(close_changed),countif(volume_changed) from audit where route=?',[route]).fetchone()
                if not r[0]:continue
                stats[route]=dict(rows=r[0],unadjusted=r[1],split=r[2],volume=r[3],
                    ref=dict(q('select cross_state,count(*) from audit where route=? group by 1 order by 1',[route]).fetchall()))
            refs2=read(REPLAY/('base-'+t+'.json'))['summary']
            check(stats['ROLE']['rows']==refs2['paired'] and stats['ROLE']['unadjusted']==len(refs2['exceptions']),'原始收盘变动')
            target=OUT/(t+'.parquet')
            if not target.exists():p.rename(target)
            else:
                for a,b in ((p,target),(target,p)):
                    check(not q('select * from read_parquet(?) except all select * from read_parquet(?) limit 1',[str(a),str(b)]).fetchall(),'存量复核')
            receipts[t]=dict(rows=n,statistics=stats,references=refs,file=sha(target))
            print(t,stats,flush=True)
    check(cfg==prepare(),'漂移')
    doc=OUT/'覆盖.json'
    print(doc,save_new(doc,dict(binding=binding,outputs=receipts,eligible=False)),flush=True)
if __name__=='__main__':
    with external_output_lock(M/'换码行情.lock'):run()
