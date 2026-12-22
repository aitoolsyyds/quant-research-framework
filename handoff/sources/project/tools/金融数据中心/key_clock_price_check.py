"""Replay all modeled day and month observations on two price vintages, with explicit per-day presence checks."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,sys

from center import M,guard,read,sha,check,external_output_lock
from governance import WORK
from evidence import save_new,acquisition
from quote_check import checked_manifest
from normalize import connect
from requirement_check import CURRENT
from key_clock_prices import OUT as PRICES, CLOCK, POLICY as BASE, setup

SCRIPT=Path(__file__)
OUT=WORK/'首批观察日价格覆盖复核'/sha(SCRIPT)[:16]/PRICES.parent.name
POLICY=dict(BASE,目标='对每个模型观察键分别检查观察日和后一交易日报价，比较旧版与当前原包。两个同频组件的完整键集合已逐一核等，只按一份计数。',
 输入='原件位图、两份逐股行情与相应身份表、原逐日及月末资格、交易日历及候选差。',
 输出='逐年、逐频率原始报价覆盖矩阵。保留缺价、跨版本不同、零量、月末资格差异的原始位置。',
 判断规则='按版本专属永久编号分别连接 stock 主档和同日行情。找不到主档为 -1，缺报价 0，非零量 1，零量 2，未知量 3。跨期仅对照，不能用于补前日或更改资格。',
 独立验收='按完整候选主键核对两版本分区与 ZIP 独立位置向量。每月末不同名单的所有键单列。精确时间和正式放行不在此项内。')

def config():
    jobs,cfg=setup()
    fixed=PRICES/'范围.json'
    check(read(fixed)==cfg,'来源版本')
    receipts={}
    for v in cfg['pairs']:
        f=PRICES/v/'回执.json'
        r=read(f)
        check(r['binding']==sha(fixed) and r['stats']['unmapped']==({'BKHA':675,'MACI':614} if v=='base' else {})
              and all(sha(f.parent/n)==h for n,h in r['stats']['files'].items()),'原件位图 '+v)
        receipts[v]=sha(f)
    common=read(CURRENT/'范围.json')['common']
    manifest=Path(common['price']['resolved_path'])
    price=Path(read(manifest)['source']['path'])
    check(sha(manifest)==common['price']['observed_file_sha256'] and
          sha(price)=='42675537fd7e0ea63f8d8c0b2461ddcd058e1ed8048a1abf4913de8afc6854af','历史价格来源')
    src=acquisition()['tables']
    files={t:checked_manifest(t,src) for t in ('tickers','stocks')}
    return jobs,cfg['days'],dict(program=sha(SCRIPT),rule=POLICY,prior=sha(fixed),raw=receipts,files=files,
       snapshot=read(CURRENT/'范围.json')['snapshot'],price=str(price),price_hash=sha(price),plan=cfg['plan'],version=cfg['version'],eligible=False)

def load_arrays(periods):
    width=len(periods)
    lookup={}
    for v in ('base','snapshot'):
        with (PRICES/v/'原始代码.csv').open(newline='') as f:
            codes={int(r['permaticker']):int(r['offset']) for r in csv.DictReader(f,strict=True)}
        blob=(PRICES/v/'原始日历.bin').read_bytes()
        check(sorted(codes.values())==list(range(0,len(blob),width)) and len(blob)==len(codes)*width,'向量')
        lookup[v]={k:blob[pos:pos+width] for k,pos in codes.items()}
    return lookup

def start(db,groups,ref,days):
    db.read_csv(groups['common']['security']['resolved_path'],all_varchar=True).create_view('old_sec')
    db.read_parquet(ref['price'],hive_partitioning=False).create_view('old_quotes')
    for t,files in ref['files'].items():
        db.read_parquet(list(files),hive_partitioning=False).create_view('new_'+t)
    db.read_parquet(str(CLOCK.parent/'候选差.parquet')).create_view('changes')
    db.read_parquet(groups['common']['roster']['resolved_path']).create_view('roster')
    q=db.execute
    for version,tape,master in [('base','old_quotes','old_sec'),('snapshot','new_stocks',"(select * from new_tickers where \"table\"='stocks')")]:
        raw=read(PRICES/version/'回执.json')['stats']
        unlinked=q('select ticker,count(*),min(date),max(date) from '+tape+' anti join '+master+' using(ticker) group by 1 order by 1').fetchall()
        check({k:n for k,n,_,_ in unlinked}==raw['unmapped'] and q('select count(*) from '+tape).fetchall()==[(raw['rows'],)],'未关联证券')
        print('未关联原件另列',version,unlinked,flush=True)
    q('create temp table calendar(observation varchar primary key, following varchar, pos integer)')
    db.executemany('insert into calendar values (?,?,?)',[(d,e,i) for i,(d,e) in enumerate(zip(days,days[1:]))])
    q("""create temp table mapping as select b.permaticker::bigint id,b.ticker old_code,s.ticker new_code
        from old_sec b left join new_tickers s on b.permaticker=s.permaticker and s."table"='stocks'""")
    check(q('select count(*),count(distinct id) from mapping').fetchall()==[(21052,21052)],'主档')
    q("""create temp table targets as select c.observation,c.daily_decision,c.security_no::bigint id,c.delta,c.daily_reason,
         p.eligibility_reason from changes c join roster p on c.security_no=p.permaticker::varchar
         and c.observation=p.last_month_session""")
    check(q('select count(*),count(distinct (observation,id)) from targets').fetchall()==[(443,443)],'日期差')

def zero_status_gate(db):
    # Test the significand only. A fixed decimal scale rounds some adjusted volumes to zero.
    expr="""case when volume is null or volume='' then 3
       when not regexp_full_match(volume,'[-+]?[0-9]+([.][0-9]*)?([eE][-+]?[0-9]+)?') then error('unexpected volume')
       when regexp_matches(split_part(lower(volume),'e',1),'[1-9]') then 1 else 2 end"""
    examples=[('0',2),('0.0',2),('0e+15',2),('5.91e-14',1),('1e-320',1),('1000.0',1),('',3),(None,3)]
    check(all(db.execute('select '+expr+' from (select ?::varchar volume)',[x]).fetchall()==[(n,)] for x,n in examples),'成交量零值反例')
    return expr

def build(db,groups,days,cache,year,folder):
    q=db.execute
    expected={}
    for name,lane in [('D','price188'),('M','month56')]:
        parts=[p for p in groups['groups'][lane] if p['month'][:4]==year]
        check(len(parts)==12,'年度键')
        db.read_parquet([p['path'] for p in parts],hive_partitioning=False).create_view('role_'+name,replace=True)
        expected[name]=sum(p['rows'] for p in parts)
    q("""create or replace temp table obs as with roles as (
         select 'D' freq,split_part(security_id,':',2)::bigint id,observation_date observation from role_D
         union all select 'M',split_part(security_id,':',2)::bigint,observation_date from role_M)
         select freq,id,observation,following,pos,old_code,new_code,t.delta,t.eligibility_reason,t.daily_reason
         from roles join mapping using(id) join calendar using(observation)
         left join targets t using(id,observation)""")
    check(dict(q('select freq,count(*) from obs group by freq').fetchall())==expected,'观察日数')
    lo,hi=q('select min(observation),max(following) from obs').fetchall()[0]
    for version,table in [('old','old_quotes'),('new','new_stocks')]:
        q(f"""create or replace temp table {version}_tape as select ticker,date,
          {zero_status_gate(db)} status
          from {table} where date between ? and ?""",[lo,hi])
    q("""create or replace temp table joined as
       select o.*,coalesce(ap.status,0) a0,coalesce(an.status,0) a1,
       if(new_code is null,-1,coalesce(bp.status,0)) b0,if(new_code is null,-1,coalesce(bn.status,0)) b1
       from obs o
       left join old_tape ap on ap.ticker=o.old_code and ap.date=o.observation
       left join old_tape an on an.ticker=o.old_code and an.date=o.following
       left join new_tape bp on bp.ticker=o.new_code and bp.date=o.observation
       left join new_tape bn on bn.ticker=o.new_code and bn.date=o.following""")
    check(q('select count(*),count(distinct (freq,id,observation)) from joined').fetchall()==[(sum(expected.values()),)*2],'完整主键')
    a=cache['base']
    b=cache['snapshot']
    counts=Counter()
    stream=q('select freq,id,pos,a0,a1,b0,b1 from joined')
    while batch:=stream.fetchmany(32768):
        for f,k,j,a0,a1,b0,b1 in batch:
            check((a0,a1)==(a[k][j],a[k][j+1]) and (b0,b1)==((b[k][j],b[k][j+1]) if k in b else (-1,-1)),'价格行或交易量 '+str(k)+' '+days[j])
            counts[f,a0,a1,b0,b1]+=1
    stats=[list(r) for r in q('select freq,a0,a1,b0,b1,count(*) from joined group by all order by all').fetchall()]
    check(stats==[[*k,v] for k,v in sorted(counts.items())],'逐位置汇总')
    p=folder/'重点位置.parquet'
    q("""copy (select * from joined where delta is not null or a0<>1 or a1<>1 or b0<>1 or b1<>1
             or old_code is distinct from new_code order by freq,observation,id)
          to ? (format parquet,compression zstd)""",[str(p)])
    check(not q("""select * from joined where delta is not null or a0<>1 or a1<>1 or b0<>1 or b1<>1
           or old_code is distinct from new_code except all select * from read_parquet(?) limit 1""",[str(p)]).fetchall(),'回读')
    return dict(counts=stats,rows=expected,positions=sha(p))

def summarize(db,receipts):
    counts=Counter()
    files=[]
    for year in receipts:
        r=read(OUT/year/'年度.json')['stats']
        for f,a0,a1,b0,b1,n in r['counts']:
            counts[f,a0,a1,b0,b1]+=n
        files.append(str(OUT/year/'重点位置.parquet'))
    q=db.execute
    db.read_parquet(files,hive_partitioning=False).create_view('flagged')
    summary={}
    for f,expected in [('D',7265747),('M',346942)]:
        def n(cond):
            return sum(v for (freq,*values),v in counts.items() if freq==f and cond(*values))
        check(n(lambda *_:True)==expected,'候选分母')
        summary[f]=dict(keys=expected,old_missing=n(lambda a,*_:a==0),new_missing=n(lambda a,b,c,d:c==0),
            no_master=n(lambda a,b,c,d:c<0),both_missing=n(lambda a,b,c,d:a==c==0),
            missing_then_priced_both=n(lambda a,b,c,d:a==c==0 and b>0 and d>0),
            zero_vol_both=n(lambda a,b,c,d:a==c==2),different_observation=n(lambda a,b,c,d:a!=c))
    swaps=[list(r) for r in q("""select delta,eligibility_reason,daily_reason,count(*),
         countif(a0=b0 and a0=0),countif(a1=b1 and a1=0),countif(a0>0 and b0>0),countif(a1>0 and b1>0)
         from flagged where delta is not null group by 1,2,3 order by 1,2,3""").fetchall()]
    check(sum(v[3] for v in swaps)==443,'切换分母')
    gaps=[list(v) for v in q("""select old_code,new_code,freq,count(*),countif(a0=0),countif(b0=0),countif(a0=0 and b0>0)
         from flagged where a0<>b0 or old_code in ('EVRL','VESI') group by 1,2,3 order by 1,2,3""").fetchall()]
    return dict(legacy_unmapped=read(PRICES/'base/回执.json')['stats']['unmapped'],observation_drift=gaps,summary=summary,transitions=swaps,counts=[[*k,v] for k,v in sorted(counts.items())])

def run(years):
    guard(OUT,9<<30)
    groups,days,cfg=config()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'范围.json',cfg)
    arrays=load_arrays(days)
    all_years=list(map(str,range(2015,2026)))
    receipts={}
    with connect() as db:
        start(db,groups,cfg,days)
        for y in (years or all_years):
            check(y in all_years,'年度范围')
            d=OUT/y
            guard(d,7<<30)
            if not d.exists():
                with TemporaryDirectory(dir=OUT) as tmp:
                    folder=Path(tmp)
                    stats=build(db,groups,days,arrays,y,folder)
                    save_new(folder/'年度.json',dict(year=y,stats=stats,binding=mark,eligible=False))
                    folder.rename(d)
            v=read(d/'年度.json')
            check(v['year']==y and v['binding']==mark and v['stats']['positions']==sha(d/'重点位置.parquet'),'分区摘要')
            receipts[y]=sha(d/'年度.json')
            print(y,v['stats']['rows'],receipts[y][:16],flush=True)
        if set(receipts)==set(all_years):
            stats=summarize(db,receipts)
            p=OUT/'原件对照.json'
            print(p,save_new(p,dict(binding=mark,parts=receipts,stats=stats,eligible=False,changed=0)),
                  stats['summary'],stats['transitions'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'观察判定日覆盖.lock'):
        run(sys.argv[1:])
