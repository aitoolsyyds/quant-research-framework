"""Compare exact-symbol and date-bounded candidate lookup without replacing either identity."""
import argparse
from pathlib import Path

from center import M,V,check,read,sha,guard,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import acquisition,save_new
from security_timeline import FILES
from symbol_effective_check import OUT as COR
from daily_tape_rows import OUT as TAPE
from daily_tape_replay import OUT as REPLAY,POLICY as BASE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'报送日与历史代码'/sha(SCRIPT)[:16]/REPLAY.parent.name
POLICY=dict(BASE,目标='实测仅按快照代码检索产生的整行遗漏假象及同名误配风险，保留真实缺口。',
  范围='逐段含全部 CNMS、FORF 原始键。每个时点按候选区间匹配全部身份，离开区间或无角色时不授权补齐。',
  业务边界='证券、公司和会计主体不同。同码对应多个证券时不选，区间也不证明当日可知。交易所、股类、价格和复权仍待核。',
  输入='已独立回查的日报全行、证券主档角色和原始历史区间、三处 Nasdaq 公告边界候选、供应商行情分区。',
  输出='每个历史键全部对应候选，包括无区间、区间号、异码、同名多候选和零量，原区间和修订口径可分别追查。',
  判断规则='精确代码及左闭右开业务日期。仅在候选关系上按三份已核公告做一日调整。按该证券行情角色和对应快照代码回查。只标记查到的记录，不做价格更正。',
  核验依据='原始区间与公告前后版本逐个绑定。必须保留原键原状态。日期覆盖不能当历史可知时间。',
  容差='代码区分大小写和标点。日期精确。调整只改变原边界当日的候选匹配，不使用日期容差。',
  异常分类='同名多解、已见异码、无行情角色、原代码在区间外、缺键、零量、初始规则冲突独立列出。',
  修复方法='回到日历、发行人、类股、停牌、合并与原始报送逐项查证。未解决的差异留在候选层。',
  独立验收='逐列对照原区间，以原始 ZIP 键位图及零量重放核每个候选，覆盖边界前后、同码换公司及异码反例。',
  失败恢复='一段一份，不覆盖上游，分段复算并检查已有结果。')
HASH='7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde'
DATES='629e4e7c6e98c3387af05d75de0aca1c85afe0c479e62392ed3582601f367ef0'

def inputs(n):
    source=TAPE/str(n)/'回查.json'
    replay=REPLAY/str(n)/'独立核对.json'
    stage=read(replay)
    data=read(source)
    tape=source.parent/'逐键.parquet'
    cfg=read(source.parent/'范围.json')
    check(stage['source']==sha(source) and stage['program']==sha(SCRIPT.with_name('daily_tape_replay.py')) and
          stage['snapshot']==V and stage['version']==RULE and stage['plan']==sha(PLAN) and stage['batch']==n
          and stage['groups']==data['groups'] and stage['rows']==data['rows'] and data['file']==sha(tape)
          and data['binding']==sha(source.parent/'范围.json') and cfg['program']==sha(SCRIPT.with_name('daily_tape_rows.py')),'全行对照')
    seq=FILES/'区间.json'
    check(sha(seq)==HASH and read(seq)['binding']==sha(FILES.parent/'范围.json')
          and read(FILES.parent/'范围.json')['program']==sha(SCRIPT.with_name('security_timeline.py')),'区间')
    for name in ('periods.parquet','master.parquet'):
        check(sha(FILES/name)==read(seq)['files'][name],'历史候选区间')
    ref=COR/'边界复核.json'
    check(sha(ref)==DATES and all(sha(COR/name)==h for name,h in read(ref)['refs'].items()),'边界')
    return tape,dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,batch=n,rows=stage['rows'],
          tape=data['file'],replay=sha(replay),timeline=HASH,boundaries=DATES,partitions=cfg['tables'])

def run(n):
    folder=OUT/str(n)
    guard(folder,6<<30)
    tape,config=inputs(n)
    folder.mkdir(parents=True,exist_ok=True)
    binding=save_new(folder/'范围.json',config)
    receipt=folder/'汇总.json'
    dest=folder/'区间查价.parquet'
    with connect() as db:
        q=db.execute
        db.read_parquet(str(tape)).create_view('tape')
        for f in ('periods','master'):
            db.read_parquet(str(FILES/(f+'.parquet'))).create_view(f)
        q("""create temp table span as select security_id,ticker,symbol_hint,valid_from base_from,valid_to base_to,
            valid_from lo,valid_to hi,issue from periods""")
        changes=read(COR/'更正.json')
        for change in changes.values():
            for before,after in zip(change['base'],change['adjusted'],strict=True):
                check(before[:2]==after[:2] and before[4:]==after[4:]==['','NO'],'调整范围')
                rows=q("""update span set lo=?,hi=? where security_id=? and symbol_hint=? and lo=? and hi=? returning issue""",
                       after[2:4]+before[:4]).fetchall()
                check(rows==[('',)],'唯一可调整区间')
        check(len(changes)==3 and not q("""select * from (select *,lag(hi) over(partition by security_id order by lo) prev
              from span) where lo>=hi or prev>lo""").fetchone(),'候选重叠')
        q("""create temp table matches as select t.d,t.feed,t.symbol,s.security_id,s.ticker,m.price_role,s.base_from,
             s.issue,coalesce(s.lo<>s.base_from or s.hi<>s.base_to,false) shifted
             from tape t left join span s on t.symbol=s.symbol_hint and t.d>=s.lo and t.d<s.hi
             left join master m on s.security_id=m.security_id and s.ticker=m.ticker""")
        q("create temp table keys as select distinct d,ticker,price_role from matches where price_role is not null")
        tables=acquisition()['tables']
        q('create temp table activity(d varchar,ticker varchar,price_role varchar,activity varchar)')
        years={v[0] for v in q('select distinct left(d,4) from tape').fetchall()}
        for role in ('stocks','funds'):
            paths=checked_manifest(role,tables)
            check(tables[role]['manifest']==config['partitions'][role],'版本漂移')
            for f in sorted(paths):
                if Path(f).parent.name[5:] not in years:continue
                q("""insert into activity select date,ticker,?,if(regexp_full_match(volume,'[+]?0+([.]0+)?([eE][+-]?[0-9]+)?'),'ZERO','POS')
                  from read_parquet(?,hive_partitioning=false) semi join
                   (select d as date,ticker from keys where price_role=?) k using(date,ticker)""",[role,f,role])
        q("""create temp view result as select m.*,case when security_id is null then 'NO_INTERVAL'
               when m.price_role is null then 'NO_ROLE' else coalesce(a.activity,'NONE') end as status
              from matches m left join activity a using(d,ticker,price_role)""")
        temp=dest if dest.exists() else folder/'临时.parquet'
        if receipt.exists():check(dest.exists() and sha(dest)==read(receipt)['file'],'回执变化')
        if not dest.exists():
            q(f"""copy (select * from result order by d,feed,symbol,security_id) to '{temp}' (format parquet,compression zstd)""")
        db.read_parquet(str(temp)).create_view('stored')
        for a,b in [('result','stored'),('stored','result')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'逐键读回')
        counts=q("""with stats as (select d,feed,symbol,count(*) n, max(ticker) resolved_name, max(status) activity, max(issue) issue
            from stored group by all)
            select feed,stock,fund,case when n>1 then 'MULTIPLE' when resolved_name is null then 'NO_INTERVAL'
             when issue<>'' then 'RESTRICTED' when resolved_name=symbol then 'SAME' else 'ALIAS' end match_type,
            if(n>1,'UNRESOLVED',activity),count(*),sum(n)::bigint
            from stats join tape using(d,feed,symbol) group by all order by 1,2,3,4,5""").fetchall()
        check(sum(r[5] for r in counts)==config['rows'] and sum(r[6] for r in counts)==q('select count(*) from stored').fetchone()[0]
              and sha(SCRIPT)==config['program'] and sha(tape)==config['tape'],'分母或版本')
        if not dest.exists():temp.replace(dest)
        result=dict(binding=binding,file=sha(dest),rows=config['rows'],segments=sum(r[6] for r in counts),
                    groups=[list(r) for r in counts],eligible=False)
        print(n,receipt,save_new(receipt,result),result['rows'],len(counts),flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('batch',type=int,choices=range(1,5))
    with external_output_lock(M/'报送日与历史代码.lock'):run(parser.parse_args().batch)
