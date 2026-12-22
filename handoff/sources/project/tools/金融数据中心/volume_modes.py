"""Full Q07 base reconciliation. Sparse, retrospective volume diagnostics only."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
import csv,sys
from center import M,V,guard,sha,check,read,external_output_lock
from governance import RULE,WORK,PLAN,SNAP,QUEUE
from evidence import acquisition,save_new
from normalize import connect
from quote_check import raw_origin,checked_manifest
from replay_quote_matches import REF,CROSS
from daily_tape_rows import OUT as TAPE
from daily_tape_replay import OUT as AUDIT
from research_gp_packages import persist
from kibot_reference import RULES
SCRIPT=Path(__file__)
OUT=WORK/'V2.2成交量分区复核'/sha(SCRIPT)[:16]
REPORT=OUT/'全量对照.json'
MANUAL=M/'现行执行手册.md'
MODES=['raw','split','full']
POLICY=dict(RULES,目标='股票、基金全部年度复核 OHLCV，定位原始量和两种复权量之间的零量异常以及历史拆股口径比较漏掉的候选。',
 范围='按冻结的 Q07 表与年份列全分母，逐键检查 Q06 对照及 Q07 原包数字标志。联查已验四段 CNMS 与 FORF。',
 输入='冻结分区、原始十进制重放、Kibot 三种索引、旧对照、监管日报独立复核。',
 判断规则='A 缺行 I 数字异常 Z 为零 P 正量。三种序列均属同一来源。量以原文判零。未复权、调整量、监管分市场子集只比较有无正量，不比较股数。',
 输出='主表零量、任一对照零量或无效、正常对照按表和年度留逐键索引。每种形态按代码与日期字典序取首例。其余只留汇总和源引用。',
 异常分类='未证明交易身份和时段时差异仅标待核。不得从报告推断实际成交、停牌或价格错误。',
 独立验收='回读对照原始行和相同日期所有口径、主表原量，核对有报送与没有报送两侧。计数与 Q07 分母对齐。',
 完成条件='原包和分区键级数值及异常分层有回读方可登记基础覆盖。交易资格和实盘成交状态仍须单独确认。')
TAPE_HASH=['3e10473953a9152ef5c18945e324e09436e032eb90a08112985e4591df968cdd','0646fb27a33610e7309ff6bfd9861fc9c9fead19ea6a5515d50b0895a521a171','4e2023e74d57f2fc02389b500f182849bf063d31fda649a9257b5d782330d535','78a3afa0b62636f61bed6f85b6b41cf99feb5e5de54d201089ca78bd5a5e3d7e']
def add(pins,p,h):
    check(sha(p)==h==pins.setdefault(str(p),h),'版本变化 '+str(p))
    return str(p)
def prepare(db,pins):
    k=REF.parent/'核对索引.json'
    for p,h in [(k,'7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7'),
        (REF,'1f5b928b10f41c141b83c063aa6f4822fd1cf7bdee61ec94904b5bc6d3932d49'),
        (CROSS,'c4e60d36623940a5ab0f266552c1254fdc6163a02f5824497bf1ecba072cd190'),
        (QUEUE,read(PLAN)['artifacts'][QUEUE.name]),(MANUAL,'a0b72ebb23535cd3a3df32acf41f1300e49b1181b5291333f94ea4ce8853d1be')]:
        add(pins,p,h)
    q=db.execute
    check(read(k)['binding']==sha(REF) and read(REF)['plan']==read(CROSS)['plan']==sha(PLAN),'规则')
    for mode in MODES:
        f=k.parent/(mode+'.json')
        add(pins,f,read(k)['receipts'][mode])
        rec=read(f)
        check(rec['mode']==mode and rec['binding']==sha(REF),'模式')
        db.read_parquet(add(pins,Path(rec['file']),rec['sha256'])).create_view('k'+mode)
    paths=[]
    for i,h in enumerate(TAPE_HASH,1):
        r=AUDIT/str(i)/'独立核对.json'
        add(pins,r,h)
        f=TAPE/str(i)/'回查.json'
        add(pins,f,read(r)['source'])
        paths.append(add(pins,f.parent/'逐键.parquet',read(f)['file']))
    db.read_parquet(paths).create_view('reports')
    q("""create temp table tapes as select symbol ticker,d as date,
        bool_or(feed='CNMS' and reported::decimal(38,12)>0) cn,
        bool_or(feed='FORF' and reported::decimal(38,12)>0) otc from reports group by 1,2""")
    q("create temp table flagged as "+' union '.join("select ticker,date from k"+m+" where flags&31<>0" for m in MODES))
    with QUEUE.open(encoding='utf-8-sig') as f:jobs=[r for r in csv.DictReader(f) if r['parent']=='Q07']
    check(len(jobs)==len(set(j['id'] for j in jobs))==len(read(CROSS)['partitions'])==60,'范围')
    return jobs

def year(db,y):
    for mode in MODES:
        db.execute(f"""create or replace temp table y{mode} as select ticker,date,
          case when flags&15<>0 then 'I' when flags&16<>0 then 'Z' else 'P' end as kind,
          ordinal from k{mode} where date between '{y}-01-01' and '{y}-12-31'""")
def part(db,t,y,j,flags):
    q=db.execute
    name=t+'-'+y+'.json'
    inputs={}
    p=CROSS.parent/name
    add(inputs,p,read(CROSS)['partitions'][name])
    old=read(p)
    check(old['binding']==read(CROSS)['binding'],'旧口径')
    for table,path,h in [('past',Path(old['file']),old['sha256']),('bits',flags,sha(flags)),('bars',Path(j['input']),j['expected_sha256'])]:
        db.read_parquet(add(inputs,path,h),hive_partitioning=False).create_view(table,replace=True)
    total=old['counts']['rows']
    q("""create or replace temp table b as select ticker,date,flags,volume,identity_hint,volume_state,
        primary_zero,zero_moving,permaticker,split_state,raw_state,full_state from bars
        join bits using(ticker,date) join past using(ticker,date)""")
    counts=q("""select count(*),count(distinct(ticker,date)),countif(flags&15<>0),
      countif((flags&16<>0) is distinct from primary_zero or (flags&48=48) is distinct from zero_moving),
      countif(primary_zero),countif(zero_moving),countif(flags&128<>0),countif(flags&256<>0),
      countif(volume is null or not regexp_full_match(volume,'[0-9]+([.][0-9]+)?([eE][-+]?[0-9]+)?')),
      countif(primary_zero is distinct from regexp_full_match(split_part(lower(volume),'e',1),'0+([.]0+)?')) from b""").fetchone()
    check(counts[:6]==(total,total,0,0,old['counts']['zero'],old['counts']['zero_moving']) and counts[-2:]==(0,0)
      and all(q('select count(*) from '+v).fetchone()==(total,) for v in ['past','bits','bars']),'键或零量不一致 '+str(counts))
    q("""create or replace temp table subset as with allkeys as
        (select b.*,f.ticker is not null flagged from b left join flagged f using(ticker,date)),
        sample as (select ticker,date from allkeys where not flagged and not primary_zero and flags&256=0
        and volume_state='BOTH_POSITIVE' order by ticker,date limit 1)
        select * from allkeys where flagged or primary_zero union all select a.* from allkeys a join sample using(ticker,date)""")
    q("""create or replace temp table outrows as select b.*,
        coalesce(r.kind,'A')||coalesce(s.kind,'A')||coalesce(f.kind,'A') modes,
        r.ordinal raw_row,s.ordinal split_row,f.ordinal full_row,cn,otc,
        not primary_zero and not flagged as control_row from subset b
        left join yraw r using(ticker,date) left join ysplit s using(ticker,date)
        left join yfull f using(ticker,date) left join tapes using(ticker,date)""")
    bad=' or '.join(f"(({m}_state='ABSENT') is distinct from (modes[{i}]='A') or ({m}_state='BAD_REFERENCE') is distinct from (modes[{i}]='I'))" for i,m in enumerate(MODES,1))
    n=q('select count(*) from subset').fetchone()[0]
    check(q(f"""select count(*),count(distinct(ticker,date)),countif({bad}),
        countif(flagged is distinct from regexp_matches(modes,'[IZ]')),
        countif(volume_state is distinct from case modes[2] when 'A' then 'ABSENT' when 'I' then 'BAD_REFERENCE'
           when 'Z' then if(primary_zero,'BOTH_ZERO','REFERENCE_ZERO_ONLY') else if(primary_zero,'PRIMARY_ZERO_ONLY','BOTH_POSITIVE') end)
        from outrows""").fetchone()==(n,n,0,0,0),'三模式比对')
    stats=dict(zip(['rows','distinct_keys','hard_errors','flags_mismatch','zero','zero_moving','subunit','fractional'],counts[:8]))
    stats.update(zip(['indexed','controls','different_zero','new_signal','same_vendor_divergence','invalid_ref','positive_report_zero','positive_report_zero_no_kibot','no_kibot_zero'],
        q("""with a as (select *,if(primary_zero,contains(modes,'P'),contains(modes,'Z')) differing from outrows)
        select count(*),countif(control_row),countif(differing),countif(differing and volume_state not in
        ('PRIMARY_ZERO_ONLY','REFERENCE_ZERO_ONLY')),countif(contains(modes,'P') and contains(modes,'Z')),
        countif(contains(modes,'I')),countif((cn or otc) and primary_zero),countif((cn or otc) and modes='AAA' and primary_zero),
        countif(modes='AAA' and primary_zero) from a""").fetchone()))
    directory=OUT/name[:-5]
    with TemporaryDirectory(dir=OUT) as tmp:
        folder=Path(tmp)
        files=persist(db,folder,[('零量与对照','outrows','ticker,date')])
        record=dict(id=j['id'],source=inputs,files=files,stats=stats,version=RULE,snapshot=V,program=sha(SCRIPT),plan=sha(PLAN),eligible=False)
        save_new(folder/'回执.json',record)
        folder.rename(directory)
    return record
def run(years):
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    proof=acquisition()['tables']
    pins={str(SCRIPT):sha(SCRIPT)}
    sections={};summary={}
    with connect() as db:
        jobs=prepare(db,pins)
        for t in ('stocks','funds'):
            r,parts,audit,cfg=raw_origin(t,proof)
            add(pins,r,sha(r))
            add(pins,Path(read(SNAP)[t]['path']),proof[t]['sha256'])
            check(checked_manifest(t,proof)=={j['input']:j['expected_sha256'] for j in jobs if j['dataset']==t},'分区')
            sections[t]=parts
            summary[t]=Counter()
        check(not years or set(years)<=set(sections['stocks']),'年份')
        binding=save_new(OUT/'规则与范围.json',dict(policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=pins,jobs=jobs))
        details={}
        for y in sorted(years or sections['stocks']):
            year(db,y)
            for t in ('stocks','funds'):
                guard(OUT,3<<30)
                j,=[j for j in jobs if j['dataset']==t and Path(j['input']).parent.name=='year='+y]
                f=OUT/(t+'-'+y)/'回执.json'
                if not f.exists():part(db,t,y,j,sections[t][y])
                a=read(f)
                check(a['id']==j['id'] and a['program']==sha(SCRIPT) and a['plan']==sha(PLAN)
                    and a['source'][j['input']]==j['expected_sha256'] and a['source'][str(sections[t][y])]==sha(sections[t][y])
                    and all(sha(f.parent/k)==h for k,h in a['files'].items()) and all(sha(Path(k))==h for k,h in a['source'].items()),'恢复')
                details[str(f)]=sha(f)
                summary[t].update(a['stats'])
            print(y,summary['stocks']['rows'],summary['funds']['rows'],flush=True)
        if not years:
            check(len(details)==60 and all(summary[t]['rows']==proof[t]['rows'] for t in sections),'完整性')
            check(all(sha(Path(k))==h for k,h in pins.items()),'来源漂移')
            print(REPORT,save_new(REPORT,dict(source={**pins,**details},stats=dict(summary),binding=binding,
              manual=sha(MANUAL),plan=sha(PLAN),version=RULE,snapshot=V,eligible=False,applied=False)),summary,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'成交量分区复核.lock'):run(sys.argv[1:])
