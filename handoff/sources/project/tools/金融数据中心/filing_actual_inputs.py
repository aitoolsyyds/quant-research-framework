"""Audit input selection for all archived observations by the bound historical operator. Does not compute any signal."""
import os,tempfile,hashlib
from pathlib import Path
from center import M,V,read,sha,check,external_output_lock,guard
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from filing_case_sources import OUT as RAW,REF,REPORT,SCOPE,gp,CASES
from filing_archive_map import PROOF as MAP
from filing_case_proof import PROOF as PRIMARY,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'原试算分支字段实用范围'/sha(SCRIPT)[:16]
DATA=OUT/'逐次引用.parquet'
RESULT=OUT/'字段关联.json'
POLICY=dict(BASE,目标='用当时程序中实际选择的年度或四季分支，追查每个输入字段的引用和旧版数值受影响范围。',
 范围='132个月全部原存档，包括无值、备选和被选中分支；不执行因子计算。全部异常引用按原始键和旧版行号核对。',
 输入='绑定的四季算子、月末程序和旧试算结果以及旧包、快照、原报原件及独立证明。',
 判断规则='只在有值且所选分支期末使用资产。年度毛利直接取gp，来源空缺才检查收入和成本备用。四季仅累计收入和成本，资产不用较早季。未选分支、未产值分列。先按原键，再按主档编号单列改名候选。缺少身份确证不作拼接。',
 业务边界='审查已有输入，不开展收益比较或信号计算。数值无差异不证明披露时点、会计口径、修订可用性或历史资格。仅覆盖旧版实际程序与原资料。',
 独立验收='逐月从数据记录的原生列表再核对选用、期末及实际字段；按未采用、空缺、期末及前期窗口分别汇总。')
def inputs():
    check(sha(PRIMARY)=='1fb51b7812b417eed1c443df019664d4956fbfc3f054e26420e95e3e7da281b4'
       and sha(MAP)=='3f86bdbf7ceec36252cb38be667a6bb6330df832e583299a0053067a47ca1a2a'
       and read(PRIMARY)['binding']==read(MAP)['source']==sha(REPORT),'复核')
    cfg=read(RAW/'范围.json')
    check(cfg['plan']==sha(PLAN) and cfg['scope']==sha(SCOPE) and cfg['tracked']==sha(CASES)
       and cfg['ref']==sha(REF) and cfg['formula']==sha(gp/'输入.json'),'存档')
    impl=read(gp/'输入.json')['pins']
    check(all(sha(Path(p))==h for p,h in impl.items()) and not read(gp/'输入.json')['strict_known_at_proven'],'绑定方法')
    methods={Path(p).name:Path(p).read_text() for p in impl if p.endswith('.py')}
    for name,token in [('operators.py',"'gp_at':('gp','assets',1,0)"),('flow_context.py',"return self.read('revenue')-self.read('cor')"),
           ('flow_context.py',"try:return self.read('gp')"),('flow_context.py','FLOWS.intersection(row)'),('gp_history.py','end=max(records)')]:
        check(token in methods[name],name)
    old=read(REF);months={}
    for yr in range(2015,2026):
        for m in range(1,13):
            label=f'{yr}-{m:02d}'
            p=gp/(label+'.parquet')
            r=read(p.with_suffix('.json'))
            check(r['month']==label and r['path']==str(p) and r['sha256']==sha(p)==old['months'][str(p)] and r['binding']==cfg['formula'],label)
            months[label]=sha(p.with_suffix('.json'))
    check(len(months)==len(old['months'])==132 and sha(Path(old['fact']['path']))==old['fact']['sha256'],'月末归档')
    originals=read(RAW/'base.json');new=read(RAW/'snapshot.json')
    check(sha(RAW/'base.json')==read(REPORT)['base'] and sha(RAW/'snapshot.json')==read(REPORT)['current'],'原包位置')
    return old,months,cfg,originals,new
def run():
    guard(OUT,4<<30)
    old,months,cfg,base,new=inputs()
    with connect() as db:
        sql=db.execute
        db.read_parquet(list(old['months']),hive_partitioning=False).create_view('m')
        db.read_parquet(old['fact']['path'],hive_partitioning=False).create_view('h')
        check(sql("""select count(*),count(distinct(security_id,observation_date)),count(exact),
         countif(release_state is distinct from 'HELD_CLOCK' and exact is not null),
         countif(source_id is distinct from 'JKP153:gp_at' or formula_version is distinct from 'SHARADAR_JKP_NATIVE_STRICT4Q_gp_at_V10') from m""").fetchone()==(346942,346942,210700,0,0),'范围')
        sql('create temp table diff(ordinal bigint,category varchar,candidate varchar,candidate_row bigint)')
        sql('create temp table targets(ordinal bigint,target varchar,focus boolean,asset_flag boolean)')
        mapped=read(MAP)['diff']
        sql('insert into diff select unnest(?),unnest(?),unnest(?),unnest(?)',[list(map(int,mapped)),*[ [r[k] for r in mapped.values()] for k in ['state','candidate','ordinal']]])
        source=read(SCOPE)['fields'];assets={(x['ticker'],x['dimension'],x['date'],x['reportperiod']) for x in source if x['field']=='assets'}
        targets=[(v['legacy'],u,v['focus'],tuple(cfg['targets'][int(u)]) in assets) for u,v in read(REPORT)['keys'].items() if v['legacy'] is not None]
        sql('insert into targets select unnest(?),unnest(?),unnest(?),unnest(?)',[list(x) for x in zip(*targets)])
        sql('create temp table rawmap as select unnest(?)::bigint ordinal,unnest(?)::bigint base_pos',[list(map(int,base['raw_positions'])),list(base['raw_positions'].values())])
        sql('create temp table newmap as select unnest(?)::bigint ordinal,unnest(?)::bigint new_pos',[list(map(int,new['raw_positions'])),list(new['raw_positions'].values())])
        sql("""create temp table used as with a as (
             select security_id,observation_date,reportperiod anchor,route,exact is not null as chosen,'ARY' branch,
                 unnest(annual_ordinals) ordinal from m
             union all select security_id,observation_date,reportperiod,route,exact is not null,'ARQ',
                 unnest(quarter_ordinals) from m)
            select a.security_id,a.observation_date,a.ordinal,a.branch,a.route,base_pos,new_pos,
             d.category,d.candidate,d.candidate_row,t.target,t.focus,t.asset_flag,
             case when not a.chosen then 'NO_VALUE' when a.route<>a.branch then 'OTHER_BRANCH'
                when a.anchor=h.reportperiod then 'SAME_PERIOD' else 'WINDOW' end as dependency,
             a.chosen and a.route=a.branch and a.anchor=h.reportperiod as reads_assets,
             a.chosen and a.route=a.branch and a.branch='ARY' and h.gp<>'' as reads_gp,
             a.chosen and a.route=a.branch and (a.branch='ARQ' or h.gp='') as reads_revenue_cor
            from a join h on a.ordinal=h.ordinal and a.security_id=h.security_id and a.branch=h.dimension
            join rawmap b on a.ordinal=b.ordinal left join newmap n on a.ordinal=n.ordinal
            left join targets t on a.ordinal=t.ordinal left join diff d on a.ordinal=d.ordinal""")
        check(sql("""select count(*),count(distinct(security_id,observation_date,ordinal,branch)),countif(reads_assets),
            countif(reads_gp),countif(reads_revenue_cor),countif((new_pos is null) and category is null) from used""").fetchone()
            ==(1653630,1653630,210700,60612,600352,0),'分支总数')
        check(sql("""select count(*) from (select security_id,observation_date,countif(reads_assets) n,countif(reads_gp) g,
           countif(reads_revenue_cor) r from used where dependency in ('SAME_PERIOD','WINDOW') group by 1,2
           having n<>1 or not ((g=1 and r=0) or (g=0 and r=4)))""").fetchone()==(0,),'逐值输入')
        def totals(criterion):
            return [list(r) for r in sql(f"""select dependency,count(*),count(distinct(security_id,observation_date)),
                countif(reads_assets),countif(reads_gp),countif(reads_revenue_cor) from used where {criterion} group by 1 order by 1""").fetchall()]
        stats={k:totals(crit) for k,crit in {'all':'true','flagged':'target is not null','asset':'asset_flag','focus':'focus',
           'focus_assets':'focus and asset_flag','symbol':"category='SYMBOL'",'unmapped':"category='NO_KEY'",'numeric':"category='FIELD'"}.items()}
        check(not stats['numeric'] and not stats['unmapped'],'存在影响待复核')
        detail=[list(r) for r in sql("""select h.ticker,u.observation_date,u.branch,h.reportperiod,u.ordinal,dependency,reads_assets,reads_gp,reads_revenue_cor,asset_flag
                from used u join h using(ordinal) where focus order by 1,2,3,4""").fetchall()]
        OUT.parent.mkdir(parents=True,exist_ok=True)
        if not OUT.exists():
            with tempfile.TemporaryDirectory(dir=OUT.parent) as s:
                f=Path(s)/'evidence';f.mkdir()
                p=f/DATA.name
                sql(f"copy (select * from used order by observation_date,security_id,branch,ordinal) to '{p}' (format parquet, compression zstd)").fetchall()
                record=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=POLICY,source=sha(PRIMARY),mapping=sha(MAP),positions=sha(REPORT),
                    months=months,stats=stats,focus=detail,data=sha(p),eligible=False,corrected=0)
                save_new(f/RESULT.name,record)
                guard(OUT,3<<30);os.rename(f,OUT)
        check(read(RESULT)['data']==sha(DATA) and read(RESULT)['stats']==stats and sql("""select count(*) from (
        (select * from used except all select * from read_parquet(?)) union all (select * from read_parquet(?) except all select * from used))""",
            [str(DATA),str(DATA)]).fetchone()==(0,),'读回')
        print(sha(RESULT),stats['focus'],stats['focus_assets'],stats['symbol'],flush=True)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
