"""Map unresolved action references to frozen component inputs and modeled observation keys, without running factors."""
from collections import Counter,defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
from center import M,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import save_new
from normalize import connect
from key_roles import OUT as ROLES, RAW, TABLES, POLICY as BASE
from key_role_replay import PROOF as AUDIT
from key_origins import records
from requirement_check import CURRENT,OUT as REQ,GROUPS
from usage import collect,PURPOSES
from catalog import check_eligibility

SCRIPT=Path(__file__)
OUT=WORK/'未解引用与研究输入'/sha(SCRIPT)[:16]/ROLES.parent.name
PART=OUT/'全期'
REPORT=PART/'研究范围.json'
POLICY=dict(BASE,目标='区分五张待核表是否进入公式、公共输入或历史身份。将公司行动问题投射到早期建模范围，保留未关联项。',
 范围='527 因子、578 组件、13 组、24 份定义、1716 主批及 528 个首批。逐月读取四套已冻结研究键。收益标签仍需专门的退市与对价核验。',
 业务边界='仅比较同日及同证券。事件影响可能早于或晚于观察日。重合不代表数值错误，未重合不代表没有影响。历史使用仍须核资格、许可和时点。',
 输入='主键位置和分类回读、要求清单及独立复核、原证券主档及行动、月末和日频候选键。',
 判断规则='核全部原字段主键及经济值，按旧版 stock 主档永久号分别追查两方。历史代码仅用于主侧，不把旧码视作交易对方。日期精确相同才计直接重合。未知资格单列。',
 输出='逐原始行、旧输入版本、角色、价值变化、各批次及用途重合。不能把批次数和证券数相加。',
 独立验收='按原始 ZIP 数据记录号查全键和值，另以 Python 按旧版主档和逐月候选重算 SQL 同日结果。保留缺证和代码歧义。',
 完成条件='所有未解行动、全部批次输入、候选键和未满足的条件分别核对，正式资格不变。')
SAME=('listed','initiated','tickerchangefrom','tickerchangeto','spacunitseparation')

def config():
    key=read(AUDIT)
    check(sha(AUDIT)=='9419d7856e8ec08cfc865b9d684318ea7b1b2bf6a4a990628104254907bb1107'
      and all(sha(AUDIT.parent/(k+'.json'))==h for k,h in key['tests'].items())
      and sha(AUDIT.parent/'输入.json')==key['binding'],'独立原件')
    src=read(AUDIT.parent/'输入.json')
    check(sha(ROLES/'规则.json')==src['source'] and read(ROLES/'规则.json')['origin']==sha(RAW/'任务.json')
          and sha(SNAP)==read(RAW/'任务.json')['inventory'],'索引')
    for t,h in src['reports'].items():
        p=ROLES/t/'诊断.json'
        check(sha(p)==h and sha(p.parent/(t+'.parquet'))==read(p)['stats']['digest'] and
            sha(RAW/t/'范围.json')==read(ROLES/'规则.json')['refs'][t] and
            sha(RAW/t/'原始位置.parquet')==read(RAW/t/'范围.json')['file'],'追溯 '+t)
    proof=REQ/'独立复核.json'
    bridge=CURRENT/'依赖对照.json'
    check(sha(proof)=='1450e222242ab1ee6d41609bcd126922d4e9d57037d20155e297cb57922a1f4a'
       and sha(bridge)=='1b5cf3c745e62768be75daf8c10a0390366e0151038326428067f42c65ebdae7'
       and read(proof)['plan']==sha(PLAN)==read(bridge)['plan'],'组件版本')
    for directory,items in [(REQ,read(proof)['refs']),(CURRENT,read(bridge)['outputs']),(Path('.'),read(REQ/'来源.json'))]:
        check(all(sha(directory/k)==v for k,v in items.items()),'定义或入口变化')
    common=read(CURRENT/'范围.json')['common']
    groups,meta=collect()
    for k in ('security','roster','actions'):
        r=common[k]
        check(Path(r['path']).resolve()==Path(r['resolved_path']) and sha(Path(r['resolved_path']))==r['observed_file_sha256'],'旧入口 '+k)
    check(meta['roster']==common['roster']['observed_file_sha256'],'历史范围')
    return dict(program=sha(SCRIPT),rule=POLICY,version=RULE,plan=sha(PLAN),audit=sha(AUDIT),requirements=sha(proof),
       components=sha(bridge),groups=groups,common={k:common[k] for k in ('security','roster','actions')},
       meta=meta,eligible=False)

def scope(db,cfg):
    q=db.execute
    db.read_parquet(str(CURRENT/'批次关联.parquet')).create_view('edges')
    rows=read(CURRENT/'组件关联.json')
    components={(r['source_id'],r['component'],r['formula_version']) for r in rows}
    check(len(components)==len(rows)==578 and len({r['definition'] for r in rows})==24 and
          {tuple(r) for r in q('select distinct source_id,component,formula_version from edges').fetchall()}==components,'组件映射')
    check(q("""select count(*),count(distinct source_id),count(distinct lane),count(distinct month),
          count(distinct batch_id),countif(eligible) from edges""").fetchall()==[(76824,527,13,132,2244,0)],'全范围')
    raw=defaultdict(set)
    for r in rows:
        for field in r['direct']: raw[field.split('.')[0]].add(r['source_id'])
    usage=[list(v) for v in q("""select kind,list_contains(string_split(inputs,','),'actions') requires_actions,
       count(distinct source_id),count(distinct (source_id,component)),count(distinct batch_id),count(*)
       from edges group by 1,2 order by 1,2""").fetchall()]
    return dict(direct_factor_count={k:len(raw[k]) for k in sorted(set(raw)|set(TABLES))},inputs=usage,
                direct_hit={t:sorted(raw[t]) for t in TABLES})

def map_actions(db,cfg,work):
    q=db.execute
    a=cfg['common']
    db.read_parquet(a['actions']['resolved_path']).create_view('prior')
    db.read_csv(a['security']['resolved_path'],all_varchar=True).create_view('sm')
    db.read_parquet(a['roster']['resolved_path']).create_view('pop')
    db.read_parquet(str(RAW/'actions/原始位置.parquet')).create_view('idx')
    db.read_parquet(str(ROLES/'actions/actions.parquet')).create_view('marks')
    files=list(read(ROLES/'规则.json')['files']['actions'].items())
    check(all(sha(Path(k))==h for k,h in files),'公司行动输入')
    db.read_parquet([k for k,_ in files],hive_partitioning=False).create_view('now_actions')
    q("""create temp table crosswalk as select i.original_row,i.date,i.action,i.ticker,i.name,i.contraticker,i.contraname,
        m.marker,m.primary_state,m.peer_state,n.value,
        case when p.date is null then 'NO_OLD_KEY' when p.value is distinct from n.value then 'VALUE_CHANGED'
         else 'SAME_VALUE' end old_status,s.security_id primary_id,
        case when i.action not in ('listed','initiated','tickerchangefrom','tickerchangeto','spacunitseparation')
        then b.security_id end peer_id
        from idx i join marks m using(original_row,reason_mask,date,action)
        join now_actions n using(date,action,ticker,name,contraticker,contraname)
        left join prior p using(date,action,ticker,name,contraticker,contraname)
        left join sm s on p.permaticker::varchar=s.permaticker and p.ticker=s.ticker
        left join sm b on p.contra_permaticker::varchar=b.permaticker and p.contraticker=b.ticker
        where m.risk='D'""")
    check(q('select count(*),count(distinct original_row) from crosswalk').fetchall()==[(25186,25186)],'行动范围')
    records_by_key={}
    raw_values={}
    for i,d,a1,t,n,s,name,v,old,main,peer in q("""select original_row,date,action,ticker,name,contraticker,contraname,
            value,old_status,primary_id,peer_id from crosswalk""").fetchall():
        k=d,a1,t,n,s,name
        check(k not in records_by_key,'重键')
        records_by_key[k]=(i,old,main,peer)
        raw_values[i]=(d,a1,t,n,v,s,name)
    for i,row in enumerate(records('actions',read(RAW/'任务.json')),1):
        if i in raw_values: check(tuple(row)==raw_values.pop(i),'原件行')
    check(not raw_values,'缺原件')
    ids={}
    with Path(a['security']['resolved_path']).open(encoding='utf-8-sig',newline='') as f:
        for row in csv.DictReader(f,strict=True):
            check(row['ticker'] not in ids and row['security_id']=='SHARADAR:'+row['permaticker'],'旧股票主档')
            ids[row['ticker']]=row['security_id']
    expected=defaultdict(set)
    known=set()
    amounts={i:v for i,v in q('select original_row,value from crosswalk').fetchall()}
    cur=q('select date,action,ticker,name,contraticker,contraname,value from prior')
    while block:=cur.fetchmany(32768):
        for *parts,v in block:
            k=tuple(parts)
            if k not in records_by_key: continue
            d,act,t,_,s,_=parts
            i,old,main,peer=records_by_key[k]
            check(i not in known and (old,main,peer)==('SAME_VALUE' if v==amounts[i] else 'VALUE_CHANGED',
                  ids.get(t),None if act in SAME else ids.get(s)),'历史键或交易对方 '+str(i))
            known.add(i)
            for security_id in (main,peer):
                if security_id:expected[security_id,d].add(i)
    check(known=={i for i,old,_,_ in records_by_key.values() if old!='NO_OLD_KEY'},'旧输入覆盖')
    q("""create temp table affected as select original_row,date,primary_id security_id from crosswalk where primary_id is not null
         union select original_row,date,peer_id from crosswalk where peer_id is not null""")
    check(set(q('select * from affected').fetchall())=={(i,d,s) for (s,d),ref in expected.items() for i in ref},'受影响主体')
    q("""create temp table roster as select security_id,last_month_session as day,eligible,eligibility_unknown
           from pop where score_month between 201501 and 202512""")
    check(q("""select count(*),count(distinct (security_id,day)),countif(eligible and eligibility_unknown) from roster""").fetchall()==[(2778864,2778864,0)],'旧月末分母')
    path=work/'版本引用.parquet'
    q("""copy (select original_row,date,action,marker,primary_state,peer_state,old_status,primary_id,peer_id
        from crosswalk order by original_row) to ? (format parquet,compression zstd)""",[str(path)])
    versions=[list(v) for v in q("""select old_status,count(*),countif(primary_id is not null or peer_id is not null),
            countif(date between '2015-01-01' and '2025-12-31') from crosswalk group by 1 order by 1""").fetchall()]
    return expected,versions

def overlaps(db,groups,expected,work):
    q=db.execute
    outputs={}
    for lane,parts in sorted(groups.items()):
        months={p['batch']:(p['month'],p['rows']) for p in parts}
        db.read_parquet([p['path'] for p in parts],hive_partitioning=False).create_view('scope_rows',replace=True)
        bound=dict((k,(m,n)) for k,m,n in q("""select e.batch_id,e.month,count(*) from edges e join scope_rows r
                    on e.month=substr(r.observation_date,1,7) and e.source_id=r.source_id and e.component=r.component
                    and e.formula_version=r.formula_version and r.observation_date between e.first_date and e.last_date
                    where e.kind='mvp' and e.lane=? group by 1,2""",[lane]).fetchall())
        check(months==bound,'批次定义或观察期 '+lane)
        total,unique=q('select count(*),count(distinct (security_id,observation_date)) from scope_rows').fetchall()[0]
        check(total==unique==sum(v[1] for v in bound.values()),'观察键')
        if lane in ('month56','fiscal'):
            check(not q("""select 1 from (select security_id,day from roster where eligible except all
                    select security_id,observation_date from scope_rows) limit 1""").fetchall() and
                  q('select count(*) from roster where eligible').fetchall()[0][0]==total,'月末合资格旧范围')
        q("""create or replace temp table hits as
              select a.original_row,a.date,a.security_id from scope_rows r join affected a on
              r.security_id=a.security_id and r.observation_date=a.date""")
        links=set(q('select * from hits').fetchall())
        trial=set()
        cur=q('select security_id,observation_date from scope_rows')
        while block:=cur.fetchmany(65536):
            for s,d in block:
                if (s,d) in expected:
                    trial.update((i,d,s) for i in expected[s,d])
        check(links==trial,'同日原件和批次交集')
        q('copy (select * from hits order by all) to ? (format parquet,compression zstd)',[str(work/(lane+'.parquet'))])
        check(set(q('select * from read_parquet(?)',[str(work/(lane+'.parquet'))]).fetchall())==trial,'验证落盘')
        outputs[lane]=dict(keys=total,unknown=sum(p['unknown'] for p in parts),batches=len(bound),links=len(links),
             action_rows=len({x[0] for x in links}),security_days=len({x[1:] for x in links}),
             securities=len({x[2] for x in links}),months=len({x[1][:7] for x in links}),
             eligibility=check_eligibility(PURPOSES[lane]))
        print(lane,outputs[lane],flush=True)
    return outputs

def run():
    guard(OUT,6<<30)
    cfg=config()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'条件.json',cfg)
    if not PART.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            work=Path(tmp)
            requirements=scope(db,cfg)
            expected,versions=map_actions(db,cfg,work)
            print(requirements,versions,flush=True)
            exposures=overlaps(db,cfg['groups'],expected,work)
            doc=dict(binding=mark,requirements=requirements,legacy=versions,exposures=exposures,
                 files={p.name:sha(p) for p in work.glob('*.parquet')},eligible=False,corrected=0)
            save_new(work/REPORT.name,doc)
            work.rename(PART)
    result=read(REPORT)
    check(mark==result['binding'] and all(sha(PART/n)==h for n,h in result['files'].items()),'版本回读')
    print(REPORT,sha(REPORT))

if __name__=='__main__':
    with external_output_lock(M/'主键用途影响.lock'):
        run()
