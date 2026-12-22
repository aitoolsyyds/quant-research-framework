"""Reconcile expected reference keys from the frozen schemas, usage and inverse event contracts."""
import argparse
import csv
from pathlib import Path
import tempfile
import zipfile
import io
from center import O,M,V,read,sha,check,guard,external_output_lock
from governance import SNAP,FIELDS,PLAN,WORK,QUEUE,RULE
from evidence import acquisition,save_new
from quote_check import checked_manifest
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'主档和行动应有键'/sha(SCRIPT)[:16]
MASTER=['stocks','funds','fundamentals','insiders','holdings_investor']
KEYS=['actions','tickers','descriptions']
CHANGES=['tickerchange','namechange','exchange','sicchange']
INVERSE=[('acquisitionby','acquisitionof'),('mergerto','mergerfrom'),('spinoff','spunofffrom')]
POLICY={
'目标':'反向核对字段、证券与公司行动的整行缺失。按来源区分定义需求、实际引用和条件配对。',
'范围':'D001、D002、D007 的全部记录及缺失目标。用十四张表的源字段、公司行动代码、D008 事件代码和五张表的实有主体反查。',
'业务边界':'内部引用不能发现上下游同时漏列。代码仅用于当前快照对账。无引用、无对边或旧版独有不能直接证明历史错误。',
'输入':'冻结 DDL、原始 ZIP 与表头，规范化分区、实际行数、字段字典和冻结子任务。',
'输出':'字段与代码应有集合、主档对照和实际引用次数、行动同日配对数、反向目标、冲突及缺项。无匹配保持待核。',
'判断规则':'表与字段精确匹配。每个观察到的代码检查对应目录。机构以 investorid 对照。四类变动用同日同代码的 from/to；收购、合并、分拆用同日反向代码。其他行动不推定对边存在。',
'核验依据':'供应商字段表及目录、原始标题与逐表记录。对边仅条件成立时检查，双侧都缺无法由此发现。',
'容差':'按原字符串和多重集，日期、键、计数零容差。事件代码按管道符拆分，不删除未定义代码。',
'异常分类':'被引用未登记、登记未引用、多重身份、异名、对边缺行、对边多义、值或名称冲突、无独立应有依据。',
'修复方法':'用独立历史目录、交易所和原始公司行动核验证券、有效日、角色和字段版本。已知键按发布前全链复核。',
'修复边界':'不从当前主档补历史，不编造反向交易，不删除未引用条目，不把同名不同股权合并。',
'关联影响':'B02，D001 的 Q19 与 Q22、D002 与 D007 的 Q19。缺口影响历史资格、行业、行情与复权关联。',
'独立验收':'在原始 CSV 上用另一实现复核字典、引用总数、配对计数和状态，缺行、重复、冲突、死代码及同向反例分列。',
'失败恢复':'分区摘要、规则、来源和任务变化时另立绑定。工作目录内原子提交，离线重读后才登记。',
'完成条件':'各自应有集合可追溯，所有输入和输出双向对账。独立历史范围、同时缺失与主体未验前仅登记部分。',
'持续维护':'新接口、行动类型、套餐或主键改变后对旧新范围复查，已使用版本单独保留。'}

def config():
    inv=read(SNAP)
    plan=read(PLAN)
    check(sha(QUEUE)==plan['artifacts'][QUEUE.name] and sha(FIELDS)==plan['artifacts'][FIELDS.name],'bindings')
    src=acquisition()['tables']
    data={t:checked_manifest(t,src) for t in KEYS+MASTER+['events']}
    fields={}
    for t,obj in inv.items():
        z=Path(obj['path'])
        check(sha(z)==src[t]['sha256'],'archive '+t)
        with zipfile.ZipFile(z) as f,f.open(f.namelist()[0]) as s:
            names=next(csv.reader(io.TextIOWrapper(s,encoding='utf-8-sig',newline=''),strict=True))
            check(names==obj['fields'] and len(names)==len(set(names)),'header '+t)
            fields[t]=names
    with QUEUE.open(encoding='utf-8-sig') as stream:
        tasks=[r for r in csv.DictReader(stream) if (r['dataset'] in KEYS and r['parent']=='Q19') or
               (r['dataset']=='descriptions' and r['parent']=='Q22')]
    for t in KEYS:
        sel=[r for r in tasks if r['dataset']==t]
        check(all(r['version']==RULE and r['snapshot']==V for r in sel) and
              {r['input']:r['expected_sha256'] for r in sel}==data[t] and len(sel)==len(data[t])+(t=='descriptions'),'queue '+t)
    check(len(POLICY)==16,'policy')
    return dict(policy=POLICY,program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),tasks=tasks,
        tables=src,headers=fields,files=data,fields=sha(FIELDS),queue=sha(QUEUE),pairs=[list(v) for v in INVERSE],subjects=MASTER)

def role_map():
    pairs=[]
    for x in CHANGES:
        pairs.extend([(x+'from',x+'to',False),(x+'to',x+'from',False)])
    for a,b in INVERSE:
        pairs.extend([(a,b,True),(b,a,True)])
    return pairs

def stage(d,cfg):
    for name,files in cfg['files'].items():
        d.read_parquet(list(files),hive_partitioning=False).create_view('src_'+name)
        check(d.table('src_'+name).columns==cfg['headers'][name] and
              d.execute('select count(*) from src_'+name).fetchall()==[(cfg['tables'][name]['rows'],)],'snapshot '+name)
    d.execute("create temp table schema_keys(tbl varchar, token varchar, primary key(tbl,token))")
    d.executemany("insert into schema_keys values (?,?)",[(t,c) for t,fields in cfg['headers'].items() for c in fields]+
         [('TABLE-DESCRIPTIONS',t) for t in cfg['headers']])
    d.execute("""create temp table dictionary as with expected as (
        select tbl,token,1 as hits from schema_keys
        union all select 'actiontypes',action,count(*) from src_actions group by action
        union all select 'eventcodes',code,count(*) from
          (select unnest(string_split(eventcodes,'|')) as code from src_events) group by code),
      actual as (select "table" as tbl,indicator as token,title,description,unittype,isfilter,isprimarykey from src_descriptions)
      select tbl,token,hits,title,description,unittype,isfilter,isprimarykey,
        case when a.token is null then 'UNDEFINED' when e.token is null then 'NOT_REFERENCED'
          when coalesce(title,'')='' or coalesce(description,'')='' then 'TEXT_GAP' else 'PRESENT' end as finding
        from expected e full outer join actual a using(tbl,token)""")
    unions=[]
    for table in MASTER:
        key='investorid' if table=='holdings_investor' else 'ticker'
        unions.append(f"""select '{table}' as tbl,{key} as ticker,count(*) as uses,min(date) as first_source,
                max(date) as last_source from src_{table} group by {key}""")
    d.execute("""create temp table subjects as with expected as ("""+" union all ".join(unions)+"""),
       actual as (select "table" as tbl,ticker,permaticker,firstadded,lastupdated,firstpricedate,lastpricedate,
              count(*) over (partition by "table",ticker) as n_code,
              count(*) over (partition by "table",permaticker) as n_id from src_tickers)
       select tbl,ticker,permaticker,uses,first_source,last_source,firstadded,lastupdated,firstpricedate,lastpricedate,
              n_code,n_id,case when a.ticker is null then 'NO_MASTER' when n_code<>1 or n_id<>1 then 'AMBIGUOUS'
                 when e.ticker is null then 'NO_ROWS'
                 when tbl in ('stocks','funds') and (firstpricedate<>first_source or lastpricedate<>last_source)
                 then 'PRICE_WINDOW_REVIEW' else 'LINK_ONLY' end as finding
             from expected e full outer join actual a using(tbl,ticker)""")
    d.execute('create temp table pair_map(action varchar primary key, counterpart varchar, swapped boolean)')
    d.executemany('insert into pair_map values (?,?,?)',role_map())
    d.execute("""create temp table indexed as select a.*,m.counterpart,m.swapped,
             if(m.swapped,a.contraticker,a.ticker) wanted_code,
             if(m.swapped,a.ticker,'') wanted_peer,
             if(m.swapped,a.contraticker,'') peer
          from src_actions a left join pair_map m using(action)""")
    d.execute("""create temp table pairs as with groups as (
         select date,action,ticker,peer,count(*) cnt,min(name) counterpart_name,min(contraname) peer_name,
                min(value) counterpart_value from indexed where counterpart is not null group by all)
        select s.* exclude(peer),a.cnt as self_count,b.cnt as mate_count,
          case when s.counterpart is null then 'NO_PAIR_RULE'
           when b.cnt is null then 'MISSING_PAIR'
           when a.cnt<>1 or b.cnt<>1 then 'AMBIGUOUS'
           when s.swapped and (b.counterpart_value is distinct from s.value or
                b.counterpart_name is distinct from s.contraname or b.peer_name is distinct from s.name)
                then 'REVERSED_FIELDS_REVIEW'
           when not s.swapped and s.name is distinct from b.counterpart_name then 'NAME_REVIEW'
           else 'PAIRED' end as finding
        from indexed s left join groups a on s.date=a.date and s.action=a.action and s.ticker=a.ticker and s.peer=a.peer
            left join groups b on s.date=b.date and s.counterpart=b.action and s.wanted_code=b.ticker and s.wanted_peer=b.peer""")
    expected={t:cfg['tables'][t]['rows'] for t in cfg['tables']}
    check(d.execute("select count(title) from dictionary").fetchone()[0]==expected['descriptions'],'definitions')
    check(d.execute("select count(permaticker) from subjects").fetchone()[0]==expected['tickers'],'master')
    check(dict(d.execute("select tbl,sum(uses) from subjects group by tbl").fetchall())==
          {t:expected[t] for t in MASTER},'subjects')
    check(d.execute("select count(*) from pairs").fetchall()==[(expected['actions'],)],'actions')

def run():
    guard(OUT,8<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=config()
    bound=save_new(OUT/'范围.json',cfg)
    dest=OUT/'逐键'
    with connect() as d:
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                root=Path(tmp)
                stage(d,cfg)
                counts={}
                files={}
                for name in ['dictionary','subjects','pairs']:
                    p=root/(name+'.parquet')
                    d.sql('select * from '+name).write_parquet(str(p),compression='zstd')
                    d.read_parquet(str(p)).create_view('saved',replace=True)
                    for a,b in [(name,'saved'),('saved',name)]:
                        check(not d.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'value readback')
                    counts[name]=dict(d.sql('select finding,count(*) from saved group by 1').fetchall())
                    files[p.name]=sha(p)
                check(sha(SCRIPT)==cfg['program'],'program changed')
                save_new(root/'回读.json',dict(binding=bound,files=files,counts=counts,eligible=False))
                root.rename(dest)
    ref=dest/'回读.json'
    data=read(ref)
    check(data['binding']==bound and all(sha(dest/k)==v for k,v in data['files'].items()),'evidence')
    print(sha(ref),data['counts'])

if __name__=='__main__':
    with external_output_lock(M/'主档整行对照.lock'):
        run()
