"""Versioned V2.1 source inventory and work queue. Registration grants no use."""
from center import M, O, V, P, sha, guard, read, write, now, check
from pathlib import Path
import csv, json, os, re, sqlite3, zipfile, io

RULE = 'quality-v2.1-r1'
WORK = M / RULE
DB = M / 'tasks.sqlite3'
PLAN = WORK / '版本清单.json'
CONFIG = WORK / '核验规则.json'
FIELDS = WORK / '字段字典.json'
QUEUE = WORK / '核验子任务表.csv'
QDIR = O / '03_数据质量核验' / V
SNAP = M / '冻结任务.json'
UNIVERSAL = ('Q01','Q02','Q19','Q20','Q22')
SPECIAL = {
    'Q03':'tickers stocks funds fundamentals daily actions events insiders holdings holdings_ticker sp500 metrics',
    'Q04':'tickers stocks funds actions events',
    'Q05':'stocks funds daily metrics','Q06':'stocks funds','Q07':'stocks funds',
    'Q08':'stocks funds actions','Q09':'actions events',
    'Q10':'fundamentals','Q11':'fundamentals','Q12':'fundamentals','Q13':'fundamentals',
    'Q14':'tickers fundamentals stocks funds actions events daily insiders holdings holdings_ticker holdings_investor sp500 metrics',
    'Q15':'daily metrics','Q16':'holdings holdings_investor holdings_ticker',
    'Q17':'insiders','Q18':'sp500',
    'Q21':'fundamentals daily stocks funds metrics actions tickers events insiders holdings holdings_ticker holdings_investor sp500'
}
REPAIR = [
    '恢复完整原包，核对独立快照清单','冲突隔离，逐键对账原始多重集','按有效区间和原件重建身份',
    '对照历史上市、停牌和退市公告','用适用市场日历及停牌事件复查','按市场、时间、币种及复权匹配独立行情',
    '核实交易资格和原始成交记录','用公司行动及原始收盘价独立推导','核对原始公告的比例、对价及日期',
    '按申报号回读原始报表','按原件表头、币种及标签上下文换算','重算明细和适用财务关系',
    '按申报号、期间及修订链重建版本','恢复真实已知时间，截止日前后反例验证',
    '使用已核实的价格及财务输入复算','按13F修订及证券身份重建两方向汇总',
    '回查原始表单及修订，区分交易与持仓','核对历史成分变更公告和有效区间',
    '按独立应有键清单区分补齐、不适用及未知','对账新旧原始版本，保留独有记录',
    '追踪上游字段到全部关联分区和旧批次','独立实现重验原始输入，补充回归案例'
]

def csv_out(path, rows):
    guard(path)
    tmp=path.with_suffix('.writing')
    with tmp.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(path)

def definitions(inv):
    desc=inv['descriptions']
    receipt=read(O/'02_标准化数据/descriptions'/V/'manifest.json')
    check(sha(Path(desc['path']))==receipt['sha256'],'description archive changed')
    with zipfile.ZipFile(desc['path']) as z,z.open(receipt['member']) as f:
        entries=list(csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig')))
    bykey={(r['table'],r['indicator']):r for r in entries}
    check(len(bykey)==len(entries),'ambiguous dictionary')
    fields=[]
    for table,i in inv.items():
        for col in i['fields']:
            r=bykey.get((table,col))
            decl=re.search(r'^\s*"'+re.escape(col)+r'"\s+([^,\n]+)',i['schema'],re.M)
            fields.append(dict(table=table,field=col,key=col in i['pk'],declaration=decl[1] if decl else None,
                source=r,definition_state='REGISTERED' if r and decl else 'MISSING_DEFINITION',
                business_review='P',rules=[k for k,v in SPECIAL.items() if table in v.split()]+list(UNIVERSAL)))
    return fields

def spec(inv):
    plan=P.read_text()
    checks={}
    for code,title,criteria in re.findall(r'^\| ([ABQ]\d\d) \| (.*?) \| (.*?) \|$',plan,re.M):
        check(code not in checks,'duplicate task')
        checks[code]={'title':title,'criteria':criteria}
    expected={f'{s}{i:02}' for s,n in [('A',12),('B',7),('Q',22)] for i in range(1,n+1)}
    check(set(checks)==expected,'incomplete task definitions')
    for n,repair in enumerate(REPAIR,1):
        code=f'Q{n:02}'
        d=checks[code]
        tables=list(inv) if code in UNIVERSAL else SPECIAL[code].split()
        check(set(tables)<=set(inv),'domain drift')
        d['template']=dict(目标=d['title'],范围=tables,业务边界='按字段、证券、历史有效期及披露义务复核，适用性未知不豁免',
            输入='冻结快照、任务分区哈希、字段定义及所需独立来源',输出='完整键、状态及证据引用',
            判断规则=d['criteria'],核验依据=repair,容差='身份键精确，金额及价格按B05逐字段取证，缺证不通过',
            异常分类='A/B/C/D/E/F/G/P',修复方法=repair,修复边界='禁止猜改原件或提前使用重述',
            关联影响='Q21 追溯依赖及历史批次，因子不重算',独立验收='独立路径回读原件、核对覆盖与反例',
            失败恢复='保留证据，核验输入哈希后按子任务键续跑',完成条件='覆盖及例外有依据，已应用更正独立复核',
            持续维护='输入、规则、代码及上游修订变化后重验受影响范围')
    return checks

def tasks(inv,checks,ref):
    result=[]
    for t,i in inv.items():
        manifest=O/'02_标准化数据'/t/V/'manifest.json'
        check(sha(manifest)==ref['manifests'][t],t+' manifest changed')
        meta=read(manifest)
        check(meta['task']==i['id'] and meta['fields']==i['fields'] and meta['primary_key']==i['pk'],t+' keys')
        for path,h in sorted(meta['files'].items()):
            p=Path(path)
            check(p.resolve().is_relative_to(manifest.parent.resolve()) and p.is_file(),t+' location')
            partition=str(p.relative_to(manifest.parent)).replace('/','_').removesuffix('.parquet')
            if len(meta['files'])==1:partition='ALL'
            for code,d in checks.items():
                if not code.startswith('Q') or t not in d['template']['范围']:continue
                result.append(dict(id=f'{code}.01.{t}.{partition}.{RULE}',parent=code,dataset=t,
                    partition=partition,dependency=i['id'],snapshot=V,version=RULE,
                    input=path,expected_sha256=h,criteria=d['criteria']))
    check(len(result)==len({r['id'] for r in result}),'subtask collision')
    return result

def bind():
    guard(WORK)
    check(sha(P)==sha(M/'八阶段实施计划.md') and sha(P) in Path('AGENTS.md').read_text(),'manual')
    catalog=O/'05_检索与数据接口/候选目录.json'
    ref=read(catalog)
    check(sha(Path(ref['path']))==ref['sha256'],'catalog changed')
    return dict(plan='V2.1',manual=sha(P),version=RULE,snapshot=V,inventory=sha(SNAP),
                catalog=sha(catalog),scheduler=sha(Path(__file__)),catalog_db=ref['sha256'])

def migrate():
    binding=bind()
    WORK.mkdir(exist_ok=True)
    inv=read(SNAP)
    checks=spec(inv)
    queue=tasks(inv,checks,read(O/'05_检索与数据接口/候选目录.json'))
    fields=definitions(inv)
    payload={'rules':checks,'version':RULE,'scope':'任务及规则模板，仅登记，不授予数据资格',
             'status_order':['F','E','G','P','D','B','C','A'],'input_order':['R5','R4','R3','R6','R2','R1']}
    if PLAN.exists():
        previous=read(PLAN)
        check(previous['binding']==binding,'frozen binding drift')
        for name,h in previous['artifacts'].items():check(sha(WORK/name)==h,'artifact drift '+name)
        check(read(CONFIG)==payload and read(FIELDS)==fields,'frozen rules changed')
    else:
        write(CONFIG,payload)
        write(FIELDS,fields)
        csv_out(QUEUE,queue)
    with QUEUE.open(encoding='utf-8-sig') as f:check(list(csv.DictReader(f))==queue,'queue drift')
    schema=[
      'create table if not exists governance(version text primary key, snapshot text not null, binding text not null, created text not null)',
      """create table if not exists work_units(version text not null references governance(version),
          id text not null, parent text not null, spec text not null, state text not null default 'PENDING',
          evidence text, primary key(version,id), check(state in ('PENDING','RUNNING','PARTIAL','WAITING','FAILED','VERIFIED','NOT_APPLICABLE')),
          check(state not in ('VERIFIED','NOT_APPLICABLE') or length(coalesce(evidence,''))>0))""",
      """create table if not exists evidence_files(version text not null references governance(version), kind text not null,
          path text not null, digest text not null, created text not null, primary key(version,kind,path,digest))"""]
    units={k:(k[0],d) for k,d in checks.items() if k[0]!='Q'}
    units.update({row['id']:(row['parent'],row) for row in queue})
    manifest=dict(binding=binding,artifacts={p.name:sha(p) for p in (CONFIG,FIELDS,QUEUE)},
        fields=len(fields),registered=sum(f['definition_state']=='REGISTERED' for f in fields),partitions=len({r['input'] for r in queue}),subtasks=len(queue))
    with sqlite3.connect(DB) as db:
        db.execute('pragma foreign_keys=on')
        db.execute('begin immediate')
        old=db.execute('select * from jobs order by id').fetchall()
        check({r[0] for r in old}=={i['id'] for i in inv.values()}|{c for c in checks if c.startswith('Q')},'legacy task drift')
        for sql in schema:db.execute(sql)
        packed=json.dumps(manifest,sort_keys=True)
        existing=db.execute('select binding from governance where version=?',(RULE,)).fetchone()
        records=sorted((k,parent,json.dumps(row,ensure_ascii=False,sort_keys=True)) for k,(parent,row) in units.items())
        if not existing:
            db.execute('insert into governance values (?,?,?,?)',(RULE,V,packed,now()))
            db.executemany('insert into work_units(version,id,parent,spec) values(?,?,?,?)',[(RULE,*r) for r in records])
        else:check(existing[0]==packed,'db version conflict')
        check(db.execute('select id,parent,spec from work_units where version=? order by id',(RULE,)).fetchall()==records,'missing or changed work units')
        check(old==db.execute('select * from jobs order by id').fetchall(),'previous jobs changed')
        check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'db integrity')
    if not PLAN.exists():write(PLAN,manifest)
    check(read(PLAN)==manifest,'persisted version')
    print('registered',manifest['fields'],manifest['registered'],manifest['partitions'],manifest['subtasks'])

def progress():
    guard(PLAN)
    plan=read(PLAN)
    check(plan['binding']==bind(),'version drift')
    for name,h in plan['artifacts'].items():check(sha(WORK/name)==h,name)
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        check(db.execute('select binding from governance where version=?',(RULE,)).fetchone()==(json.dumps(plan,sort_keys=True),),'db drift')
        print(now(),V,RULE,'字段登记',plan['registered'],'/',plan['fields'])
        print('原任务',db.execute('select state,count(*) from jobs group by state').fetchall())
        print('新版任务',db.execute('select substr(parent,1,1),state,count(*) from work_units where version=? group by 1,2 order by 1,2',(RULE,)).fetchall())
        check(db.execute('select count(*) from work_units where version=?',(RULE,)).fetchone()[0]==plan['subtasks']+19,'count drift')
    screen=read(QDIR/'Q19_row_review.json')
    check(screen['catalog']==plan['binding']['catalog_db'],'screen snapshot')
    print('旧版初筛触发 / 扫描',screen['alerts'],'/',screen['rows'],'，不能作为新版通过比例')
