"""Q02: partition key census with explicit reference domains, no history stitching."""
import csv,io,json,zipfile
from pathlib import Path
from collections import defaultdict
from center import O,M,V,sha,read,guard,check,external_output_lock
from governance import RULE,SNAP,PLAN,WORK,QUEUE,FIELDS,bind
from evidence import acquisition,save_new
from normalize import connect,quote

POLICY={
'目标':'核对每个冻结分区的主键覆盖和结构性外键，不推断历史证券资格',
'范围':'全表全分区，证券代码、机构代码和跨表主档关系。两类主体分开。',
'业务边界':'行情、财报、内部人按本表主档检查。事件、指数、基本面、价格统计和持仓按证券主档并集检查。机构使用机构专属主档。公司行动关联方按可选字段单列。未列入当期主档可能是历史或范围差异。',
'输入':'冻结任务、字段字典、ZIP/分区清单、原始证券主档、标准表和 Q01 分区任务',
'输出':'每分区完整键及其重复、空白、占位、跨表未匹配的行数和可追溯键索引',
'判断规则':'原字符完整键精确唯一，按键中日期证明跨年互斥。主键任一空白或 N/A 单列；NA 为合法代码。对每个适用域独立比较，未匹配逐项追查。机构与证券明细对两类季度汇总另查 Q16。',
'核验依据':'官方 SQLite 结构与 descriptions、旧规范化时的全表原始键检查、独立 ZIP 主档解析、Q01 原始传输对账',
'容差':'按原字符串精确比较，不改大小写，不删除后缀，不模糊匹配',
'异常分类':'冲突 E、未知或主档缺口 P；核实不适用方可记 C。结构检查通过不代表 A。',
'修复方法':'回查原始键、旧主档、公司行动和有效时间，持仓按 13F 标识核验',
'修复边界':'禁止自动拼接、以代码覆盖永久主键或抛弃未匹配记录',
'关联影响':'Q03、Q04、Q09、Q16–Q20 的键映射与历史区间',
'独立验收':'原始全表与分区重复数核对。独立 CSV 按证券、机构建集合，SQL 反连接与覆盖计数交叉校验，异常反例测试',
'失败恢复':'按任务键和输入哈希续跑。输入、结构或方法变化保留旧回执后重验',
'完成条件':'每分区行数、空值、唯一性、跨表引用逐项对账，无未解例外才通过本项。仅限物理主键和快照引用。',
'持续维护':'新增表和主档变更时重建范围，按关联表及历史分区查影响'}
DOMAINS={'stocks':'stocks','funds':'funds','insiders':'insiders','fundamentals':'fundamentals',
         'events':'security','daily':'security','holdings':'security','holdings_ticker':'security',
         'actions':'security','metrics':'security','sp500':'security'}
def aliases(t):
    if t in ('descriptions','tickers'):return []
    if t=='holdings_investor':return [('investorid','holdings_investor',False)]
    refs=[('ticker',DOMAINS[t],False)]
    if t=='holdings':refs.append(('investorid','holdings_investor',False))
    if t in ('actions','sp500'):refs.append(('contraticker','security',True))
    return refs

def reference(item,proof):
    path=Path(item['path'])
    check(sha(path)==proof['sha256'],'reference hash')
    domains=defaultdict(set)
    to_id=defaultdict(set)
    to_code=defaultdict(set)
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as stream:
        for row in csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig')):
            typ,k,uid=row['table'],row['ticker'],row['permaticker']
            check(k and uid and k not in domains[typ],'ambiguous code in master')
            domains[typ].add(k)
            if typ!='holdings_investor':
                domains['security'].add(k)
                to_id[k].add(uid)
                to_code[uid].add(k)
    check(all(len(x)==1 for x in list(to_id.values())+list(to_code.values())),'non-unique security reference')
    check(sum(len(v) for k,v in domains.items() if k!='security')==proof['rows'],'master count')
    return domains

def key_sql(pk):
    columns=list(map(quote,pk))
    blanks=' or '.join(f"nullif(trim({c}),'') is null" for c in columns)
    markers=' or '.join(f"{c}='N/A'" for c in columns)
    return f"""select count(*),count(*)-count(distinct row({','.join(columns)})),countif({blanks}),countif({markers}) from src"""
def regression(db):
    db.execute("""create temp table src as select * from (values ('NA','1'),('NA','1'),('NA','2'),('N/A','2'),(' ','3'),(null,'4')) v(ticker,rownum)""")
    check(db.execute(key_sql(['ticker','rownum'])).fetchall()==[(6,1,2,1)],'key examples')
    db.execute('drop table src')
def run():
    guard(WORK,15<<30)
    proof=acquisition()['tables']
    inv=read(SNAP)
    plan=read(PLAN)
    check(plan['binding']==bind() and len(POLICY)==16,'plan')
    for p in (QUEUE,FIELDS):check(plan['artifacts'][p.name]==sha(p),'rules')
    with QUEUE.open(encoding='utf-8-sig') as f:jobs=[r for r in csv.DictReader(f) if r['parent']=='Q02']
    check(len(jobs)==plan['partitions'] and set(inv)==set(DOMAINS)|{'descriptions','tickers','holdings_investor'},'coverage')
    root=WORK/'主键与引用'/sha(Path(__file__))[:16]
    root.mkdir(exist_ok=True,parents=True)
    spec=dict(plan=sha(PLAN),program=sha(Path(__file__)),snapshot=V,version=RULE,policy=POLICY,
              mapping={t:[list(x) for x in aliases(t)] for t in inv},tables=proof,partitions=len(jobs))
    binding=save_new(root/'规则与范围.json',spec)
    domains=reference(inv['tickers'],proof['tickers'])
    outputs={}
    with connect() as db:
        regression(db)
        db.execute(f"""attach '{read(O/'05_检索与数据接口/候选目录.json')['path']}' as cat (read_only)""")
        db.execute("""create temp table refs as select "table" as role_name,ticker as id from cat.candidate.tickers
                      union select 'security',ticker from cat.candidate.tickers where "table"<>'holdings_investor'""")
        check(set(db.execute('select * from refs').fetchall())=={(k,v) for k,a in domains.items() for v in a},'master domain')
        for table in sorted(inv,key=lambda t:proof[t]['bytes']):
            selected=sorted((r for r in jobs if r['dataset']==table),key=lambda r:r['partition'])
            keys=inv[table]['pk']
            n=0
            unresolved=0
            for r in selected:
                src=Path(r['input'])
                guard(root,12<<30)
                check(sha(src)==r['expected_sha256'],'source changed')
                out=root/(r['id']+'.json')
                link=dict(policy=binding,id=r['id'],input=r['expected_sha256'],primary=keys)
                if not out.exists():
                    db.read_parquet(str(src),hive_partitioning=False).create_view('src',replace=True)
                    count,extra,empty,markers=db.execute(key_sql(keys)).fetchall()[0]
                    if len(selected)>1:
                        check('date' in keys and src.parent.name.startswith('year='),'non-disjoint scope')
                        year=src.parent.name[5:]
                        check(db.execute("select count(*) from src where substr(date,1,4) is distinct from ?",[year]).fetchall()[0][0]==0,'key in wrong partition')
                    refs={}
                    for col,scope,optional in aliases(table):
                        name=quote(col)
                        rows=db.execute(f"""select {name},count(*) from src group by 1""").fetchall()
                        missing=sorted([[k,num] for k,num in rows if k not in domains[scope] and not (optional and k in ('','N/A'))])
                        omitted=sum(num for k,num in rows if optional and k in ('','N/A'))
                        excluded="and a."+name+" not in ('','N/A')" if optional else ''
                        sql=db.execute(f"""select a.{name},count(*) from src a anti join
                            (select id from refs where role_name=?) b on a.{name}=b.id
                            where true {excluded} group by 1 order by 1""",[scope]).fetchall()
                        check(missing==[list(v) for v in sql] and sum(n for k,n in rows)==count,'reference methods disagree')
                        refs[col]=dict(scope=scope,optional_absent=omitted,missing=missing,missing_rows=sum(x[-1] for x in missing))
                    check(sha(src)==link['input'],'concurrent change')
                    save_new(out,dict(binding=link,rows=count,duplicate_excess=extra,empty=empty,marker=markers,refs=refs))
                report=read(out)
                check(report['binding']==link and set(report['refs'])=={k for k,scope,opt in aliases(table)},'checkpoint drift')
                n+=report['rows']
                unresolved+=int(bool(report['duplicate_excess'] or report['empty'] or report['marker'] or any(x['missing_rows'] for x in report['refs'].values())))
                outputs[out.name]=sha(out)
            check(n==proof[table]['rows'],'row count')
            print(table,n,len(selected),unresolved,flush=True)
    check(len(outputs)==plan['partitions'] and binding==sha(root/'规则与范围.json') and spec['program']==sha(Path(__file__)),'drift')
    save_new(root/'分区清单.json',dict(policy=binding,files=outputs))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'主键核验.lock'):run()
