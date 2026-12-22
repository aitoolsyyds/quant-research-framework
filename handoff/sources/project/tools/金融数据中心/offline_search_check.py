"""A09. Prove exact view membership and join to previously checked EXCEPT ALL partition receipts."""
from collections import Counter
from pathlib import Path
import json,re,sqlite3
from center import O,V,guard,check,sha,read
from governance import RULE,PLAN,SNAP,QUEUE,DB
from evidence import save_new
from normalize import connect,quote
from offline_rebuild import assert_offline
from offline_search import SCRIPT as BUILD,BASE,OUT as INPUT,DATABASE,POLICY as POLICY0,scope
from verify_offline import diff,probe
SCRIPT=Path(__file__)
OUT=INPUT/('断网反查-'+sha(SCRIPT)[:16])
POLICY=dict(POLICY0,目标='独立断网打开原候选目录和隔离恢复目录，核对实际视图、数据绑定、交易日期及主档多重集。',
    输入='只读候选目录、恢复目录、冻结原始分区、每个分区先前两向全字段 EXCEPT ALL 结果和对应两侧原件。',
    判断规则='两侧视图必须只读各自分区，每个路径恰好一次且无过滤。重验全体分区文件与既有列值比较回执。再按查询实际比较每个交易日期的数量及完整身份多重集。',
    独立验收='额外核对空值、重复行、失效路径、缺分区、重复分区、过滤、主档机构角色、未发布标记及禁止进入正式查询。',
    业务边界='复核进程只读两套目录并禁网。旧目录拒读只适用于前一步的重建进程。未重新执行早前每一行的 EXCEPT ALL。')
def exact(sql,name,paths):
    prefix="CREATE VIEW candidate."+name+" AS SELECT *, 'UNVERIFIED' AS _quality, '"+V+"' AS _snapshot FROM read_parquet(list_value("
    suffix="), (hive_partitioning = false));"
    if not sql.startswith(prefix) or not sql.endswith(suffix):return False
    raw=sql[len(prefix):-len(suffix)]
    values=re.findall("'([^']+)'",raw)
    return bool(paths) and len(set(values))==len(values) and Counter(paths)==Counter(values) and raw==', '.join("'"+v+"'" for v in values)
def run():
    guard(OUT,7<<30)
    assert_offline()
    cfg=scope()
    check(cfg==read(INPUT/'范围.json') and sha(INPUT/'范围.json')==read(INPUT/'复原.json')['binding']
        and sha(INPUT/'复原.json')=='fcc6e58ff320d4e56ae5de480d94829757f76cbf38aac0f2694f41cff72a4a76','隔离目录漂移')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        pin=json.loads(db.execute("select evidence from work_units where version=? and id='A09'",(RULE,)).fetchone()[0])
    file=Path(pin['path'])
    check(sha(file)==pin['sha256'],'恢复回执')
    baseline=read(file)
    check(baseline['program']==sha(SCRIPT.with_name('verify_offline.py')) and baseline['build']==cfg['build'] and
         baseline['version']==RULE and baseline['network']=='DENIED' and baseline['plan']==sha(PLAN) and
         baseline['source_only']==baseline['recovered_only']==0,'原件回执')
    original=O/'05_检索与数据接口/候选目录.json'
    ref=read(original)
    check(not ref['published'] and Path(ref['path']).resolve().is_relative_to(original.parent.resolve()),'原入口')
    targets={'normal':[ref['path'],ref['sha256']],'recovered':[str(INPUT/DATABASE),read(INPUT/'复原.json')['sha256']]}
    results={};pins={}
    checks={}
    previous=dict(baseline['files'])
    with connect() as db:
        q=db.execute
        probe(db)
        for label,(name,h) in targets.items():
            check(sha(Path(name))==h,'目录改变')
            q(f"attach '{name}' as {label} (read_only)")
        views={(dbid,t):sql for dbid,t,sql in q("""select database_name,view_name,sql from duckdb_views()
            where database_name in ('normal','recovered') and schema_name='candidate'""").fetchall()}
        for table,rec in sorted(cfg['inputs'].items()):
            guard(OUT,5<<30)
            manifest=O/'02_标准化数据'/table/V/'manifest.json'
            h=sha(manifest);pins[table]=h
            check(h==ref['manifests'][table],'原分区清单')
            old=read(manifest)
            source={('ALL' if len(old['files'])==1 else Path(p).parent.name):p for p in old['files']}
            check(len(source)==len(old['files']) and set(source)==set(rec['parts']),'分区覆盖')
            paths={'normal':list(source.values()),'recovered':[x['path'] for x in rec['parts'].values()]}
            for label,expected in paths.items():
                sql=views[label,table]
                check(exact(sql,table,expected),'查询定义 '+table)
                check(not exact(sql,table,expected[1:]) and not exact(sql,table,expected+expected[:1]) and
                    not exact(sql.replace(expected[0],expected[0]+'.old'),table,expected) and
                    not exact(sql[:-1]+' WHERE false;',table,expected),'反例')
                cols=q(f'select * from {label}.candidate.{quote(table)} limit 0')
                names=[z[0] for z in cols.description];cols.fetchall()
                check(names==rec['fields']+['_quality','_snapshot'],'字段')
            restored=[]
            for key,path in sorted(source.items()):
                prior=file.parent/(table+'-'+key+'.json')
                check(sha(prior)==previous.pop(prior.name),'逐分区回执')
                info=read(prior);link=info['binding'];metrics=info['metrics'];part=rec['parts'][key]
                check(Path(path).resolve().is_relative_to(manifest.parent.resolve()) and link['program']==baseline['program']
                    and link['build']==cfg['build'] and link['original']==sha(Path(path))==old['files'][path] and
                    link['reference']==h and link['name']==key and link['recovered']==part['digest'] and
                    metrics['rows']==part['rows'] and metrics['reference_only']==metrics['recovered_only']==0,'列值比对失效')
                restored.append((table,key,part['rows'],part['digest']))
            check(q('select * from recovered.candidate.partition_index where dataset=? order by segment',[table]).fetchall()==restored,'分区检索')
            check(q('select field_name,pk_seq from recovered.candidate.field_index where dataset=? order by seq',[table]).fetchall()==
                [(x,rec['pk'].index(x)+1 if x in rec['pk'] else None) for x in rec['fields']],'字段检索')
            grouping='date' if 'date' in rec['fields'] else "'ALL'"
            both=[q(f'select {grouping},count(*) from {label}.candidate.{quote(table)} group by 1 order by 1').fetchall() for label in paths]
            check(both[0]==both[1] and sum(n for d,n in both[0])==rec['rows'],'日期覆盖')
            results[table]=dict(rows=rec['rows'],segments=len(restored),buckets=len(both[0]),fields=len(rec['fields']))
            print(table,results[table],flush=True)
        for tag,a,b in [
            ('roles','normal.candidate.identity_snapshot','recovered.candidate.identity_snapshot'),
            ('coverage','normal.coverage','recovered.coverage'),
            ('manager',"""(select permaticker,ticker,name,secfilings from normal.candidate.tickers where "table"='holdings_investor')""",'recovered.candidate.manager_roles'),
            ('issuer',"""(select * from normal.candidate.identity_snapshot where dataset<>'holdings_investor')""",'recovered.candidate.issuer_roles'),
            ('venue',"""(select exchange,security_type,sector,location,count(*) from normal.candidate.identity_snapshot where dataset<>'holdings_investor' group by all)""",'recovered.candidate.venue_groups')]:
            left=diff(db,a,b);right=diff(db,b,a)
            check(left==right==0,'关联差异 '+tag)
            checks[tag]=dict(left=left,right=right,rows=q(f'select count(*) from {b}').fetchall()[0][0])
        check(not q("select schema_name from information_schema.schemata where schema_name='official'").fetchall(),'正式入口')
    check(not previous and sum(z['rows'] for z in results.values())==baseline['rows'] and
         all(sha(Path(n))==h for n,h in targets.values()) and sha(file)==pin['sha256'],'完整性')
    assert_offline()
    OUT.mkdir(parents=True,exist_ok=True)
    result=dict(plan=sha(PLAN),policy=POLICY,snapshot=V,version=RULE,program=sha(SCRIPT),receipt=pin,targets=targets,manifests=pins,
        source=sha(INPUT/'复原.json'),tables=results,checks=checks,network='DENIED',eligible=False,
        limits=['同介质恢复，未验证独立灾难恢复。','仅候选目录及当前主档。历史身份、完整质量及更正、版本切换和许可仍未通过。'])
    out=OUT/'断网反查.json'
    print(out,save_new(out,result),checks)
if __name__=='__main__':run()
