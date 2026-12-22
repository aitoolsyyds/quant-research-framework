"""A09. Rebuild a review-only index without access to the active parquet or live catalog."""
import csv,os,sys,tempfile
from pathlib import Path
import duckdb
from center import M,V,check,read,sha,guard
from governance import RULE,PLAN,SNAP,QUEUE
from normalize import quote
from evidence import save_new
from offline_rebuild import RECOVERY,revision,launch,assert_offline,HIDDEN
SCRIPT=Path(__file__)
BASE=RECOVERY/revision()
OUT=BASE/('离线目录-'+sha(SCRIPT)[:16])
DATABASE='恢复核查.duckdb'
POLICY=dict(目标='验证仅在已恢复的 14 表上离线重建候选视图、证券主档和字段及覆盖索引。',
    范围='全表、每个恢复分区、全部源字段、所有主档角色，不减证券、市场、股类或时间。',
    业务边界='禁止联网，禁止读取旧标准数据及查询库。只在隔离恢复目录落库。身份为当前主档候选，尚未确定历史资格。',
    输入='离线重建分区、原件版本指纹、冻结清单、治理规则、恢复代码。',
    输出='只供恢复测试的只读候选查询库、字段索引、主档身份、按分区计数、可重建凭证。',
    判断规则='仅依赖已登记且校验一致的恢复分区。表、字段、版本、行数及角色不得缺失，主档与机构角色分开。',
    核验依据='构建时实际验证网络阻断及旧数据目录拒读，复核时重新打开，比较对应关系和数据。',
    容差='原始字符串及空值完全一致。总记录数不做近似统计。',
    异常分类='原件绑定变化、分区缺失、名义字段差异、身份冲突、恢复视图读取旧库、越权读取。',
    修复方法='保留旧断点，按稳定清单重建损坏的恢复分区，双向复验后重建查询索引。',
    修复边界='不替换候选库和正式库，不改权限、许可及资格。',
    关联影响='A09、A10、A11、B03、Q01、Q02、Q22。',
    独立验收='另一个断网进程读取两个候选目录，对身份、覆盖及原始行多重集进行双向复核。',
    失败恢复='在 T7 临时目录中建立，成功才整体改名。重跑检查每个分区和数据库哈希。',
    完成条件='离线目录可独立检索且双向一致。质量层、修正、正式切换和独立介质恢复仍另验。',
    持续维护='输入、分区、程序变更即重新核实，原始与正式范围不得混用。')
def scope():
    p=BASE/'重建清单.json'
    r=read(p)
    inv=read(SNAP)
    check(r['snapshot']==V and r['version']==RULE and r['network']=='DENIED' and r['unreadable']==HIDDEN and
        r['program']==sha(SCRIPT.with_name('offline_rebuild.py')) and set(inv)==set(r['tables']) and r['plan']==sha(PLAN),'恢复来源')
    sources={}
    for t,item in inv.items():
        folder=BASE/t
        manifest=folder/'rebuild.json'
        data=read(manifest)
        check(sha(manifest)==r['tables'][t] and data['binding']['fields']==item['fields'] and data['binding']['inventory']==sha(SNAP),'恢复表')
        parts={}
        for key,entry in sorted(data['parts'].items()):
            f=folder/entry['file']
            check(f.resolve().is_relative_to(folder.resolve()) and f.is_file() and sha(f)==entry['sha256'],'恢复分区 '+t+key)
            parts[key]=dict(path=str(f),digest=entry['sha256'],rows=entry['rows'])
        check(sum(a['rows'] for a in parts.values())==data['binding']['source_rows'],'行数覆盖')
        sources[t]=dict(parts=parts,fields=item['fields'],pk=item['pk'],rows=data['binding']['source_rows'],archive=data['binding']['archive'])
    return dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,build=sha(p),inputs=sources,
                engine=duckdb.__version__,queue=sha(QUEUE),inventory=sha(SNAP),network='DENIED',hidden=HIDDEN)
def probe(db,sources):
    for name,entry in sources.items():
        view='candidate.'+quote(name)
        cur=db.execute('select * from '+view+' limit 0')
        cols=[r[0] for r in cur.description]
        cur.fetchall()
        check(cols==entry['fields']+['_quality','_snapshot'],'视图字段')
        n=db.execute('select count(*) from '+view+' where _quality=? and _snapshot=?',['UNVERIFIED',V]).fetchall()[0][0]
        check(n==entry['rows'],'恢复视图行数')
    stats={}
    for key in ['identity_snapshot','issuer_roles','manager_roles','venue_groups','field_index','partition_index']:
        stats[key]=db.execute('select count(*) from candidate.'+key).fetchall()[0][0]
    check(stats['issuer_roles']+stats['manager_roles']==stats['identity_snapshot']==sources['tickers']['rows'],'角色')
    check(stats['field_index']==sum(len(x['fields']) for x in sources.values()) and stats['partition_index']==sum(len(x['parts']) for x in sources.values()),'目录数')
    check(db.execute("select count(*) from information_schema.schemata where schema_name='official'").fetchall()==[(0,)],'越权视图')
    return stats
def build(cfg):
    sources=cfg['inputs']
    with tempfile.TemporaryDirectory(dir=BASE) as tmp:
        stage=Path(tmp)/'ready';stage.mkdir()
        f=stage/DATABASE
        with duckdb.connect(str(f),config={'threads':3,'memory_limit':'3GB','temp_directory':str(Path(tmp)/'spool')}) as db:
            sql=db.execute
            sql('create schema candidate')
            sql('create table coverage(dataset varchar,rows_total bigint,source_sha256 varchar,quality varchar)')
            sql('create table candidate.partition_index(dataset varchar,segment varchar,rows_total bigint,file_sha256 varchar)')
            sql('create table candidate.field_index(dataset varchar,seq integer,field_name varchar,pk_seq integer)')
            for name,entry in sorted(sources.items()):
                paths=','.join("'"+z['path'].replace("'","''")+"'" for z in entry['parts'].values())
                sql(f"""create view candidate.{quote(name)} as select *, 'UNVERIFIED' as _quality, '{V}' as _snapshot
                    from read_parquet([{paths}],hive_partitioning=false)""")
                sql("insert into coverage values (?,?,?,'UNVERIFIED')",[name,entry['rows'],entry['archive']])
                db.executemany('insert into candidate.partition_index values (?,?,?,?)',
                    [(name,k,x['rows'],x['digest']) for k,x in entry['parts'].items()])
                db.executemany('insert into candidate.field_index values (?,?,?,?)',
                    [(name,i,c,entry['pk'].index(c)+1 if c in entry['pk'] else None) for i,c in enumerate(entry['fields'],1)])
            sql("""create view candidate.identity_snapshot as select 'SHARADAR:'||permaticker security_id, "table" dataset,ticker,permaticker,
                nullif(regexp_extract(secfilings,'CIK=([0-9]+)',1),'') cik,cusips,figi,exchange,category security_type,location,
                sector,industry,isdelisted,firstpricedate,lastpricedate,'CURRENT_METADATA_ONLY' use_limit from candidate.tickers""")
            sql("""create view candidate.issuer_roles as select * from candidate.identity_snapshot where dataset<>'holdings_investor'""")
            sql("""create view candidate.manager_roles as select permaticker as manager_key,ticker, name,secfilings from candidate.tickers
                  where "table"='holdings_investor'""")
            sql("""create view candidate.venue_groups as select exchange,security_type,sector,location,count(*) n from candidate.issuer_roles
                  group by all""")
            stats=probe(db,sources)
            sql('checkpoint')
        assert_offline(True)
        with duckdb.connect(str(f),read_only=True) as db:check(probe(db,sources)==stats,'重启查询')
        bind=save_new(stage/'范围.json',cfg)
        save_new(stage/'复原.json',dict(binding=bind,sha256=sha(f),stats=stats,eligible=False))
        guard(OUT)
        check(sha(SCRIPT)==cfg['program'],'恢复代码变化')
        stage.rename(OUT)
def run():
    guard(OUT,5<<30)
    assert_offline(True)
    cfg=scope()
    if not OUT.exists():build(cfg)
    meta=read(OUT/'复原.json')
    check(sha(OUT/DATABASE)==meta['sha256'] and sha(OUT/'范围.json')==meta['binding'] and read(OUT/'范围.json')==cfg,'恢复后目录')
    with duckdb.connect(str(OUT/DATABASE),read_only=True) as db:check(probe(db,cfg['inputs'])==meta['stats'],'回查')
    assert_offline(True)
    print(OUT,sha(OUT/'复原.json'),meta['stats'])
if __name__=='__main__':run()
