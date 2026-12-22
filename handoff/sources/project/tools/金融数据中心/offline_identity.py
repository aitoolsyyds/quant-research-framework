"""Reconstruct issuer snapshots, removal evidence and instrument histories in a fresh location."""
import tempfile
from pathlib import Path
from center import M,V,guard,read,sha,check
from governance import PLAN,QUEUE,RULE,SNAP
from offline_rebuild import assert_offline
from offline_search import BASE,OUT as SEARCH,DATABASE,POLICY as BASE_POLICY
from rebuild_identity import EXCLUDED
from normalize import connect
from evidence import save_new
import security_sources as src
import security_timeline as timeline

SCRIPT=Path(__file__)
DEST=BASE/('身份离线复原-'+sha(SCRIPT)[:16])
RESULT=DEST/'复原.json'
POLICY=dict(BASE_POLICY,目标='从已恢复分区、交易所和 SEC 留存资料重新生成历史证券关系和未决冲突。',
    范围='全部角色、永久证券、公司行动、历史区间、退市通知、证券目录、主体目录、重叠和受限记录。',
    输入='离线恢复的主档、公司行动和字段说明。原始证券目录与 SEC 归档、申报及原留存索引和观察表。',
    输出='十二张隔离的历史身份及原件关系表。任何证券均无研究资格。',
    判断规则='原区间和来源目录不可读时重建。按重复次数比较两侧全部列，保留空值、待核字段和原始顺序标识。',
    独立验收='另一断网进程核对来源哈希、分区字段、数值及重复次数、区间连续性、角色、歧义和有效时点反例。',
    完成条件='仅验证候选历史身份离线可复现。原始资格、修正、版本发布及异地恢复单列。')
def isolated():
    assert_offline(True)
    for p in EXCLUDED:
        try:p.stat()
        except PermissionError:continue
        raise ValueError('未隔离 '+str(p))
def scope():
    p=SEARCH/'复原.json';b=SEARCH/'范围.json';m=BASE/'重建清单.json'
    check(sha(p)=='fcc6e58ff320d4e56ae5de480d94829757f76cbf38aac0f2694f41cff72a4a76' and
        sha(m)=='0513d06e6a5a82e30fe9d52b39e289bcbf3c74560b5d2ccbf08f3771a8339afd' and
        sha(b)==read(p)['binding'] and sha(SEARCH/DATABASE)==read(p)['sha256'],'恢复前件')
    cfg=read(b);inv=read(SNAP)
    check(cfg['version']==RULE and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['inventory']==sha(SNAP)
        and cfg['queue']==sha(QUEUE) and cfg['build']==sha(m),'冻结版本')
    paths={}
    for table in ('tickers','actions','descriptions'):
        item=cfg['inputs'][table];folder=BASE/table
        check(sha(folder/'rebuild.json')==read(m)['tables'][table] and item['fields']==inv[table]['fields'],'分区清单')
        paths[table]=item['parts']
        for r in item['parts'].values():
            f=Path(r['path'])
            check(f.resolve().is_relative_to(folder.resolve()) and sha(f)==r['digest'],'来源 '+table)
    programs={n:sha(SCRIPT.with_name(n+'.py')) for n in ('security_sources','security_timeline','rebuild_identity','offline_rebuild','offline_identity','normalize')}
    source=src.origin()
    check(source['program']==programs['security_sources'],'来源程序')
    return dict(snapshot=V,version=RULE,plan=sha(PLAN),queue=sha(QUEUE),inventory=sha(SNAP),
        policy=POLICY,programs=programs,network='DENIED',excluded=list(map(str,EXCLUDED)),
        origin=source,search=sha(p),paths=paths,calendar='2026-11-27')
def build(tmp,cfg):
    with connect() as db:
        for table,rows in cfg['paths'].items():
            db.read_parquet([r['path'] for r in rows.values()],hive_partitioning=False).create_view(table)
            check(db.sql('select count(*) from '+table).fetchall()[0][0]==sum(r['rows'] for r in rows.values()),'行数 '+table)
        definitions=dict(db.sql("""select indicator,description from descriptions where "table"='actiontypes'""").fetchall())
        check({'listed','initiated','delisted','tickerchangefrom','tickerchangeto','exchangefrom','exchangeto',*timeline.BREAKS}<=definitions.keys(),'事件定义')
        counts=dict(removal=src.parquet(db,tmp,'removal',src.documents()),
            company=src.parquet(db,tmp,'company',src.companies()),
            directory=src.parquet(db,tmp,'directory',(x for k in src.TABLES[:2] for x in src.directories(k))))
        totals=timeline.materialize(db,tmp,cfg['calendar'])
        check(len(list(tmp.glob('*.parquet')))==12 and not db.sql("select 1 from periods where eligible<>'NO' or known_from<>'' or known_to<>'' limit 1").fetchall(),'隔离标记')
    return dict(sources=counts,counts=totals,types=definitions,files={p.name:sha(p) for p in sorted(tmp.glob('*.parquet'))})
def run():
    isolated();guard(DEST,4<<30);cfg=scope()
    if not DEST.exists():
        with tempfile.TemporaryDirectory(dir=BASE) as directory:
            tmp=Path(directory);result=build(tmp,cfg);isolated()
            bound=save_new(tmp/'范围.json',cfg)
            save_new(tmp/'复原.json',dict(binding=bound,**result,eligible=False,applied=0))
            guard(DEST);check(not DEST.exists(),'并发');tmp.rename(DEST)
    r=read(RESULT)
    check(sha(DEST/'范围.json')==r['binding'] and cfg==read(DEST/'范围.json') and
        all(sha(DEST/n)==v for n,v in r['files'].items()),'恢复读回')
    isolated();print(sha(RESULT),r['sources'],r['counts']['segments'],flush=True)
if __name__=='__main__':run()
