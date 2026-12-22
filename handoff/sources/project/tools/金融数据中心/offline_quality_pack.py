"""A09/B07. Persist existing quality exceptions by complete original key, independent of physical order."""
import tempfile
from pathlib import Path
from collections import Counter
from center import V,M,read,sha,check,guard
from governance import PLAN,RULE,SNAP
from evidence import save_new
from normalize import quote,connect
from offline_rebuild import assert_offline,launch
from offline_search import BASE,OUT as SEARCH,POLICY as BASE_POLICY
SCRIPT=Path(__file__)
OUT=BASE/('质量主键备份-'+sha(SCRIPT)[:16])
BIND=OUT/'范围.json'
PROOF=OUT/'例外清单.json'
EXPECTED='1565e40a0a74fe5a8080b51d5053cd05a55dceb2b895d23cd46046d6323487f2'
POLICY=dict(BASE_POLICY,目标='将既有 B07 稀疏标记按完整原始主键备份，再离线恢复至新行号。',范围='冻结的全部分区、全体行和字段。旧状态位置只在打包进程使用。',输入='B07 已登记范围与逐分区复核，冻结字段、主键、原始分区及离线恢复清单。',输出='仅含非零标记及原始主键的分区备份，按原规则保留未核默认值和证据链接。',业务边界='重建质量索引不提供新的经济证据，不回填已知时间，不启用更正和正式用途。',判断规则='每一旧位置读取对应原始复合主键，保留原始文本及空串。恢复进程在禁网且拒读现行四类数据目录的环境内重新关联。',独立验收='第三进程逐分区直接核对两组标记的键和数值多重集，独立恢复字段状态并验证位置变动、漏标和错标反例。',完成条件='全部分区恢复，状态、键、字段和行总数零差异。仅证明当前 B07 索引恢复，非完整 A09。',失败恢复='分区单独提交，断点重读摘要。校验失败保留故障现场，不污染历史回执。')
def pinned(p,h):
    check(p.is_file() and sha(p)==h,'文件变化 '+str(p))
    return read(p)
def checked_file(folder):
    p=folder/'标记.parquet'
    return sha(p) if p.exists() else None
def manifest():
    from field_lookup import Review,INDEX,REVIEW
    r=Review();check(r.digest==EXPECTED and r.doc['parts'].keys()==r.receipt['parts'].keys()==r.cfg['parts'].keys(),'质量来源')
    built=pinned(SEARCH/'复原.json','fcc6e58ff320d4e56ae5de480d94829757f76cbf38aac0f2694f41cff72a4a76')
    rec=pinned(SEARCH/'范围.json',built['binding'])
    parts={};total=Counter()
    for part,m in r.cfg['parts'].items():
        t=m['table'];segment=m['year'];s=rec['inputs'][t];restore=s['parts'][segment]
        check(part==t+'/'+segment and r.inv[t]['pk']==s['pk'] and r.inv[t]['fields']==s['fields'],'冻结主键')
        a=pinned(REVIEW/(part.replace('/','-')+'.json'),r.receipt['parts'][part])
        b=pinned(INDEX/part/'分区.json',a['bound'])
        check(a['part']==b['key']==part and b['binding']==r.scope and a['bound']==r.doc['parts'][part]
          and m['rows']==b['rows']==restore['rows'] and b['digest']==checked_file(INDEX/part),'原标记')
        n=sum(x[1] for x in b['hist']);check(n==a['sparse'] and bool(n)==bool(b['digest']),'标记数')
        parts[part]=dict(table=t,pk=s['pk'],fields=s['fields'],rows=b['rows'],source=m['sha256'],mask=b['digest'],
            hist=b['hist'],recovery=restore,base_review=r.receipt['parts'][part],jobs=m['tasks'])
        total.update(rows=b['rows'],sparse=n,fields=b['rows']*len(s['fields']),jobs=len(m['tasks']))
    check(len(parts)==255 and len(rec['inputs'])==14 and total==dict(rows=205208582,sparse=13346515,fields=2199403963,jobs=2752),'分母')
    return r,dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,inventory=sha(SNAP),
        source=r.digest,scope=r.scope,offline=built['binding'],rules=r.cfg['rules'],order=r.cfg['order'],defaults='P',
        parts=parts,totals=dict(total),eligible=False,applied=0)
def validate(folder,key,bind):
    p=folder/'分区.json';v=read(p)
    check(v['binding']==bind and v['part']==key and v['digest']==checked_file(folder),'断点 '+key)
    return sha(p)
def commit(folder,key,bind,query,db,meta,columns):
    guard(folder,4<<30)
    if not folder.exists():
        folder.parent.mkdir(parents=True,exist_ok=True)
        with tempfile.TemporaryDirectory(dir=folder.parent) as tmp:
            stage=Path(tmp)/'分区';stage.mkdir();dest=stage/'标记.parquet'
            if meta['hist']:
                db.execute('copy ('+query+') to ? (format parquet,compression zstd)',[str(dest)])
                db.read_parquet(str(dest),hive_partitioning=False).create_view('exported',replace=True)
                check(db.sql('select * from exported limit 0').columns==columns+['mask'],'字段顺序')
                names=','.join(map(quote,columns))
                n=sum(v for _,v in meta['hist'])
                check(db.sql('select count(*),count(distinct row('+names+')) from exported').fetchall()==[(n,n)],'键数量 '+key)
                check([list(x) for x in db.sql('select mask,count(*) from exported group by 1 order by 1').fetchall()]==meta['hist'],'标记分布')
                db.execute('drop view exported')
            save_new(stage/'分区.json',dict(binding=bind,part=key,digest=checked_file(stage),rows=meta['rows']))
            guard(folder);check(not folder.exists(),'并发');stage.rename(folder)
    return validate(folder,key,bind)
def run():
    guard(OUT,6<<30);assert_offline();r,cfg=manifest()
    from field_lookup import INDEX
    OUT.mkdir(exist_ok=True,parents=True);bind=save_new(BIND,cfg)
    parts={}
    with connect() as db:
        for key,m in cfg['parts'].items():
            src=Path(r.cfg['parts'][key]['path']);check(sha(src)==m['source'],'原分区 '+key)
            columns=','.join('a.'+quote(c) for c in m['pk'])
            if m['hist']:
                db.read_parquet(str(src),file_row_number=True,hive_partitioning=False).create_view('data',replace=True)
                db.read_parquet(str(INDEX/key/'标记.parquet'),hive_partitioning=False).create_view('flags',replace=True)
            sql='select '+columns+',b.mask from data a join flags b on a.file_row_number=b.ordinal'
            parts[key]=commit(OUT/key,key,bind,sql,db,m,m['pk'])
            if len(parts)%40==0:print('已按主键保存',len(parts),flush=True)
    check(manifest()[1]==cfg,'打包期间来源变动')
    result=dict(binding=bind,version=RULE,snapshot=V,parts=parts,totals=cfg['totals'],eligible=False)
    print(save_new(PROOF,result),len(parts),cfg['totals']);check(read(PROOF)==result,'回读')
if __name__=='__main__':run()
