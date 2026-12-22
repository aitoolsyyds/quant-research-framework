"""Reattach sparse flags to the offline snapshot using full keys, never original physical positions."""
from pathlib import Path
from collections import Counter
from center import guard,sha,read,check,V
from governance import PLAN,SNAP,RULE
from normalize import connect,quote
from offline_rebuild import assert_offline,HIDDEN
from offline_quality_pack import BASE,OUT as PACK,PROOF as ARCHIVE,BIND,commit,pinned,validate,POLICY as BASE_POLICY
from evidence import save_new
SCRIPT=Path(__file__)
OUT=BASE/('质量离线复原-'+sha(SCRIPT)[:16])
INDEX=OUT/'输入.json'
PROOF=OUT/'复原.json'
POLICY=dict(BASE_POLICY,目标='离线从主键例外重建对准恢复数据行号的质量索引，逐行确认原始键唯一性及分区。',判断规则='拒读旧标准化、质量、正式和查询四目录。逐个核实恢复分区和标记摘要，完整匹配每一个键，缺失主键或多重对应均中止。',失败恢复='先检查版本和已提交分区。从第一个未完成的分区重建，禁止对有歧义的行写入标记。')
def inputs():
    archive=pinned(ARCHIVE,'e6439657108adc60501a886ca0874b0273b9ca58b8401f498f8a3bb481b7911a')
    cfg=pinned(BIND,archive['binding'])
    check(cfg['inventory']==sha(SNAP) and cfg['program']==sha(SCRIPT.with_name('offline_quality_pack.py'))
      and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE and cfg['defaults']=='P'
      and not cfg['eligible'] and cfg['applied']==0 and archive['parts'].keys()==cfg['parts'].keys(),'来源')
    return cfg,archive
def run():
    guard(OUT,6<<30);assert_offline(True)
    cfg,archive=inputs()
    OUT.mkdir(exist_ok=True,parents=True)
    bind=save_new(INDEX,dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),archive=sha(ARCHIVE),
         source=sha(BIND),unreadable=HIDDEN,network='DENIED',policy=POLICY,eligible=False))
    parts={};stats=Counter()
    with connect() as db:
        for key,m in cfg['parts'].items():
            src=Path(m['recovery']['path']);folder=PACK/key
            check(src.resolve().is_relative_to(BASE.resolve()) and sha(src)==m['recovery']['digest']
              and validate(folder,key,archive['binding'])==archive['parts'][key],'数据或例外 '+key)
            fields=m['fields'];pk=m['pk'];cols=','.join(map(quote,pk))
            view=db.read_parquet(str(src),hive_partitioning=False,file_row_number=True)
            check(view.columns==fields+['file_row_number'],'字段 '+key)
            view.create_view('restored',replace=True)
            if not (OUT/key).exists():
                nulls=' or '.join(quote(c)+' is null' for c in pk)
                n=m['rows']
                check(db.sql('select count(*),count(distinct row('+cols+')),countif('+nulls+'),min(file_row_number),max(file_row_number) from restored').fetchall()
                  ==[(n,n,0,0,n-1)],'空键、重键或行数 '+key)
            if m['hist']:
                db.read_parquet(str(folder/'标记.parquet'),hive_partitioning=False).create_view('exceptions',replace=True)
            sql='select r.file_row_number::uinteger as ordinal,e.mask from restored r join exceptions e using('+cols+') order by r.file_row_number'
            parts[key]=commit(OUT/key,key,bind,sql,db,m,['ordinal'])
            stats.update(rows=m['rows'],fields=m['rows']*len(fields),sparse=sum(n for _,n in m['hist']),jobs=len(m['jobs']))
            if len(parts)%32==0:print('隔离重建',len(parts),dict(stats),flush=True)
    check(inputs()==(cfg,archive) and stats==cfg['totals'],'分母')
    result=dict(binding=bind,parts=parts,totals=dict(stats),defaults=cfg['defaults'],eligible=False,applied=0)
    print(save_new(PROOF,result),len(parts),stats);check(read(PROOF)==result,'回读')
if __name__=='__main__':run()
