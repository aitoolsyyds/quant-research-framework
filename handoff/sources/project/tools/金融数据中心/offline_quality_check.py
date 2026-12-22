"""A09. Verify exception keys and flags bidirectionally after an isolated restore."""
from pathlib import Path
from collections import Counter
from center import guard,sha,read,check,V
from governance import PLAN,RULE
from normalize import connect,quote
from evidence import save_new
from offline_rebuild import assert_offline,HIDDEN
from offline_search_check import OUT as AUDIT
from offline_quality_pack import BIND,PROOF as ARCHIVE,OUT as PACK,pinned,validate,checked_file,EXPECTED
from offline_quality_restore import SCRIPT as BUILD,OUT as REC,PROOF as RESTORED,INDEX as RESTORE_INDEX,inputs,POLICY as BASE
from field_lookup import Review,INDEX,REVIEW
from field_state_check import classify
SCRIPT=Path(__file__)
OUT=REC/('独立复核-'+sha(SCRIPT)[:16])
PROOF=OUT/'恢复复核.json'
POLICY=dict(BASE,目标='独立从新旧两个物理分区计算标记对应键，按完整键和原始原因为准，统计行序变化。',判断规则='复验每个分区的两侧摘要和逐列双向比较回执。按两侧各自行号直接还原所有非零标记，查主键和标记值双向差集。重验字段、行和事件分布。',业务边界='仅复原冻结 B07 的稀疏标记与默认待核规则。未在独立介质恢复，未验证后续业务更正和正式发布。')
def differences(db,a,b,cols):
    return db.sql(f'select count(*) from (select {cols} from {a} except all select {cols} from {b})').fetchall()[0][0]
def tests(db):
    db.execute("create temp table qa as select * from (values ('X','',7),('X','1',3)) t(a,b,mask)")
    for i,p in enumerate(["('X','1',3),('X','',7)","('X','1',7),('X','',3)","('X','1',3)","('X','1',3),('X','1',3),('X','',7)","('X','1',3),('X',NULL,7)"]):
        db.execute('create or replace temp table qb as select * from (values '+p+') t(a,b,mask)')
        result=tuple(differences(db,x,y,'a,b,mask') for x,y in [('qa','qb'),('qb','qa')])
        check(result==[(0,0),(2,2),(1,0),(0,1),(1,1)][i],'反例')
    return 5
def run():
    guard(OUT,6<<30);assert_offline();r=Review();cfg,archive=inputs()
    restored=pinned(RESTORED,'0d53671e70181e9dfb087293fade6ff3c2dce3d2a4304c903c332de1a133cd9c')
    base=pinned(RESTORE_INDEX,restored['binding'])
    check(base['program']==sha(BUILD) and base['network']=='DENIED' and base['unreadable']==HIDDEN and base['archive']==sha(ARCHIVE)
       and base['source']==sha(BIND) and r.digest==EXPECTED and cfg['rules']==r.cfg['rules'] and cfg['order']==r.cfg['order']
       and cfg['defaults']==r.cfg['defaults']==restored['defaults']=='P' and not restored['eligible'] and not restored['applied'],'范围')
    check(r.receipt['parts'].keys()==restored['parts'].keys()==cfg['parts'].keys(),'缺失分区')
    previous=pinned(AUDIT/'断网反查.json','6c08f3fb825258acff69a1d0620c18e22f48bf5051ddea6bc6c47c28bbb110f6')
    original=Path(previous['receipt']['path']);history=pinned(original,previous['receipt']['sha256'])
    check(history['source_only']==history['recovered_only']==0 and history['plan']==sha(PLAN),'逐列比较')
    OUT.mkdir(parents=True,exist_ok=True);summary={};totals=Counter();rows=Counter();fields=Counter();moved=Counter()
    with connect() as db:
        fixtures=tests(db)
        for key,m in cfg['parts'].items():
            guard(OUT,5<<30);name=key.replace('/','-')+'.json';t=m['table'];part=r.cfg['parts'][key];n=m['rows']
            prior=pinned(original.parent/name,history['files'][name]);met=prior['metrics']
            a=pinned(REVIEW/name,r.receipt['parts'][key]);src=pinned(INDEX/key/'分区.json',a['bound'])
            check(m['base_review']==r.receipt['parts'][key] and m['source']==part['sha256']==prior['binding']['original']==sha(Path(part['path']))
               and m['recovery']['digest']==prior['binding']['recovered']==sha(Path(m['recovery']['path']))
               and met['reference_only']==met['recovered_only']==0 and n==met['rows']==src['rows'] and m['mask']==src['digest']==checked_file(INDEX/key)
               and m['pk']==r.inv[t]['pk'] and m['fields']==r.inv[t]['fields'] and m['jobs']==part['tasks'],'来源 '+key)
            check(validate(PACK/key,key,archive['binding'])==archive['parts'][key] and validate(REC/key,key,restored['binding'])==restored['parts'][key],'新索引')
            hist=[];changed=0;sp=a['sparse'];missing=extra=0
            check(bool(sp)==bool(checked_file(REC/key))==bool(checked_file(PACK/key))==bool(m['mask']),'文件范围')
            if sp:
                cols=','.join(map(quote,m['pk']));compare=cols+',mask'
                for label,path,idx in [('prior',part['path'],INDEX),('recovered',m['recovery']['path'],REC)]:
                    db.read_parquet(path,hive_partitioning=False,file_row_number=True).create_view('p',replace=True)
                    db.read_parquet(str(idx/key/'标记.parquet'),hive_partitioning=False).create_view('q',replace=True)
                    db.execute(f'create or replace temp table {label} as select {compare},ordinal from p join q on ordinal=file_row_number')
                    check(db.sql(f'select count(*),count(distinct ordinal),count(distinct row({cols})),countif(mask>0) from {label}').fetchall()==[(sp,sp,sp,sp)]
                         and db.sql('select count(*) from q').fetchall()==[(sp,)],'定位 '+key)
                db.read_parquet(str(PACK/key/'标记.parquet'),hive_partitioning=False).create_view('keyed',replace=True)
                for left,right in [('prior','recovered'),('keyed','prior')]:
                    missing+=differences(db,left,right,compare);extra+=differences(db,right,left,compare)
                check(not missing and not extra,'主键差异 '+key)
                changed=db.sql(f'select count(*) from prior a join recovered b using({cols}) where a.ordinal<>b.ordinal').fetchall()[0][0]
                hist=[list(x) for x in db.sql('select mask,count(*) from recovered group by 1 order by 1').fetchall()]
            check(hist==src['hist']==m['hist'],'标记分布')
            byfield,byrow,causes=classify(cfg['rules'].get(t,{}),m['fields'],hist,n)
            check(byfield==a['fields'] and byrow==a['rows'] and causes==a['events'],'字段状态 '+key)
            rows.update(byrow)
            for v in byfield.values():fields.update(v)
            moved[t]+=changed;totals.update(rows=n,sparse=sp,jobs=len(m['jobs']),fields=n*len(m['fields']))
            summary[key]=dict(source=history['files'][name],mask=a['bound'],restored=restored['parts'][key],archive=archive['parts'][key],
               moved=changed,sparse=sp,missing=missing,extra=extra,rows=n)
            if len(summary)%40==0:print('独立复核',len(summary),sum(moved.values()),flush=True)
    check(totals==cfg['totals']==restored['totals'] and rows==r.receipt['row_labels'] and fields==r.receipt['field_labels']
        and len(summary)==len(history['files'])==255 and Review().digest==EXPECTED,'总量')
    assert_offline()
    result=dict(policy=POLICY,program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),source=EXPECTED,original=sha(original),archive=sha(ARCHIVE),
        restored=sha(RESTORED),parts=summary,fixtures=fixtures,totals=dict(totals),rows=dict(rows),fields=dict(fields),moved=dict(moved),eligible=False,applied=0)
    print(save_new(PROOF,result),sum(moved.values()),dict(totals),rows,fields);check(read(PROOF)==result,'复核回读')
if __name__=='__main__':run()
