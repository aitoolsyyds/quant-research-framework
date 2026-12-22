"""Replay historical revisions from the original vendor archives, without editing either version."""
import csv
from collections import Counter
from pathlib import Path
import shutil
import sys
import tempfile
import zipfile

from center import O,M,V,check,guard,sha,read,external_output_lock
from governance import RULE,SNAP,WORK,PLAN,QUEUE,QDIR
from normalize import connect,quote
from evidence import save_new,acquisition,commit
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'版本逐键核对'/sha(SCRIPT)[:16]
OLD=M/'旧包清单.json'
POLICY={
'目标':'按冻结主键重演既有全部原包相对本次快照的增删改，防止只比较近期、只看数量或继承清洗错误。',
'范围':'旧清单每包独立对照，当前全部字段与分区。相同文件核对摘要，不物理复制。历史多次出现的键不跨版本加总。',
'业务边界':'标识按供应商主键做物理差分。主键变化会表现为两侧独有，不能视为真实新增退市或已证明的证券连续性。',
'输入':'原始归档、历史清单、下载回执、标准分区、旧的清洗版差分及规则队列。保留旧侧独有年份。',
'输出':'每个版本对逐键的变更类别、变更字段位置、字段统计、原包路径、报告和前次差分的双向差集。',
'判断规则':'原件按文本保留空串与精度，禁止浮点转换。主键须唯一。缺失主键、重复和模式变化先排查。按完整键和每个非键列比较。',
'核验依据':'旧 ZIP 表头、长度、CRC、SHA-256，当前原件与分区核验，首次比较的键清单和独立多重集差。',
'容差':'键、字段文本、存在性零容差。仅文本变化也保留，不推断经济意义。',
'异常分类':'旧有新无、新有旧无、同键不同字段、首次差分无法复现、键冲突分别记录。未知原因仍待查。',
'修复方法':'核对代码沿革、证券身份、申报修订、截止时间及原始文件。定位处理损失后重建受影响的分区和下游索引。',
'修复边界':'不覆盖旧版本、删除独有记录、自动恢复旧值或合并同名证券。禁止以本次快照替代当时可见版本。',
'关联影响':'Q02、Q03、Q14、Q19、Q20、Q21、Q22，历史输入重算须另行授权。',
'独立验收':'全行多重集的单向差额分别等于旧独有加修改、新独有加修改。写后复读键、位图、字段数并核对旧差分。',
'失败恢复':'按表和旧包冻结，逐分区回读复用，摘要冲突停止对应批次，未登记分区不作验收。',
'完成条件':'全部原包与当前表有对应关系，旧独有与各字段变化可原件回溯。变化原因及用途影响未证实时只部分登记。',
'持续维护':'新增快照、归档或键规则变化需重新绑定并保存本轮依据。'}

def old_parts(db,folder,path,fields,split):
    source=folder/'历史.csv'
    with zipfile.ZipFile(path) as z:
        member,=z.infolist()
        with z.open(member) as src,source.open('xb') as dest:
            shutil.copyfileobj(src,dest,8<<20)
        check(source.stat().st_size==member.file_size,'length')
    with source.open(encoding='utf-8-sig',newline='') as f:
        check(next(csv.reader(f,strict=True))==fields,'schema')
    schema=','.join("'"+c+"':'VARCHAR'" for c in fields)
    sql="""select * from read_csv(?,columns={"""+schema+"""},header=true,auto_detect=false,
       strict_mode=true,delim=',',quote='"',escape='"',nullstr='__FC_NO_NULL_7231__')"""
    if split:
        dest=folder/'history'
        db.execute("copy (select *,substr(date,1,4) as year from ("+sql+
                   ")) to ? (format parquet, partition_by(year))",[str(source),str(dest)])
        files={}
        for file in dest.glob('year=*/*.parquet'):
            files.setdefault(file.parent.name,[]).append(str(file))
        check(files and all(k.startswith('year=') for k in files),'year layout')
    else:
        dest=folder/'prior.parquet'
        db.execute("copy ("+sql+") to ? (format parquet)",[str(source),str(dest)])
        files={'all':[str(dest)]}
    source.unlink()
    return files

def validate_side(db,table,pk):
    key=','.join(map(quote,pk))
    missing=' or '.join("nullif("+quote(c)+",'') is null" for c in pk)
    n,u,void=db.execute(f"select count(*),count(distinct ({key})),countif({missing}) from {table}").fetchone()
    check(n==u and not void,'key gap '+table+' '+str((n,u,void)))
    return n

def compare(db,old,new,schema,part,dest,rule):
    final=dest/part
    if not final.exists():
        guard(dest,6<<30)
        for name,files in [('earlier',old),('latest',new)]:
            if files:
                db.read_parquet(files,hive_partitioning=False).create_view(name,replace=True)
            else:
                cols=','.join('NULL::varchar as '+quote(c) for c in schema['fields'])
                db.execute('create or replace temp view '+name+' as select '+cols+' where false')
        pk=schema['pk']
        fields=schema['fields']
        keys=','.join(map(quote,pk))
        data=[quote(c) for c in fields if c not in pk]
        all_fields=','.join(map(quote,fields))
        a,b=(validate_side(db,k,pk) for k in ['earlier','latest'])
        first=quote(pk[0])
        mark="||".join("if(a."+c+" is distinct from b."+c+",'1','0')" for c in data)
        sql=f"""with raw as (select {keys},a.{first} is null n,b.{first} is null o,
          case when a.{first} is not null and b.{first} is not null then {mark} end field_mask
          from earlier a full join latest b using({keys}))
          select {keys},case when n then 'NEW_ONLY' when o then 'OLD_ONLY' else 'CHANGED' end as state,
          field_mask from raw where n or o or contains(field_mask,'1')"""
        with tempfile.TemporaryDirectory(dir=dest) as tmp:
            ref=Path(tmp)/'键.parquet'
            db.execute('copy ('+sql+') to ? (format parquet,compression zstd)',[str(ref)])
            db.read_parquet(str(ref),hive_partitioning=False).create_view('updates',replace=True)
            n=validate_side(db,'updates',pk)
            changes=Counter(dict(db.execute('select state,count(*) from updates group by 1').fetchall()))
            check(sum(changes.values())==n and a+changes['NEW_ONLY']==b+changes['OLD_ONLY'],'delta count')
            for left,right,kind in [('earlier','latest','OLD_ONLY'),('latest','earlier','NEW_ONLY')]:
                count=db.execute(f"""select count(*) from (select {all_fields} from {left}
                    except all select {all_fields} from {right})""").fetchone()[0]
                check(count==changes['CHANGED']+changes[kind],'multiset '+kind)
            masks=db.execute('select field_mask,count(*) from updates where state=\'CHANGED\' group by 1').fetchall()
            check(all(len(mask)==len(data) and '1' in mask for mask,_ in masks),'mask length')
            stats={c:sum(num for mask,num in masks if mask[i]=='1') for i,c in enumerate(c for c in fields if c not in pk)}
            save_new(Path(tmp)/'回读.json',dict(policy=rule,part=part,old=a,new=b,delta=dict(changes),
                                            fields=stats,digest=sha(ref)))
            Path(tmp).rename(final)
    cert=read(final/'回读.json')
    check(cert['part']==part and cert['policy']==rule and sha(final/'键.parquet')==cert['digest'],'partition evidence')
    return cert

def replay(name,old,old_meta,files,schema,config):
    path=Path(old).resolve()
    check(path.stat().st_dev==O.stat().st_dev and path.stat().st_size==old_meta['bytes'] and
          sha(path)==old_meta['sha256'],'old source '+name)
    prev='12-01' in old
    dest=OUT/name/old_meta['sha256']
    dest.mkdir(parents=True,exist_ok=True)
    policy=save_new(dest/'版本对.json',dict(config=config,path=old,reference=old_meta,
                    field_order=[c for c in schema['fields'] if c not in schema['pk']],pk=schema['pk']))
    split=len(files)>1
    current={}
    for file in files:
        current.setdefault(Path(file).parent.name if split else 'all',[]).append(file)
    rec=dest/'版本差异.json'
    if rec.exists():
        r=read(rec)
        check(r['policy']==policy,'policy')
        for part,digest in r['parts'].items():
            sub=dest/part
            check(sha(sub/'回读.json')==digest and read(sub/'回读.json')['digest']==sha(sub/'键.parquet'),'partition')
        return sha(rec)
    guard(dest,24<<30)
    with connect() as db,tempfile.TemporaryDirectory(dir=dest) as tmp:
        earlier=old_parts(db,Path(tmp),path,schema['fields'],split)
        totals=Counter()
        detail=Counter()
        prior=present=0
        refs={}
        for part in sorted(set(earlier)|set(current)):
            row=compare(db,earlier.get(part),current.get(part),schema,part,dest,policy)
            totals.update(row['delta'])
            detail.update(row['fields'])
            prior+=row['old']
            present+=row['new']
            refs[part]=sha(dest/part/'回读.json')
        first=None
        if prev:
            historical=QDIR/(name+'_changes.parquet')
            report=read(QDIR/(name+'.json'))
            check(report['outputs'][str(historical)]['sha256']==sha(historical),'initial comparison')
            db.read_parquet(str(historical),hive_partitioning=False).create_view('initial')
            db.read_parquet([str(dest/p/'键.parquet') for p in refs],hive_partitioning=False).create_view('fresh')
            sel=','.join(map(quote,schema['pk']+['state']))
            first=dict(source=sha(historical))
            for a,b in [('initial','fresh'),('fresh','initial')]:
                first[a+'_only']=db.execute(f'select count(*) from (select {sel} from {a} except all select {sel} from {b})').fetchone()[0]
        check(sha(path)==old_meta['sha256'] and sha(SCRIPT)==read(OUT/'规则与范围.json')['program'],'changed')
        check(present==read(OUT/'规则与范围.json')['archives'][name]['rows'],'current coverage')
        print(name,old_meta['sha256'][:8],prior,present,dict(totals),first,flush=True)
        return save_new(rec,dict(policy=policy,parts=refs,old=prior,current=present,delta=dict(totals),fields=dict(detail),first=first))

def run(select,register):
    guard(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    prior=read(OLD)
    inventory=read(SNAP)
    proof=acquisition()['tables']
    check({Path(p).stem for p in prior}==set(inventory)==set(proof) and set(select)<=set(proof),'table list')
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'job digest')
    config=save_new(OUT/'规则与范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),rule=POLICY,
                       archives=proof,index=sha(OLD),snapshot_manifest=sha(SNAP)))
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[j for j in csv.DictReader(f) if j['parent']=='Q20']
    for name in select or sorted(proof,key=lambda k:proof[k]['rows']):
        files=checked_manifest(name,proof)
        check(sha(Path(inventory[name]['path']))==proof[name]['sha256'],'new ZIP')
        checks={k:replay(name,k,v,files,inventory[name],config) for k,v in prior.items() if Path(k).stem==name}
        matched=[j for j in jobs if j['dataset']==name]
        check({j['input']:j['expected_sha256'] for j in matched}==files and len(matched)==len(files),'task files')
        cert=OUT/name/'历史对账.json'
        states={j['id']:'PARTIAL' for j in matched}
        save_new(cert,dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=config,states=states,pairs=checks,
                           limits='仅核物理差分，历史有效身份、变化原因、修订和使用影响待查。'))
        if register:
            commit({k:(s,cert) for k,s in states.items()})
        print(name,len(checks),len(matched),'REGISTERED_PARTIAL' if register else 'REPLAYED',flush=True)

if __name__=='__main__':
    with external_output_lock(M/'版本逐键核对.lock'):
        run([s for s in sys.argv[1:] if s!='--register'],'--register' in sys.argv)
