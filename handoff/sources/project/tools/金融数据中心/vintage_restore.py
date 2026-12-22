"""Rebuild each archived vendor table with current Parquet plus the earlier rows that differ."""
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
import sys
import tempfile

from center import O,M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import acquisition,save_new
from normalize import connect,quote
from quote_check import checked_manifest
from version_delta import OLD,OUT as DELTA,old_parts,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'历史版本还原'/sha(SCRIPT)[:16]
POLICY=dict(BASE,
  目标='按固定版本精准还原旧表，不让后来的修改、增加或删除改写早期档案。',
  范围='每份历史原包独立对照当前包，所有主键和原字段。两次出现的同一历史行分版本核对，不相加作证券总量。',
  业务边界='下载完成只证明此时留有一份档案。不能代替供应商首次可见、事件生效、公开或修订时刻。',
  输入='原 ZIP、旧清单、当前下载回执和 Parquet、历史逐键变更和原始下载清单。',
  输出='按版本保存旧侧独有和被改写的旧行。其余按当前分区及差异键还原。日期无凭证则为空。',
  判断规则='当前表排除所有变动键，再加入旧值。字节相同且空变动集的原件直接复用。',
  核验依据='旧表从 ZIP 重新按文本读取。独立双向全字段多重集差集，引用固定版本及主键变化的原始证据。',
  异常分类='回放多行、少行、值变化、原件或版本漂移均停止。缺获取时点单列。',
  修复方法='先核原始表和变动键，按程序和来源新版本重建受影响分区。',
  修复边界='仅回放指定版本，不将其当作已知历史，不覆盖或自动更正任何原值。',
  关联影响='B04、Q14、Q20、Q21、Q22。历史资格和发布日期须另验。',
  独立验收='按所有原字段与原包双向 EXCEPT ALL。相同 ZIP 逐字节摘要和行数绑定，逐分区复核变化计数和摘要。',
  失败恢复='分区完成才原子提交，已有输出逐项核摘要。恢复仅处理未完成部分。既有回执或输入漂移则停止。',
  完成条件='旧侧全量可恢复，独有和改写原值可追溯。仅为版本证据，任何用途均不直接放行。')

def utc(s):
    dt=datetime.fromisoformat(s)
    check(dt.tzinfo is not None,'undated zone')
    return dt.astimezone(timezone.utc).isoformat()

def capture(path,ref,table):
    if path.parent.name=='raw':
        manifest=path.parent.parent/'download_manifest.json'
        item,=[x for x in read(manifest)['tables'] if x['table']==table]
        check(item['history']=='full' and item['status']=='DOWNLOADED' and
              item['sha256']==ref['sha256'] and item['bytes']==ref['bytes'] and
              utc(item['requested_at'])<=utc(item['completed_at']),'archive manifest')
        return dict(completed=utc(item['completed_at']),original=item['completed_at'],manifest=sha(manifest))
    # A filename, filesystem modification or check date does not prove acquisition time.
    return dict(completed=None,original=None,manifest=None)

def freeze():
    guard(OUT)
    proof=acquisition()['tables']
    p=DELTA/'规则与范围.json'
    cfg=read(p)
    check(cfg['program']==sha(SCRIPT.with_name('version_delta.py')) and cfg['plan']==sha(PLAN)
          and cfg['snapshot']==V and cfg['version']==RULE and cfg['archives']==proof
          and cfg['index']==sha(OLD) and cfg['snapshot_manifest']==sha(SNAP),'delta scope')
    OUT.mkdir(parents=True,exist_ok=True)
    rule=save_new(OUT/'范围.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),
        policy=POLICY,delta=sha(p),helpers={n:sha(SCRIPT.with_name(n)) for n in
        ['normalize.py','version_delta.py','quote_check.py']},history=sha(OLD),sources=proof))
    return rule,proof

def group(files):
    result={}
    for file in files:
        result.setdefault(Path(file).parent.name if len(files)>1 else 'all',[]).append(file)
    return result

def view(db,name,files,fields):
    if files:
        r=db.read_parquet(list(map(str,files)),hive_partitioning=False)
        check(r.columns==fields,'field order '+name)
        r.create_view(name,replace=True)
    else:
        cols=','.join('NULL::varchar as '+quote(c) for c in fields)
        # Use the same namespace as create_view. A TEMP view would hide a later non-empty year.
        db.execute('create or replace view '+name+' as select '+cols+' where false')

def materialize(db,dest,part,source,changes,pk,fields,stored,binding,identical):
    key=','.join(map(quote,pk))
    delta=Counter(changes['delta'])
    count=delta['OLD_ONLY']+delta['CHANGED']
    check(changes['old']-delta['OLD_ONLY']==changes['new']-delta['NEW_ONLY'] and
          set(delta)<=set(['OLD_ONLY','NEW_ONLY','CHANGED']),'delta arithmetic')
    view(db,'modern',stored,fields)
    db.read_parquet(str(part/'键.parquet'),hive_partitioning=False).create_view('changed_keys',replace=True)
    check(dict(db.sql('select state,count(*) from changed_keys group by 1').fetchall())==dict(delta)
          and db.sql('select count(*) from modern').fetchall()==[(changes['new'],)],'source cardinality')
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        tmp=Path(tmp)
        piece=tmp/'旧行.parquet'
        if identical:
            check(not delta and not source,'same file')
        else:
            view(db,'original',source,fields)
            if count:
                db.execute(f"""copy (select o.* from original o semi join changed_keys d using({key}))
                              to ? (format parquet,compression zstd)""",[str(piece)])
            view(db,'replacements',[piece] if count else [],fields)
            check(db.sql('select count(*) from replacements').fetchall()==[(count,)],'overlay size')
            db.execute(f"""create or replace temp view recovered as
                      select m.* from modern m anti join changed_keys d using({key})
                      union all select * from replacements""")
            for a,b in [('original','recovered'),('recovered','original')]:
                check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'reconstruction '+a)
            check(db.sql('select count(*) from original').fetchall()==[(changes['old'],)],'archive count')
        save_new(tmp/'回读.json',dict(binding=binding,part=part.name,change=sha(part/'回读.json'),
             archive=changes['old'],current=changes['new'],stored=count,delta=dict(delta),
             payload=sha(piece) if count else None,test='SAME_ZIP' if identical else 'BOTH_EXCEPT_ALL'))
        tmp.rename(dest)

def validate(target,binding,receipt,changes,identical):
    info=read(target/'回读.json')
    check(info['binding']==binding and info['change']==sha(receipt) and info['part']==target.name
          and info['archive']==changes['old'] and info['current']==changes['new'] and info['delta']==changes['delta']
          and info['test']==('SAME_ZIP' if identical else 'BOTH_EXCEPT_ALL'),'part proof')
    wait=changes['delta'].get('CHANGED',0)+changes['delta'].get('OLD_ONLY',0)
    piece=target/'旧行.parquet'
    check(wait==info['stored'] and piece.exists()==bool(wait) and
          (sha(piece) if wait else None)==info['payload'],'overlay hash')

def restore(table,old,ref,scope,files,schema,proof,rule):
    path=Path(old)
    check(path.resolve().stat().st_dev==O.stat().st_dev and path.stat().st_size==ref['bytes']
          and sha(path)==ref['sha256'],'prior zip')
    source=DELTA/table/ref['sha256']
    pair=read(source/'版本对.json')
    doc=source/'版本差异.json'
    d=read(doc)
    check(sha(doc)==scope['pairs'][old] and d['policy']==sha(source/'版本对.json')
          and pair['path']==old and pair['reference']==ref and pair['pk']==schema['pk']
          and pair['config']==scope['policy'],'source proof')
    archive=capture(path,ref,table)
    dest=OUT/table/ref['sha256']
    dest.mkdir(parents=True,exist_ok=True)
    same=ref['sha256']==proof['sha256']
    binding=save_new(dest/'版本.json',dict(rule=rule,table=table,pair=sha(doc),path=old,ref=ref,received=archive,
                 same_zip=same,current=proof['sha256']))
    current=group(files)
    stats=Counter()
    results={}
    missing=[]
    counts=Counter()
    for k,h in d['parts'].items():
        receipt=source/k/'回读.json'
        change=read(receipt)
        check(sha(receipt)==h and change['digest']==sha(source/k/'键.parquet') and
              change['policy']==d['policy'] and change['part']==k,'delta partition')
        stats.update(change['delta'])
        counts.update(old=change['old'],new=change['new'])
        if (dest/k).exists():
            validate(dest/k,binding,receipt,change,same)
        else:
            missing.append(k)
    check(set(current)<=set(d['parts']) and stats==Counter(d['delta']) and counts['old']==d['old']
          and counts['new']==proof['rows']==d['current'] and (not same or not stats),'scope')
    if missing:
        guard(dest,16<<30)
        with tempfile.TemporaryDirectory(dir=dest) as tmp,connect() as db:
            original={} if same else old_parts(db,Path(tmp),path,schema['fields'],len(files)>1)
            check(same or set(original)|set(current)==set(d['parts']),'partition set')
            for k in missing:
                receipt=source/k/'回读.json'
                guard(dest,6<<30)
                materialize(db,dest/k,source/k,original.get(k),read(receipt),schema['pk'],schema['fields'],
                            current.get(k),binding,same)
                validate(dest/k,binding,receipt,read(receipt),same)
    check(sha(path)==ref['sha256'] and sha(SCRIPT)==read(OUT/'范围.json')['program'],'archive drift')
    for k in d['parts']:
        results[k]=sha(dest/k/'回读.json')
    print(table,ref['sha256'][:10],len(missing),dict(counts),dict(stats),flush=True)
    return save_new(dest/'还原.json',dict(binding=binding,parts=results,delta=dict(stats),
                    archived=counts['old'],stored=stats['CHANGED']+stats['OLD_ONLY'],eligible=False))

def run(selected):
    rule,proof=freeze()
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as tmp:
        sample=Path(tmp)/'case.parquet'
        db.execute("copy (select 'A' as id) to ? (format parquet)",[str(sample)])
        for present in (False,True,False,True):
            view(db,'replacements',[sample] if present else [],['id'])
            check(db.sql('select * from replacements').fetchall()==([('A',)] if present else []),'empty partition regression')
    schema=read(SNAP)
    archives=read(OLD)
    check({Path(k).stem for k in archives}==set(proof) and set(selected)<=set(proof),'unknown table')
    receipts={}
    for t in selected or sorted(proof,key=lambda t:proof[t]['rows']):
        files=checked_manifest(t,proof)
        current=Path(schema[t]['path'])
        receipt=current.with_suffix('.json')
        meta=read(O/'02_标准化数据'/t/V/'manifest.json')
        check(sha(current)==proof[t]['sha256']==read(receipt)['sha256'] and read(receipt)['fetched']==meta['fetched']
              and meta['rows']==meta['unique_rows']==proof[t]['rows'] and meta['fields']==schema[t]['fields'],'origin')
        path=DELTA/t/'历史对账.json'
        scope=read(path)
        check(scope['policy']==read(OUT/'范围.json')['delta'] and scope['plan']==sha(PLAN) and
              set(scope['pairs'])=={k for k in archives if Path(k).stem==t},'versions')
        refs={archives[k]['sha256']:restore(t,k,archives[k],scope,files,schema[t],proof[t],rule) for k in scope['pairs']}
        check(len(refs)==len(scope['pairs']),'duplicate version id')
        receipts[t]=save_new(OUT/t/'清单.json',dict(rule=rule,source=sha(path),archives=refs,
                        received=utc(meta['fetched']),current=meta['sha256'],original=sha(receipt)))
    if not selected:
        target=OUT/'全表还原.json'
        print(target,save_new(target,dict(rule=rule,tables=receipts,eligible=False)),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'历史版本还原.lock'):
        run(sys.argv[1:])
