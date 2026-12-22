"""Inspect alternate 6-K coverage in the prior snapshot, then replay the same subjects in the new snapshot."""
from collections import Counter
import csv
import json
from pathlib import Path
import re
import sys
import tempfile
import zipfile

from center import V,M,guard,check,sha,read,external_output_lock
from event_sources import OUT as INITIAL,candidate,context,COLUMNS,HEADER,POLICY
from event_bridge import OUT as BRIDGE
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
import sec_snapshot

SCRIPT=Path(__file__)
OUT=WORK/'公司事件来源扩展'/sha(SCRIPT)[:16]
FOREIGN=('6-K','6-K/A')
GUIDE=dict(POLICY)
GUIDE.update({
'目标':'对 SEC 历史申报加入 6-K 及修订，量化原事件比对遗漏；在相同主体范围比较后续归档。',
'范围':'沿用 29,617 个主体与各自全部历史附件。旧包仅补查原索引未含的 6-K；新包重建同口径报表索引。全部表单另计频数。',
'判断规则':'6-K 只产生同日申报线索，不赋予 8-K 项目号。单独区分 6-K、6-K/A、已有表单和后续修订。',
'核验依据':'https://www.sec.gov/files/form6-k.pdf 及 SEC 两版历史包、官方季度目录与旧包表单计数。',
'独立验收':'新旧主档同一主体集合。逐分片回查源列位置及行数。旧包 6-K 频数独立重现；新包与季度索引做双向对照。',
'修复方法':'保留既有回执与差异。对原先无表单的键复核同日 6-K 的实际覆盖，不按表单名称猜测事件类型。',
'修复边界':'没有原件和供应商规则时不能直接把 6-K 视作 81，缺历史档案和后续日期不补零。'})

def settings(new):
    batches,base=context()
    init=INITIAL/'事件源.json'
    check(read(init)['rule']==sha(INITIAL/'范围.json') and read(INITIAL/'范围.json')==base,'first extraction')
    cfg=dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=GUIDE,prior=sha(init),
            quarter=sha(BRIDGE/'季度核对.json'),reference=base['source'],foreign=list(FOREIGN),new=new)
    if new:
        cfg['archive']=sec_snapshot.verify()
    return batches,cfg

def shard(db,z,ids,temp,rule,new):
    path=temp/'selected.csv'
    counts=Counter()
    freq=Counter()
    locations=[]
    with path.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(COLUMNS)
        for c in ids:
            counts['issuers']+=1
            main='CIK'+c+'.json'
            if main not in z.NameToInfo:
                locations.append((c,main,None,None))
                counts['missing_main']+=1
                continue
            obj=json.loads(z.read(main))
            check(int(obj['cik'])==int(c),'subject drift')
            files=[main]+[m['name'] for m in obj['filings']['files']]
            check(len(files)==len(set(files)),'repeated history member')
            for key in files:
                check(key==main or re.fullmatch('CIK'+c+r'-submissions-\d+[.]json',key),'unexpected member')
                if key not in z.NameToInfo:
                    locations.append((c,key,None,None))
                    counts['missing_member']+=1
                    continue
                data=obj['filings']['recent'] if key==main else json.loads(z.read(key))
                size=len(data['form'])
                check(all(len(data[k])==size for k in HEADER),'misaligned SEC columns')
                locations.append((c,key,size,z.getinfo(key).CRC))
                counts.update(members=1,checked=size)
                freq.update(data['form'])
                for j,form in enumerate(data['form']):
                    if form in FOREIGN or (new and candidate(form)):
                        writer.writerow([c,key,j,*[data[k][j] for k in HEADER]])
                        counts['selected']+=1
                        counts['foreign']+=int(form in FOREIGN)
    p=temp/'selected.parquet'
    db.execute("""copy (select * from read_csv(?,header=true,all_varchar=true,strict_mode=true,nullstr='__missing__'))
         to ? (format parquet,compression zstd)""",[str(path),str(p)])
    part=db.read_parquet(str(p))
    with path.open('r',encoding='utf-8',newline='') as f:
        original=csv.reader(f,strict=True)
        check(next(original)==part.columns==COLUMNS and Counter(map(tuple,original))==Counter(part.fetchall()),'slot replay')
    check(counts['checked']==sum(freq.values()) and counts['foreign']==sum(freq[g] for g in FOREIGN) and
          counts['selected']==sum(n for k,n in freq.items() if k in FOREIGN or (new and candidate(k))),'form count')
    path.unlink()
    save_new(temp/'回读.json',dict(rule=rule,ids=ids,locations=list(map(list,locations)),counts=dict(counts),forms=dict(freq),file=sha(p)))

def run(new,trial):
    guard(OUT,5<<30)
    folder=OUT/('新包' if new else '原包')
    folder.mkdir(exist_ok=True,parents=True)
    batches,cfg=settings(new)
    rule=save_new(folder/'范围.json',cfg)
    path=sec_snapshot.PACKAGE if new else Path(cfg['reference']['path'])
    parts={}
    totals=Counter()
    freq=Counter()
    with connect() as db,zipfile.ZipFile(path) as z:
        check(len(z.NameToInfo)==len(z.filelist),'duplicate members in archive')
        for name,ref in batches.items():
            if trial and name not in (min(batches),max(batches),'main001600'):
                continue
            dest=folder/name
            ids=read(ref)['ids']
            if not dest.exists():
                guard(dest,3<<30)
                with tempfile.TemporaryDirectory(dir=folder) as tmp:
                    shard(db,z,ids,Path(tmp),rule,new)
                    Path(tmp).rename(dest)
            receipt=dest/'回读.json'
            info=read(receipt)
            check(info['rule']==rule and info['ids']==ids and sha(dest/'selected.parquet')==info['file'],'member binding')
            parts[name]=sha(receipt)
            totals.update(info['counts'])
            freq.update(info['forms'])
            if trial or len(parts)%20==0:
                print(name,dict(totals),flush=True)
    if trial:
        return
    initial=read(INITIAL/'事件源.json')
    if not new:
        check(initial['forms']==freq and all(initial['counts'][k]==totals[k] for k in ['members','issuers','checked']),'prior form replay')
    check(cfg==settings(new)[1] and set(parts)==set(batches) and totals['issuers']==initial['counts']['issuers'],'denominator')
    print(save_new(folder/'汇总.json',dict(rule=rule,parts=parts,counts=dict(totals),forms=dict(freq),eligible=False)),dict(totals))
if __name__=='__main__':
    with external_output_lock(M/'公司事件来源扩展.lock'):
        check(sys.argv[1:] in (['old'],['new'],['old','--trial'],['new','--trial']),'mode')
        run(sys.argv[1]=='new','--trial' in sys.argv)
