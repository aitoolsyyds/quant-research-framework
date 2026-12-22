"""Verify every stored Companyfacts locator and its coverage against the full unfiltered JSON arrays."""
import hashlib,json,zipfile
from pathlib import Path
from decimal import Decimal
from collections import defaultdict,Counter
from center import guard,M,V,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from filing_period_resume import REPORT as INDEX,POLICY as BASE
from filing_period_index import SCOPE,source,Z
SCRIPT=Path(__file__)
OUT=WORK/'财务期间索引独立复查'/sha(SCRIPT)[:16]
PROOF=OUT/'逐项对照.json'
POLICY=dict(BASE,独立验收='按金额原始引用独立定位主体和申报。逐个遍历公司原始JSON中的实际命名空间和概念。按单位、顺序和位置逐项重建，核对空组和未返回成员。')
def files():
    record=read(INDEX);cfg=read(SCOPE)
    check(sha(INDEX)=='6333c6a58c1951e8d001774c4c7d3648b2f098de90830cc1040f178c7b202dd9' and record['binding']==sha(SCOPE)
        and cfg['source']==sha(Z) and cfg['plan']==sha(PLAN) and sha(source)==cfg['archive'],'索引')
    parts={}
    for f,h in record['parts'].items():
        p=Path(f);rec=read(p)
        file=p.parent/'定位.parquet'
        check(sha(p)==h and sha(file)==rec['file'] and p.parent.name not in parts,'定位文件')
        parts[p.parent.name]=str(file)
    check(parts.keys()==cfg['groups'].keys() and all(sha(Path(f))==h for f,h in read(Z)['parts'].items()),'分区')
    return record,cfg,parts
def expected(z,cik,accessions,tags):
    name=f'CIK{cik}.json'
    if name not in z.NameToInfo:return None,{}
    raw=z.read(name)
    member=json.loads(raw,parse_float=Decimal,parse_int=int)
    check(str(member['cik']).zfill(10)==cik,'发行人')
    out={};used=set()
    for ns,defs in member['facts'].items():
        if ns not in {'ifrs-full','us-gaap'}:continue
        for tag,desc in defs.items():
            if tag not in tags:continue
            for unit,values in desc['units'].items():
                for pos,row in enumerate(values):
                    acc=row['accn']
                    if acc not in accessions:continue
                    used.add(acc)
                    out[ns,tag,unit,str(pos)]=(acc,row.get('start') or None,row['end'],row['filed'],row['form'],str(row['val']))
    return [z.getinfo(name).CRC,len(out),len(used)],out
def run():
    guard(OUT,3<<30)
    record,cfg,parts=files()
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(OUT/'依据.json',dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,index=sha(INDEX),policy=POLICY))
    refs={}
    with connect() as db,zipfile.ZipFile(source) as z:
        tags=set(cfg['tags'])
        targets=defaultdict(set)
        db.read_parquet(list(read(Z)['parts']),hive_partitioning=False).create_view('a')
        for cik,acc in db.execute("select cik,possible_id from a where amount is not null group by 1,2").fetchall():
            targets[cik].add(acc)
        sign=hashlib.sha256(json.dumps({c:sorted(v) for c,v in targets.items()},sort_keys=True).encode()).hexdigest()
        check(sign==cfg['signature'] and sorted(targets)==sorted(c for group in cfg['groups'].values() for c in group),'分母')
        counts=Counter()
        for group,file in sorted(parts.items()):
            guard(OUT,3<<30)
            ref=Path(file).parent/'回读.json'
            frozen=read(ref)
            p=OUT/(group+'.json')
            if not p.exists():
                actual=defaultdict(dict)
                cur=db.execute("select cik,taxonomy_ns,tag,unit,position_idx,acc,start_day,end_day,filed_day,form_name,raw_value from read_parquet(?)",[file])
                while batch:=cur.fetchmany(4000):
                    for row in batch:
                        bucket=actual[row[0]]
                        key=row[1:5]
                        check(key not in bucket,'重复定位')
                        bucket[key]=row[5:]
                stat=Counter()
                missing=[];zero=[]
                for cik in cfg['groups'][group]:
                    if cik in record['excluded']:
                        x=record['excluded'][cik]
                        check(cik not in actual and cik not in frozen['members'] and 'cik' not in json.loads(z.read(x['file'])) and
                            sorted(targets[cik])==x['accessions'],'隔离')
                        stat['excluded']+=1
                        continue
                    info,rows=expected(z,cik,targets[cik],tags)
                    check(frozen['members'][cik]==info and actual.pop(cik,{})==rows,'数组差异 '+cik)
                    if info is None:missing.append(cik)
                    elif not rows:zero.append(cik)
                    stat['rows']+=len(rows)
                    stat['members']+=1
                    stat['active']+=info[2] if info else 0
                check(not actual and stat['rows']==frozen['rows'],'额外记录')
                save_new(p,dict(binding=binding,partition=sha(ref),stats=dict(stat),missing=missing,empty=zero))
            v=read(p)
            check(v['binding']==binding and v['partition']==sha(ref),'复核绑定')
            counts.update(v['stats']);counts['missing']+=len(v['missing'])
            refs[str(p)]=sha(p)
            print(group,counts['rows'],flush=True)
        check(counts['rows']==record['totals']['rows']==3942315 and counts['active']==280890 and
          counts['missing']==6 and counts['excluded']==1 and counts['members']==10292,'总数')
    print(save_new(PROOF,dict(program=sha(SCRIPT),source=sha(INDEX),binding=binding,parts=refs,stats=dict(counts),
        plan=sha(PLAN),version=RULE,snapshot=V,eligible=False,corrected=0)))
if __name__=='__main__':
    with external_output_lock(M/'财务期间独立复查.lock'):run()
