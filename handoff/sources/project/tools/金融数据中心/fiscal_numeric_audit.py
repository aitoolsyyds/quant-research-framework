"""Independently parse the quarterly SEC files using Python CSV and compare ordered Parquet rows."""
import csv
from collections import Counter
from io import TextIOWrapper,StringIO
from pathlib import Path
import argparse
import zipfile
from center import V,M,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import RULE,PLAN,WORK
from security_sources import RAW
from normalize import connect
from fiscal_numeric import OUT as SRC,context,verify_part,POLICY as P

SCRIPT=Path(__file__)
OUT=WORK/'财报金额原表独立回读'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='用标准 CSV 引擎独立读取原 ZIP，逐字段逐行复核定期报表来源。',
 判断规则='按逻辑记录序号从源件抽取同批标签，按实际顺序逐行核对。另查全部申报、整包行数和无对应申报号的行数。允许引号内制表符和转义双引号，不容许失列或溢列。',
 独立验收='Python csv.reader 与 DuckDB 独立解析真实原始字节，验证空季度、引号内制表符与引号、空值、分部和扩展标签。',
 失败恢复='只读取已经原子落盘的分区。中断后核对原包和当前结果哈希，复用签过摘要的分区。')
def tests():
    raw='one\t"hello\t""world"""\t\t1.0000\n'
    check(list(csv.reader(StringIO(raw),dialect='excel-tab',strict=True))==[['one','hello\t"world"','','1.0000']],'quoted TSV')

def saved(d,p,key):
    data=d.execute('select * from read_parquet(?) order by '+key,[str(p)])
    while rows:=data.fetchmany(4096):
        yield from rows

def validate(d,k,item,cfg,proof):
    folder=SRC/k[:-4]
    subjects=set()
    tags=set(cfg['tags'])
    totals=Counter(quarters=1)
    extra=Counter()
    with zipfile.ZipFile(RAW/'fsds'/k) as z:
        with z.open('sub.txt') as raw,TextIOWrapper(raw,encoding='utf-8-sig',newline='') as f:
            reader=csv.DictReader(f,dialect='excel-tab',strict=True)
            names='adsh cik form period fy fp filed accepted nciks aciks prevrpt instance'.split()
            check(reader.fieldnames==item['members']['sub.txt']['fields'],'filing fields')
            expected=saved(d,folder/'filers.parquet','sub_line')
            for pos,row in enumerate(reader,2):
                check(None not in row and None not in row.values() and tuple(row[j] for j in names)+(pos,)==next(expected,None),'filing fields '+k)
                subjects.add(row['adsh'])
                totals['filings']+=1
            check(next(expected,None) is None and len(subjects)==totals['filings'],'filing coverage')
        with z.open('num.txt') as raw,TextIOWrapper(raw,encoding='utf-8-sig',newline='') as f:
            reader=csv.reader(f,dialect='excel-tab',strict=True)
            expected=saved(d,folder/'hits.parquet','num_line')
            check(next(reader)==item['members']['num.txt']['fields'],'fact fields')
            pos=1
            for pos,r in enumerate(reader,2):
                if len(r)!=10:
                    raise ValueError(('width',k,pos))
                if r[0] not in subjects:
                    totals['unlinked']+=1
                if '\t' in r[6]:
                    extra['tab_in_segment']+=1
                if r[1] not in tags:
                    continue
                if tuple(r)+(pos,)!=next(expected,None):
                    raise ValueError(('fact difference',k,pos))
                totals['selected']+=1
                if r[6] or r[7]:
                    totals['context']+=1
                if not r[8]:
                    totals['empty']+=1
                if r[2]==r[0]:
                    totals['extension']+=1
            totals['examined']=pos-1
            check(next(expected,None) is None and totals==Counter(proof['counts']),'coverage '+k)
    return dict(extra),dict(totals)

def run(trial):
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    tests()
    cfg=context()
    binding=sha(SRC/'范围.json')
    check(read(SRC/'范围.json')==cfg,'source drift')
    key=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,original=binding))
    parts={}
    totals,extra=Counter(),Counter()
    with connect() as d:
        for k,item in sorted(cfg['sources'].items()):
            if trial and k not in ('2009q1.zip','2011q2.zip','2025q3.zip'):
                continue
            folder=SRC/k[:-4]
            if not folder.exists():
                continue
            check(sha(RAW/'fsds'/k)==item['sha256'],'original '+k)
            proof=verify_part(folder,k,item,binding)
            old=sha(folder/'回读.json')
            path=OUT/(k[:-4]+'.json')
            if not path.exists():
                detail,tallies=validate(d,k,item,cfg,proof)
                check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'audit drift')
                save_new(path,dict(rule=key,part=old,archive=k,extra=detail,counts=tallies,diff=0,eligible=False))
            actual=read(path)
            check(actual['rule']==key and actual['part']==old and actual['archive']==k and actual['diff']==0 and
                 Counter(actual['counts'])==Counter(proof['counts']),'roundtrip '+k)
            parts[k]=sha(path)
            totals.update(actual['counts'])
            extra.update(actual['extra'])
            if trial or len(parts)%5==0:
                print(k,len(parts),totals['examined'],dict(extra),flush=True)
    if not trial and len(parts)==len(cfg['sources']):
        original=SRC/'金额原件.json'
        check(read(original)['binding']==binding and Counter(read(original)['counts'])==totals and
             all(sha(SRC/k[:-4]/'回读.json')==v for k,v in read(original)['parts'].items()) and set(read(original)['parts'])==set(parts),'all quarters')
        print(save_new(OUT/'独立复核.json',dict(rule=key,parts=parts,counts=dict(totals),extra=dict(extra),
                  source=sha(original),eligible=False)),dict(totals))
    else:
        print('completed',len(parts),'expected',len(cfg['sources']))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--trial',action='store_true')
    with external_output_lock(M/'财报金额回读.lock'):
        run(parser.parse_args().trial)
