"""Reconstruct each subject's filing neighborhood from the other EDGAR vintage and raw issuer archives."""
from collections import defaultdict,Counter
from datetime import date
from pathlib import Path
import json,zipfile

from first_price_filings import REPORT, POLICY as BASE
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_times import archive,verify_package
from sec_snapshot import PACKAGE
from symbol_sources import archives
from transfer_opening_check import original

SCRIPT=Path(__file__)
OUT=WORK/'首日主体申报独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'双版回查.json'
POLICY=dict(BASE,目标='独立复原股票主档、申报范围及原始主体对应。两份 SEC 索引同源，不作双份外证。',
    判断规则='从各版证券 ZIP 主档按原字段重查，分别重读两版申报索引全部附册。按日差筛选，再逐证券核对包括空集在内的申报号集合。逐字段保留版本差异。',
    输出='证券主档行号和类别、申报号、原始接收时刻、各版位置、双向缺件与冲突、首日及类股多解。')

def stocks(records):
    info={}
    for name,src in archives('tickers').items():
        f=Path(src['path'])
        check(sha(f)==src['digest'],'主档摘要')
        seen={}
        for line,row in original(f):
            n=row['permaticker']
            if row['table']!='stocks' or n not in records:
                continue
            c=records[n]
            check(n not in seen and row['secfilings'].split('CIK=')[-1]==c['cik']
                and [row['category']]==c['classes'] and row['firstpricedate']==c['first'],'主体映射 '+n)
            seen[n]=[line,row['ticker'],row['name'],row['category'],row['secfilings'],row['firstpricedate']]
        check(seen.keys()==records.keys(),'主档缺行')
        info[name]=dict(source=src,rows=seen)
    return info

def rebuild(f, windows, allowed):
    columns=['form','accessionNumber','filingDate','reportDate','primaryDocument','acceptanceDateTime','items','fileNumber','size']
    found={}
    absent=[]
    links={n:[] for rows in windows.values() for n,d in rows}
    with zipfile.ZipFile(f) as z:
        for cik,pairs in windows.items():
            member='CIK'+cik+'.json'
            if member not in z.NameToInfo:
                absent.append(member)
                continue
            main=json.loads(z.read(member))
            check(int(main['cik'])==int(cik),'主体')
            names=[member]+[k['name'] for k in main['filings']['files']]
            for name in names:
                if name not in z.NameToInfo:
                    absent.append(name)
                    continue
                rows=main['filings']['recent'] if name==member else json.loads(z.read(name))
                stream=zip(*(rows[k] for k in columns),strict=True)
                for i,values in enumerate(stream):
                    if values[0] not in allowed:
                        continue
                    t=date.fromisoformat(values[2])
                    ids=[n for n,d in pairs if -30<=(t-d).days<=14]
                    if ids:
                        key=cik+'-'+values[1]
                        check(key not in found,'申报复用')
                        found[key]=dict(cik=cik,member=name,ordinal=i,**dict(zip(columns,values)))
                        for n in ids:
                            links[n].append(key)
    return found,links,absent

def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='75ddba423a77f11818bf936de786ad2bc7d810f876b12a219fcf60699b682e45','版本')
    src=read(REPORT)
    records={str(c['id']):c for c in src['records']}
    master=stocks(records)
    windows=defaultdict(list)
    for n,c in records.items():
        cik=master['snapshot']['rows'][n][4].split('CIK=')[-1]
        windows[cik].append((n,date.fromisoformat(c['day'])))
    check(sha(PACKAGE)==src['archive'] and len(windows)==1622,'主体集合')
    allowed=set(src['forms'])
    new,links,missing=rebuild(PACKAGE,windows,allowed)
    check(not missing and new==src['tasks'] and all(sorted(links[n])==c['files'] for n,c in records.items()),'完整重演')
    old_ref=verify_package()
    old,old_links,no_index=rebuild(archive,windows,allowed)
    changes={}
    for key in sorted(old.keys()|new.keys()):
        if key not in old or key not in new:
            changes[key]=dict(old=old.get(key),new=new.get(key))
        else:
            diff={k:[v,new[key][k]] for k,v in old[key].items() if k not in ('member','ordinal') and v!=new[key][k]}
            if diff:
                changes[key]=diff
    stats=dict(records=len(records),ciks=len(windows),current=len(new),prior=len(old),old_only=len(old.keys()-new.keys()),
        new_only=len(new.keys()-old.keys()),differences=len(changes),empty=sum(not v for v in links.values()),
        changed_windows=sum(set(v)!=set(old_links[n]) for n,v in links.items()),missing_members=len(no_index),
        multi_security=sum(len(rows)>1 for rows in windows.values()),touched=sum(bool(changes.keys()&set(v)) for v in links.values()))
    OUT.mkdir(exist_ok=True,parents=True)
    info=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(REPORT),prior=old_ref,policy=POLICY,
              stats=stats,masters=master,prior_positions={k:[v['member'],v['ordinal']] for k,v in old.items()},
              absent=no_index,changes=changes,eligible=False,corrected=0)
    print(PROOF,save_new(PROOF,info),stats,Counter(k for v in changes.values() for k in v),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'首日主体申报独立核对.lock'):
        run()
