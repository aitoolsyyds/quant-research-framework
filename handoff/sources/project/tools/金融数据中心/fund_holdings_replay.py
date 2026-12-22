"""Rebuild the SEC lookup from original directories and verify every vendor quarter."""
from collections import defaultdict,Counter
from pathlib import Path
from zipfile import ZipFile
import csv,io,re
from xml.etree import ElementTree as ET
from center import M,guard,check,sha,read,external_output_lock,V
from evidence import save_new,acquisition
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect
from holding_precision import OUT as PREC,raw,TYPES
from fund_series_sources import discover,RAW
from fund_holdings import OUT as LINK,REPORT,BATCH,inputs,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'持仓基金原包复算'/sha(SCRIPT)[:16]/LINK.parent.name
RESULT=OUT/'全期复核.json'
RULES=dict(BASE,目标='使用日期与系列份额原件复算季度关联，逐项验证所有 D011 原包及 D010 持仓人数。',
 输入='D002 和 D011 ZIP、D010 先前全量原包勾稽、年度原件与最近年度身份观察。')
def snapshot(y):
    refs={}
    for i,(_,item) in enumerate(((e,n) for e,n in ET.iterparse(RAW/(y+'.xml')) if n.tag=='company'),1):
        fields={c.tag:(c.text or '').strip() for c in item}
        if y=='2023':
            sid=fields['series_name'];cl=fields['class_name'];ticker=fields['address_1']
        else:
            sid=fields.get('series_id');cl=fields.get('class_id');ticker=fields.get('class_ticker','')
        if cl and re.fullmatch('C[0-9]{9}',cl):
            check(cl not in refs,'年度 XML 重码')
            refs[cl]=(i,fields['cik'].zfill(10),sid,ticker)
        item.clear()
    index=defaultdict(list)
    with (RAW/(y+'.csv')).open(encoding='utf-8-sig',newline='') as stream:
        for i,row in enumerate(csv.reader(stream,strict=True),1):
            cik,sid,cl,ticker=[row[j].strip() for j in (1,4,6,8)]
            if not cik.isdecimal() or not re.fullmatch('C[0-9]{9}',cl):continue
            if not re.fullmatch('[A-Z][A-Z0-9]{0,9}',ticker) or ticker in ('NULL','NONE'):continue
            ji=refs.get(cl)
            if ji is None:
                check(y=='2025' and 24900<=i<=40823,'独立缺侧')
                mode='CSV_ONLY'
            else:
                check(ji[1:]==(cik.zfill(10),sid,ticker),'年度对应')
                mode='LAYOUT_VERIFIED' if y=='2023' else 'BOTH_FORMATS'
            index[ticker].append((mode,cik.zfill(10),sid,cl,i,ji[0] if ji else None))
    return index

def at(entries):
    if len(entries)==1:return entries[0]
    return ('AMBIGUOUS' if entries else 'ABSENT',None,None,None,None,None)

def dates(day,editions):
    return max((e for e in editions if e<day),default=None),min((e for e in editions if e>=day),default=None)

def run():
    guard(OUT,5<<30)
    opts=inputs()
    report=read(REPORT)
    check(sha(REPORT)=='a84c2b6df6118a3a3dd2afacf0de861369d43eef1b0fba1de0f2bc259285d18b' and
        report['binding']==sha(LINK/'规则.json') and read(LINK/'规则.json')==opts and
        all(sha(BATCH/n)==h for n,h in report['files'].items()),'关联')
    earlier=PREC/'原包回读.json'
    check(sha(earlier)=='d85467495350d378fec9c334647e800e7d5c7d51b21e249976c65f1e8dbc3e27'
       and read(earlier)['policy']==sha(PREC/'范围.json'),'原始分季对照')
    obj=read(SNAP);meta=acquisition()['tables']
    hashes={t:sha(Path(obj[t]['path'])) for t in ('tickers','holdings_ticker','holdings')}
    check(all(hashes[t]==meta[t]['sha256'] for t in hashes) and
          all(read(PREC/'范围.json')['files'][t]==hashes[t] for t in ('holdings','holdings_ticker')),'原包')
    with ZipFile(obj['tickers']['path']) as z,z.open('tickers.csv') as source:
        reader=csv.DictReader(io.TextIOWrapper(source,encoding='utf-8-sig',newline=''),strict=True)
        master={r['ticker'] for r in reader if r['table']!='holdings_investor'}
    by=defaultdict(list)
    for file,job in discover().items():
        if job['day']:by[file[:4]].append(job['day'])
    editions={max(ds):y for y,ds in by.items() if len(ds)==2}
    check(len(editions)==14 and dates('2021-07-21',editions)==('2020-07-13','2021-07-21') and
      dates('2013-06-14',editions)==(None,'2013-06-14') and dates('2026-09-30',editions)==('2026-06-01',None),'同日及越界')
    cache={};seen=Counter();modes=Counter();codes=defaultdict(set);periods={}
    with connect() as db:
        for name in ('current_rows','retrospective','observations'):
            db.read_parquet(str(BATCH/(name+'.parquet'))).create_view(name)
        q=db.execute
        for day,rows,cols in raw('holdings_ticker',obj['holdings_ticker']):
            art=PREC/(day+'.json')
            check(day not in periods and read(earlier)['dates'][day]==sha(art),'原包季度绑定')
            prior,after=dates(day,editions)
            for key in list(cache):
                if key not in (prior,after):del cache[key]
            for key in (prior,after):
                if not key or key in cache:continue
                m=cache[key]=snapshot(editions[key])
                matched=q('select * from observations where observed=?',[key]).fetchall()
                check(sum(map(len,m.values()))==len(matched),'年度记录数')
                lookup={(r[1],r[2]):r for r in matched}
                for ticker,arr in m.items():
                    for label,cik,sid,cl,i,j in arr:
                        y=editions[key]
                        check(lookup.pop((y,i))==(key,y,i,cik,sid,cl,ticker,j,label),'原始序号及标识')
                check(not lookup,'年度多余')
            current={(t,kind):v for _,t,kind,*v in q('select * from current_rows where date=?',[day]).fetchall()}
            later={t:v for _,t,*v in q('select * from retrospective where date=?',[day]).fetchall()}
            counts=Counter()
            for row in rows:
                r=dict(zip(cols,row,strict=True));t=r['ticker']
                values=cache[prior].get(t,[])
                following=cache[after].get(t,[]) if after else []
                mode,cik,sid,cl,i,j=at(values)
                fmode,fcik,fsid,fcl,_,_=at(following)
                missing=t not in master
                tag='NO_LATER_EDITION' if not after else 'AMBIGUOUS' if max(len(values),len(following))>1 else (
                     'ABSENT_BOTH' if not values and not following else 'PRIOR_ONLY' if not following else
                     'LATER_ONLY' if not values else 'SAME_IDS' if (cik,sid,cl)==(fcik,fsid,fcl) else 'CHANGED_IDS')
                check(later.pop(t)==[after,fmode if following else None,fcik,fsid,fcl,tag],'事后复查 '+t)
                counts['summary']+=1
                if missing:counts['summary_orphans']+=1
                for kind in TYPES:
                    n=int(r[kind.lower()+'holders'])
                    if not n:continue
                    check(current.pop((t,kind))==[n,missing,prior,mode,len(values),cik,sid,cl,i,j],day+' '+t)
                    counts['detail']+=n
                    counts['groups']+=1
                    if missing:
                        counts['detail_orphans']+=n
                        if mode in ('BOTH_FORMATS','LAYOUT_VERIFIED'):
                            modes['links_'+kind]+=n
                            codes[kind].add(t)
                            if kind=='FND':modes['follow_'+tag]+=n
                        elif kind=='FND':modes['rest_'+mode]+=n
            check(not current and not later and counts['detail']==read(art)['rows'],'遗漏或额外键')
            periods[day]=dict(counts);seen.update(counts)
            if len(periods)%10==0:print(len(periods),seen,flush=True)
        check(q('select count(*) from current_rows').fetchone()[0]==seen['groups'],'超出范围')
    check(periods.keys()==read(earlier)['dates'].keys() and seen==dict(summary=684144,detail=83903949,
        groups=1238684,summary_orphans=157906,detail_orphans=451230),'分母')
    for r in report['stats']['focus']:
        k=r['securitytype']
        check(r['matched']==modes['links_'+k] and len(codes[k])==r['identified'],'复核类别')
    for r in report['stats']['adjacent']:
        check(modes['follow_'+r['comparison']]==r['holdings'],'对照')
    OUT.mkdir(parents=True,exist_ok=True)
    result=dict(script=sha(SCRIPT),source=sha(REPORT),plan=sha(PLAN),version=RULE,snapshot=V,rule=RULES,
           inputs=hashes,quarters=periods,earlier=sha(earlier),counts=dict(seen),orphan_clues=dict(modes),
           symbols={k:len(v) for k,v in codes.items()},eligible=False,corrected=0)
    print(RESULT,save_new(RESULT,result),modes)
if __name__=='__main__':
    with external_output_lock(M/'持仓基金原包回读.lock'):run()
