"""Index issuer filings around corporate actions. Matches are leads, never approval."""
from center import O,M,guard,read,write,sha,check,now,external_output_lock
from quality import Q
from normalize import connect
from filing_history import fetch
from datetime import date
from pathlib import Path
from urllib.error import HTTPError,URLError
import zipfile,json,re,sys
archive=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/raw/submissions.zip')
index=Q/'Q09_split_index.json'
def build(ref,review):
    with connect() as d:
        d.execute(f"""attach '{ref['path']}' as src (read_only)""")
        c=d.execute("""select s.ticker,s.date,s.action,s.value,s.extreme_ratio,s.event_count,t.permaticker,t.name,
          regexp_extract(t.secfilings,'CIK=([0-9]+)',1) cik from read_parquet(?) s left join src.candidate.tickers t
          on s.ticker=t.ticker and t."table" in ('stocks','funds') where s.extreme_ratio or s.event_count>0 order by 1,2,3""",[review['file']])
        fields=[r[0] for r in c.description]
        events=[dict(zip(fields,r)) for r in c.fetchall()]
    check(len(events)==review['small_ratio']+review['nearby_actions']-review['both'],'event coverage')
    with zipfile.ZipFile(archive) as z:
        for e in events:
            e.update(filings=[],status='NO_CIK',priority=bool(e['extreme_ratio'] and e['event_count']))
            if not e['cik']:continue
            cik=int(e['cik'])
            key=f'CIK{cik:010d}.json'
            e['status']='NO_INDEX'
            if key not in z.NameToInfo:continue
            obj=json.loads(z.read(key))
            check(int(obj['cik'])==cik,'CIK mismatch')
            e.update(issuer=obj['name'],status='NO_NEARBY_REPORT')
            day=date.fromisoformat(e['date'])
            for a in [obj['filings']['recent']]+[json.loads(z.read(x['name'])) for x in obj['filings']['files'] if x['filingFrom']<=str(day.year+1) and x['filingTo']>=str(day.year-1)]:
                for i,form in enumerate(a['form']):
                    if form not in ('8-K','8-K/A','6-K','6-K/A','10-Q','10-K','20-F','25-NSE','8-A12B'):continue
                    f=a['filingDate'][i]
                    diff=(date.fromisoformat(f)-day).days
                    if not -30<=diff<=120:continue
                    path=str(cik)+'/'+a['accessionNumber'][i].replace('-','')+'/'+a['primaryDocument'][i]
                    e['filings'].append(dict(form=form,date=f,delta=diff,accepted=a['acceptanceDateTime'][i],path=path,items=a['items'][i]))
            if e['filings']:e['status']='INDEX_MATCH'
            e['filings'].sort(key=lambda x:(abs(x['delta'])+(0 if x['form'].startswith(('8-K','6-K')) else 15),x['path']))
    write(index,dict(at=now(),catalog=ref['sha256'],status='PARTIAL',review=review['sha256'],archive=str(archive.resolve()),archive_sha256=sha(archive),events=events))
    check(read(index)['events']==events,'round trip')
def inspect(e):
    matches=[]
    for item in e['filings'][:5]:
        path=item['path']
        if not re.fullmatch(r'\d+/\d{18}/[\w.-]+\.(htm|txt)',path):
            matches.append(dict(path=path,error='UNSUPPORTED_PATH'));continue
        try:rec,body=fetch(path)
        except HTTPError as err:
            if err.code in (403,429):raise
            matches.append(dict(path=path,error=str(err.code)));continue
        except (URLError,TimeoutError) as err:
            matches.append(dict(path=path,error=type(err).__name__));continue
        hits=[dict(offset=m.start(),context=body[max(0,m.start()-100):m.end()+180]) for m in re.finditer(r'reverse (?:stock |share )?split|share consolidation|consolidation of (?:the )?shares|ADS ratio|split.adjusted|cancellation and discharge|reverse combination|1\s*[- ](?:for|to)[- ]\s*\d+',body,re.I)]
        matches.append(dict(path=path,raw=rec,hits=hits[:10],total=len(hits)))
        if len([m for m in matches if m.get('hits')])>=2:break
    return matches
def run():
    ref=read(O/'05_检索与数据接口/候选目录.json')
    review=read(Q/'Q08_reorganization.json')
    check(sha(Path(ref['path']))==ref['sha256']==review['catalog'] and sha(Path(review['file']))==review['sha256'],'input drift')
    if not index.exists():build(ref,review)
    data=read(index)
    check(data['review']==review['sha256'] and data['catalog']==ref['sha256'] and data['archive_sha256']==sha(archive),'index drift')
    events=data['events']
    print(len(events),sum(bool(e['filings']) for e in events),flush=True)
    for e in events:
        if not e['priority']:continue
        key=e['ticker']+'_'+e['date']
        check(re.fullmatch('[A-Z0-9_.-]+',key),'key')
        dst=Q/('Q09_priority_'+key+'.json')
        if not dst.exists():
            docs=inspect(e)
            write(dst,dict(at=now(),catalog=ref['sha256'],index_sha256=sha(index),status='PARTIAL',event=e,docs=docs))
        r=read(dst)
        check(r['event']==e and r['index_sha256']==sha(index),'stale')
        print(key,e['status'],len(r['docs']),sum(bool(x.get('hits')) for x in r['docs']),flush=True)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):run()
