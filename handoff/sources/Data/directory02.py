"""One unauthenticated request for Nasdaq's public directory. No credentials, symbols, portfolios, prices, or scheduling."""
from handoff import *
from zoneinfo import ZoneInfo
from urllib.request import Request,build_opener,HTTPRedirectHandler
from urllib.error import HTTPError,URLError
from datetime import timedelta
import re,io,argparse
from collections import Counter
NY=ZoneInfo('America/New_York')
URI='https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt'
class StopRedirect(HTTPRedirectHandler):
    def redirect_request(self,*a,**kw):return None
def parse(raw):
    require(len(raw)<4*1024*1024,'response too large')
    lines=raw.decode('utf-8-sig').splitlines()
    require(len(lines)>2 and lines[0]=='Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares','directory header')
    m=re.fullmatch(r'File Creation Time:\s*(\d{10}:\d\d)\|{7}',lines[-1])
    require(m,'directory footer')
    dt=datetime.strptime(m.group(1),'%m%d%Y%H:%M')
    created=dt.replace(tzinfo=NY)
    require(created.utcoffset()==created.replace(fold=1).utcoffset(),'DST ambiguous')
    keys=set()
    counts=Counter()
    for line in lines[1:-1]:
        cells=line.split('|')
        require(len(cells)==8 and cells[0] and cells[1] and cells[0] not in keys,'duplicate, blank or malformed row')
        symbol,name,category,test,flag,lot,etf,nextshares=cells
        keys.add(symbol)
        require(test in ('N','Y') and etf in ('N','Y') and nextshares in ('N','Y') and category in ('G','Q','S'),'unknown indicator')
        if test=='Y':counts['test']+=1
        elif etf=='Y' or nextshares=='Y':counts['etf_or_nextshares']+=1
        else:counts['other_pending_class_check']+=1
    require(len(keys)==sum(counts.values()),'denominator')
    return dict(created_ny=created.isoformat(),listed_rows=len(keys),flags=dict(counts),proves_ordinary_stock_eligibility=False)
def classify(meta,observed):
    source=datetime.fromisoformat(meta['created_ny'])
    require(observed.tzinfo is not None and source.tzinfo is not None,'time')
    if source>observed:return 'future_directory_clock'
    if source.date()!=observed.astimezone(NY).date():return 'different_session_date'
    return 'same_calendar_date_only'
def fetch():
    storage()
    start=utc()
    audit=dict(requested=start,url=URI,program=digest(DATA/'directory02.py'),credentials=False,query_parameters=False,
        request_body=False,returns_read=False,permission_for_selection=False,requires_further_review=True)
    raw=None
    try:
        request=Request(URI,headers={'Accept':'text/plain','Accept-Encoding':'identity','User-Agent':'PersonalResearchDirectoryCheck/1.0'},method='GET')
        with build_opener(StopRedirect()).open(request,timeout=18) as reply:
            require(reply.geturl()==URI and reply.status==200,'unexpected URL or HTTP status')
            audit['http_status']=reply.status
            raw=reply.read(4*1024*1024)
            audit['received']=utc()
            audit['sha256']=sha(raw)
            audit['response_date']=reply.headers.get('Date')
            audit['last_modified']=reply.headers.get('Last-Modified')
            meta=parse(raw)
            audit['summary']=meta
            audit['state']=classify(meta,datetime.fromisoformat(audit['received']))
            audit['snapshot']=sha(raw)+'.txt'
    except HTTPError as err:
        audit.update(state='unavailable',http_status=err.code)
    except (URLError,TimeoutError,ConnectionError,OSError) as err:
        audit.update(state='network_unavailable',error=type(err).__name__,reason=type(getattr(err,'reason',None)).__name__)
    except (ValueError,UnicodeError) as err:
        audit.update(state='schema_unverified',error=type(err).__name__,reason=str(err)[:90] if type(err)==ValueError else 'encoding')
    audit['completed']=utc()
    base=check_path(DATA/'directory',DATA)
    with locked(MVP,True):
        base.mkdir(exist_ok=True)
        if 'snapshot' in audit:
            target=check_path(base/audit['snapshot'],base)
            if not target.exists():put(target,raw)
            require(digest(target)==audit['sha256'] and parse(target.read_bytes())==audit['summary'],'readback')
        body=encode(audit)
        receipt=base/(sha(body)+'.json')
        put(receipt,body)
        print(receipt.name, audit['state'],audit.get('summary'),audit.get('reason'),audit.get('http_status'))
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--public-directory-once',action='store_true',required=True)
    parser.parse_args()
    fetch()
