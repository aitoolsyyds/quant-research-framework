"""One-off public issuer evidence collection, without auth, APIs, redirections or retries."""
from handoff import *
from urllib.request import Request,build_opener,HTTPRedirectHandler
from urllib.error import HTTPError,URLError
from html import unescape
import re, argparse
BASE=DATA/'issuer_v1'
URLS={'apple':'https://investor.apple.com/dividend-history/default.aspx',
 'ms20190918':'https://news.microsoft.com/source/2019/09/18/microsoft-announces-quarterly-dividend-increase-and-new-share-repurchase-program/',
 'ms20191204':'https://news.microsoft.com/source/2019/12/04/microsoft-announces-quarterly-dividend-11/',
 'ms20200309':'https://news.microsoft.com/source/2020/03/09/microsoft-announces-quarterly-dividend-12/',
 'ms20200617':'https://news.microsoft.com/source/2020/06/17/microsoft-announces-quarterly-dividend-13/',
 'ms20200915':'https://news.microsoft.com/source/2020/09/15/microsoft-announces-quarterly-dividend-increase-3/'}
class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
def text(raw):
    s=raw.decode('utf-8-sig','replace')
    s=re.sub(r'(?is)<(script|style|noscript)\b[^>]*>.*?</\1\s*>',' ',s)
    return ' '.join(unescape(re.sub(r'<[^>]*>',' ',s)).split())
def pull():
    storage()
    check_path(BASE,DATA)
    folder=check_path(BASE/'raw',BASE)
    folder.mkdir(exist_ok=True)
    receipt=BASE/'public-receipt.json'
    with locked(BASE,True):
        if receipt.exists():
            print('reusing existing observation',digest(receipt))
            return
        log={}
        for name,url in URLS.items():
            file=folder/(name+'.json')
            if file.exists():
                log[name]=digest(file)
                continue
            note=dict(source=url,checked_by=digest(BASE/'capture.py'),requested=utc(),auth=False,proposal='public issuer date and unit cross-check only',
                historical_first_public_at=None,first_historical_receipt=None,financial_returns_read=False)
            try:
                req=Request(url,headers={'User-Agent':'PersonalResearchIssuerCheck/1.0','Accept-Encoding':'identity','Accept':'text/html'})
                with build_opener(NoRedirect()).open(req,timeout=12) as resp:
                    require(resp.status==200 and resp.geturl()==url and resp.headers.get_content_type()=='text/html','unexpected document')
                    raw=resp.read(4*1024*1024)
                    require(len(raw)<4*1024*1024,'document size')
                    note.update(code=200,received=utc(),server_time=resp.headers.get('Date'),size=len(raw),raw_sha256=sha(raw))
                    path=check_path(folder/(sha(raw)+'.bin'),folder)
                    if not path.exists():put(path,raw)
                    require(digest(path)==sha(raw),'source bytes')
                    body=text(raw)
                    note['matched']=all(v in body for v in (['October 29, 2020','November 12, 2020','July 30, 2020'] if name=='apple' else ['ex-dividend date','Microsoft','share']))
            except (HTTPError,URLError,OSError,ValueError) as e:
                note.update(failed_at=utc(),error=type(e).__name__,code=getattr(e,'code',None),matched=False)
            put(file,encode(note))
            log[name]=digest(file)
            print(name,note['code'],note['matched'],note.get('size'))
            if note.get('code')==429:break
        put(receipt,encode(dict(program=digest(BASE/'capture.py'),records=log,complete_set=set(log)==set(URLS),scheduled=False)))
        print('receipt',digest(receipt))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--once',action='store_true',required=True)
    p.parse_args()
    pull()
