"""Read three missing public daily files, one time. No security, account, cookie, key, or study values are sent."""
from issuer_v1.capture import *
from datetime import date
DIR=BASE/'off_exchange'
HIST=ROOT/'金融数据中心/01_原始数据源/其他已授权验证来源'
PREFIX='https://cdn.finra.org/equity/regsho/daily/'
MISSING=('20191129','20191231','20201111')
HEADER='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market'
def validate_file(b,stamp):
    require(re.fullmatch('2019[01][0-9][0-3][0-9]|2020[01][0-9][0-3][0-9]',stamp) and str(date.fromisoformat(stamp))<='2020-11-27','historical day only')
    ls=b.decode('ascii').splitlines()
    require(ls[0]==HEADER and ls[-1].isdigit() and int(ls[-1])==len(ls)-2,'FINRA header or footer')
    contents={}
    for line in ls[1:-1]:
        day,ticker,short,exempt,total,market=line.split('|')
        require(day==stamp and market and ticker and ticker not in contents and all(v.isdigit() for v in [short,exempt,total]),'FINRA field shape')
        require(0<=int(short)<=int(total) and 0<=int(exempt)<=int(total),'FINRA trade count')
        contents[ticker]=dict(line_sha256=sha(line.encode()),positive=int(total)>0)
    return contents
def fetch():
    storage()
    check_path(DIR,BASE)
    DIR.mkdir(exist_ok=True)
    with locked(DIR,True):
        for stamp in MISSING:
            file='CNMSshvol'+stamp+'.txt'
            info=DIR/(stamp+'.json')
            if info.exists():
                print(stamp,'already observed',digest(info))
                continue
            require(not (HIST/file).exists() and not (HIST/file).with_suffix('.json').exists(),'new archive present')
            url=PREFIX+file
            out=dict(url=url,requested=utc(),auth=False,source='FINRA public daily volume file',scope='local corroboration only',
                     program=digest(BASE/'print_days.py'),first_historical_receipt=None,verified=False)
            try:
                rq=Request(url,headers={'User-Agent':'PersonalResearchFileCheck/1.0','Accept-Encoding':'identity'})
                with build_opener(NoRedirect()).open(rq,timeout=14) as r:
                    require(r.status==200 and r.geturl()==url,'response')
                    b=r.read(3*1024*1024)
                    require(5000<len(b)<3*1024*1024,'size')
                    out.update(status=200,at=utc(),server_date=r.headers.get('Date'),sha256=sha(b),bytes=len(b))
                    vals=validate_file(b,stamp)
                    p=DIR/file
                    if not p.exists():put(p,b)
                    require(digest(p)==out['sha256'],'file bytes')
                    out.update(verified=True,lines=len(vals))
            except (HTTPError,URLError,OSError,ValueError,UnicodeError,IndexError) as e:
                out.update(status=getattr(e,'code',None),error=type(e).__name__,failed_at=utc())
            put(info,encode(out))
            print(stamp,out.get('status'),out['verified'],digest(info))
            if out.get('status') in (401,403,429):break
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--public-once',action='store_true',required=True)
    ap.parse_args()
    fetch()
