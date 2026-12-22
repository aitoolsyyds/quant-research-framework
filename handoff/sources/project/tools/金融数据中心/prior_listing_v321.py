"""Verify the issuer history before isolating an exchange conflict, without opening outcome data."""
from event_primary_v321 import BASE,QUEUE,PROOF as ORIGINAL,verify_doc,RAW,fetch,filings,verify,PACKAGE,ZipFile
from pathlib import Path
from center import M,guard,sha,check,read,external_output_lock
from trial_v32 import task_check,bind
from evidence import save_new
from normalize import connect
from label_evidence_v32 import TICK,EVENTS
from terminal_clauses_v32 import compact,clean
import argparse,time,re
CODE=Path(__file__).resolve()
OUT=BASE/('前序挂牌-'+sha(CODE)[:12])
PROOF=OUT/'原始证据.json'
def run(online):
    task_check()
    pins={}
    bind(ORIGINAL,'a26581378b8103b27f5a5f21e8a9d593619095153ef149d7f26dd981ddb2c161',pins)
    bind(QUEUE,read(ORIGINAL)['plan'],pins)
    target=read(QUEUE)['scope']['INOW']
    cik=target['cik']
    check((target['sid'],cik,target['day'],target['references'])==(120563,'0000879684','2015-12-18',0),'identity')
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','bulk')
    with ZipFile(PACKAGE) as z:forms=list(filings(z,cik,''))
    lookup={a:(form,day,ts,doc) for a,form,it,day,period,ts,doc,num in forms}
    later=sorted([list(x) for x in forms if '2006-02-10'<x[3]<='2015-12-18'])
    check(not any(x[1].startswith(('8-A','10-12','10-K','10-Q','S-1','8-K')) for x in later),'new filing')
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True)
    refs={}
    def get(a,doc=None):
        form,day,ts,primary=lookup[a]
        if not doc:doc=primary
        else:check(a=='0001104659-06-007919' and doc=='a06-4842_2ex99d1.htm' and primary=='a06-4842_28k.htm','exhibit')
        check(re.fullmatch(r'[\w.-]+\.htm',doc),'file')
        rel=str(int(cik))+'/'+a.replace('-','')+'/'+doc
        f=RAW/rel
        if not f.exists() and online:
            guard(f,4<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.htm.json').exists(),'partial')
            time.sleep(.65)
            fetch(rel)
        refs[doc]=dict(form=form,accepted=ts,filed=day,accession=a,rel=rel,**verify_doc(rel))
        return compact(clean(f.read_text(errors='replace'))).lower()
    dec=get('0001104659-05-061400')
    save_new(OUT/'补件异常.json',dict(attempts=2,issuer=cik,form='a06-4842_28k.htm',error='HTTP 502',status='主件未归档。另以已核实的 SEC 同申报号附件及申报目录核验，不能据此声称已取主件。'))
    otc=get('0001104659-06-007919','a06-4842_2ex99d1.htm')
    get('0001104659-06-007910')
    check(all(x in dec for x in ('infonow corporation','december 20, 2005','determined to delist','opening of business','does not intend to appeal')),'delist')
    check(all(x in otc for x in ('infonow corporation','pink sheets','inow.pk','form 15')),'venue')
    with connect() as db:
        for p,view,digest in [(TICK,'ids','0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8'),(EVENTS,'events','d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254')]:
            bind(p,digest,pins)
            db.read_parquet([bind(Path(k),v,pins) for k,v in read(p)['files'].items()],hive_partitioning=False).create_view(view)
        row,=db.execute("""select ticker,name,exchange,firstpricedate,lastpricedate,secfilings from ids where "table"='stocks' and permaticker::int=120563""").fetchall()
        check(row[0:3]==('INOW','INFONOW CORP','NASDAQ') and row[-1].endswith(cik),'identifier')
        events=db.execute("""select date::varchar,action,ticker,contraticker,contraname from events where (ticker='INOW' or contraticker='INOW') and date<='2015-12-18' order by 1,2""").fetchall()
        check(not any(d>='2005-12-20' and k in ('listed','exchangeto','exchangefrom','tickerchangeto','tickerchangefrom') for d,k,*_ in events),'venue review')
    print(save_new(PROOF,dict(code=sha(CODE),pins=pins,issuer=target,master=list(row),events=list(map(list,events)),forms=refs,later=later,
      scope='交易所身份冲突。2005年12月20日开盘摘牌决定，2006年2月场外报价和停止定期申报。现有档案未证明重返 Nasdaq，不能凭当前目录把其延长到2015年。保留原行情及应有行，隔离评分。',formal=False,returns_read=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'):run(ap.parse_args().fetch)
