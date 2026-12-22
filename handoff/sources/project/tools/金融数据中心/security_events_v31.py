"""Reconcile the pending December 15 signal using contemporaneous primary evidence only."""
import csv
import re
from datetime import datetime
from study_v31 import M,Path,PINS,read,check,study,pin
from center import O
from diagnostic_v31 import source
from receipt_security_v31 import BASE,CATALOG,inspect
from check_watch_inputs_dec16 import SRC,PINS as SCOPE,DAYS
from watch_actions_dec16 import records
from symbol_effective_check import Alert
from review_amounts import clean

REVIEW=M/'V3.1研究输入/ceac57c6e120ad59/当期证券待核分流.json'
SNAP=SRC/'short.json'
PINS.update({REVIEW:'4a88ed596b1c16f1f156605e03fe8d3a844279ced648eb12ef705e558be73bc9',SNAP:SCOPE['short']})
PINS.update({O/k:v for k,v in {
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0001661059/receipt.json": "2dd7dd0a6d14146e2874800cad3e5a280b6daf6ea773a76c0171f2bd3ec35da9",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0001680581/receipt.json": "eee6f3c0ce41e92a8712d32ad348d6094fd3a4f0342454ce2b597cb547f5b8f8",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0001853816/receipt.json": "e14851a396ebfdc0738ad960ef8d10c9428f9a4e1880f9019aa107f563ac53db",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0002026767/receipt.json": "54816bea0d0a0ef980282f6c67ffe23eecbd9255422d2321d9a9bb03300e01db",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0002082119/receipt.json": "7bcc7f3fa5429b19cd2b4e868362de3380bbbc52655a4385e0ee545da2cae19e",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0002088805/receipt.json": "ece37b74522141e9707836577f5666c0a0ecee8b5284ff269b643c4a95569b25",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0002112446/receipt.json": "6580943102663d57430c3d3b021e958792072ad02a4e037e938d30591c740d21",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/CIK0002140859/receipt.json": "ff24d4759b2bd79849b566baaa07eb9b7e290a21400695a5b9357bf133858fbd",
  "01_原始数据源/SEC/公司身份信息/按时点收件/20261216-r1/company_tickers_exchange/receipt.json": "37c3745786745f72a35b017acd296c93bff0b49dc91d92c0316cf2597ed1f46e",
  "01_原始数据源/SEC/原始申报文件/1853816/000149315226055965/form8-k.htm.json": "309c4dfb55ebfccc5c0f4645cff4c5c62c3e84e96c27d406038ffa77f02204dd",
  "01_原始数据源/SEC/原始申报文件/2082119/000114036126048062/ef20087681_8k.htm.json": "d1d2a7f0c859ead8975439fddc100e6ddb5bdfeafd96d8ae403f7487d46235a7",
  "01_原始数据源/交易所官方数据/ECA2026-895.json": "6e806ad3813a8b1453154a960973a91660e7613d2ce2d266280aa9758e93ca17",
  "01_原始数据源/交易所官方数据/ECA2026-917.json": "f5d6983b75c7c33403b44e0b58382f0979366667c443730f185f6a88c830d21b",
  "01_原始数据源/交易所官方数据/ECA2026-931.json": "a00cb98ed6363ef26846f60b7127ebc955bbc633f812304e1bacdefa93675350",
  "01_原始数据源/交易所官方数据/ECA2026-932.json": "2cd8c894d4b637722f16c496bb1efcdd3b78002edeca856f7ff8c8393149025a",
  "01_原始数据源/交易所官方数据/ECA2026-933.json": "b4a44a9f47d5d5103dea4e98e409f2f71f0c5412ce2d4ff2b0b85b236e073db2"
}.items()})
EVENTS=[
 ('IPXG','ELRY',3,895,'BUSINESS_COMBINATION','G2296M103','290165109'),
 ('JATT','TLWR',9,917,'SUSPENSION_EXCHANGE_1_FOR_1','G50765109','874093107'),
 ('ALIS','GVAI',11,931,'CHANGE_CONTROL','G1771C101','G4001H106'),
 ('NXTC','AVRX',14,933,'CHANGE_CONTROL_1_FOR_3_CVR','65343E207','65343E306'),
 ('FULC','SLTE',15,932,'CHANGE_CONTROL_1_FOR_30_DIVIDEND','359616109','83104H103'),
 ('DRMA','',15,0,'SUSPENDED','',''),
 ('KRAQ','NTAQ',16,0,'PROPOSED_SYMBOL_CHANGE','','')]


def prepare(db):
    q=db.execute
    source(db,REVIEW,'待核产品与证券','reviewed')
    source(db,REVIEW,'截止前已收事件','events')
    prior=dict(q("""select symbol,original_id from reviewed where slot='pending'
        and reason in ('ABSENT_FROM_DIRECTORY','MISSING_STOCK_ID')""").fetchall())
    symbols={s for e in EVENTS for s in e[:2] if s}
    check(len(prior)==len(symbols)==13 and symbols==set(prior),'queue')
    doc=read(SNAP)
    dates=DAYS['short']
    cut=datetime.fromisoformat(doc['meta']['clock'])
    check(doc['meta']['signal_days']==dates and all(datetime.fromisoformat(t)<=cut for t in
          doc['meta']['received'].values()),'snapshot')
    raw={Path(k).name:Path(pin(Path(k),v)) for k,v in doc['sources'].items()}
    names={r['ticker']:r for r in records(raw['tickers.zip']) if r['table']=='stocks' and r['ticker'] in symbols}
    directory={s.split('|')[0] for s in raw['nasdaqlisted.txt'].read_text().splitlines()}
    quotes={s:[] for s in symbols}
    for date in dates:
        with raw[date+'.csv'].open(encoding='utf-8-sig') as f:
            for row in csv.DictReader(f):
                s=row['ticker']
                if s in symbols:
                    check(row['date']==date and date not in quotes[s],'quote key')
                    quotes[s].append(date)

    def proof(p,meta):
        check(meta in PINS,'unbound')
        r=read(meta)
        pin(p,r['sha256'])
        received=r.get('received') or r['at']
        check(datetime.fromisoformat(received)<=cut,'late')
        return r['url'],received

    def sec(name):
        p=BASE/'20261216-r1'/name[:-5]/name
        url,stamp=proof(p,p.parent/'receipt.json')
        check(inspect(name,p.read_bytes())>0 and url.endswith('/'+name),'SEC')
        return read(p),stamp

    current,sec_time=sec(CATALOG)
    ids={s:[c for c,_,t,ex in current['data'] if t==s and ex=='Nasdaq'] for s in symbols}
    rows=[]
    for old,new,day,code,kind,c1,c2 in EVENTS:
        effective=f'2026-12-{day:02}'
        cik=int(names[old]['secfilings'].split('CIK=')[1])
        check('SHARADAR:'+names[old]['permaticker']==prior[old] and old not in directory and
              (not new or new in directory and not prior[new] and new not in names),'directory change')
        issuer,stamp=sec(f'CIK{cik:010}.json')
        new_cik=ids[new][0] if new and len(ids[new])==1 else None
        in_submissions=False
        if new_cik:
            after,stamp2=sec(f'CIK{new_cik:010}.json')
            in_submissions=new in after['tickers']
        if code:
            p=O/'01_原始数据源/交易所官方数据'/f'ECA2026-{code}.html'
            url,received=proof(p,p.with_suffix('.json'))
            h=Alert()
            h.feed(p.read_text(encoding='utf-8-sig'))
            body=' '.join(h.words).rsplit('Resources',1)[-1]
            check(url.lower().endswith(f'=eca2026-{code}') and 'closed today' in body and
                  c1 in names[old]['cusips'].split() and c1 in body and c2 in body and
                  'Symbol: '+old+' ' in body and 'Symbol: '+new+' ' in body and
                  re.search(f'Marketplace Effective Date: (?:Monday, )?December {day}, 2026',body),'notice '+old)
            for term in {917:['One (1) Talawar','for each share held'],932:['1 for 30','special cash dividend'],
                         933:['three (3) shares of NXTC','Contingent Value Right']}.get(code,[]):
                check(term in body,'consideration')
        else:
            f=issuer['filings']['recent']
            idx=f['accessionNumber'].index('0001493152-26-055965' if old=='DRMA' else '0001140361-26-048062')
            check(f['form'][idx]=='8-K' and datetime.fromisoformat(f['acceptanceDateTime'][idx].replace('Z','+00:00'))<=cut,'8K')
            p=O/'01_原始数据源/SEC/原始申报文件'/str(cik)/f['accessionNumber'][idx].replace('-','')/f['primaryDocument'][idx]
            url,received=proof(p,p.with_suffix('.htm.json'))
            body=clean(p.read_bytes().decode('utf-8','replace'))
            if old=='DRMA':
                check('suspended at the opening of business on December 15, 2026' in body and
                  q("""select count(*) from events where slot='pending' and symbol='DRMA' and
                    effective_day='2026-12-15' and event='Issue Suspensions'""").fetchall()==[(1,)],'suspension')
            else:
                check('Class A Ordinary Shares is expected to be changed to “NTAQ' in body and
                  'expected to become effective on December 16, 2026' in body,'symbol')
        for symbol in [s for s in (old,new) if s]:
            rows.append([symbol,prior[symbol],old,new,effective,kind,c1,c2,cik,new_cik,in_submissions,
                 ','.join(map(str,ids[symbol])),symbol in directory,quotes[symbol],dates[0] in quotes[symbol],
                 dates[-1] in quotes[symbol],url,received,sec_time,stamp,'C',False])
    q("""create temp table mapped(symbol varchar,original_id varchar,old_symbol varchar,new_symbol varchar,
      effective_day varchar,event_kind varchar,old_cusip varchar,new_cusip varchar,old_cik bigint,
      directory_sec_cik bigint,new_in_sec_submissions boolean,sec_ids varchar,in_exchange_directory boolean,
      quote_days varchar[],start_seen boolean,end_seen boolean,evidence varchar,received varchar,
      sec_time varchar,issuer_received varchar,research_grade varchar,link_prices boolean)""")
    db.executemany('insert into mapped values ('+','.join('?'*22)+')',rows)
    stats=q("""select count(*),count(distinct symbol),count(distinct old_symbol),countif(start_seen),
       countif(end_seen),countif(link_prices),countif(in_exchange_directory and new_in_sec_submissions)
       from mapped""").fetchall()[0]
    check(stats[:6]==(13,13,7,7,1,0),'reconciliation')
    return dict(symbols=13,events=7,combination_pairs=5,suspension=1,proposed_pair=1,
      directory_new=6,new_ticker_in_both_sec_sources=stats[6],quotes=quotes,joined_prices=0,cutoff=cut.isoformat()),[
      ('短线异动与行情日期','mapped','effective_day,symbol')]


if __name__=='__main__':
    study(__file__,'短线代码差异逐项核对','2026-12-15 信号。核对事件、申报主体、行情键与目录。计划改名待实际生效核实，合并不继承价格，停牌保留历史。',prepare,'07')
