"""Reconcile unresolved IDs with original directories, product master and exchange notices."""
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
import csv,re
from study_v31 import study,PINS,pin,read,sha,check,M
from diagnostic_v31 import source
from check_watch_inputs_dec16 import SRC,ROOT
from watch_actions_dec16 import records
from nasdaq_status import locate,parse
from nasdaq_status_check import Grid
from asof_watch_v31 import utc
CLOCK=M/'V3.1研究输入/235558baa33f10f8/出榜时点与实际收件.json'
PRIOR=ROOT/'月末证券与短线端点-6718f9755869d78f.json'
PINS.update({CLOCK:'b3b447d45295e915ea14a079a7354e306f25697a12117984a70266cffa39d4ff',
             PRIOR:'b60e469a8d8f0d7b2c2118c4d333604612bfd37b7f689f78d04d6796be4f09e2'})
DELTA=['a8b0bbd8081ad654f1aa22384549f63163d31e9fd77d2205362f0213838a5fc7',
       'bf542b41b2b9aa5c41927e13ef9cd5309fe97a439369a34bae933bad6aed28b0']


def events():
    found=[]
    for lo,hi in [('2026-11-01','2026-12-11'),('2026-12-12','2026-12-15')]:
        last,k=None,1
        while last is None or k<=last:
            p,url=locate(lo,hi,k)
            meta=p.with_suffix('.json')
            pin(meta,DELTA[k-1] if lo=='2026-12-12' else read(PRIOR)['sources'][str(meta)])
            info=read(meta)
            check(info['url']==url and info['path']==str(p),'exchange')
            pin(p,info['sha256'])
            raw=p.read_text(encoding='utf-8-sig')
            last,rows=parse(raw,lo,hi,k,last)
            grid=Grid()
            grid.feed(raw)
            check(grid.validate(k,last) and grid.data[1:]==[r[2:] for r in rows],'grid')
            found.extend((lo,*r,info['at']) for r in rows)
            k+=1
    check(sum(x[0]=='2026-12-12' for x in found)==58 and
          all(x[3]<=y[3] for x,y in zip(found,found[1:])),'window')
    return found


def issue(name):
    suffix=name.rpartition(' - ')[2].strip().lower().rstrip('.')
    for tag,pattern in [('WARRANT',r'warrants?'),('RIGHT',r'rights?'),('DEBT',r'notes?|debentures?'),
                        ('PREFERRED',r'preferred'),('UNIT',r'units?'),('ADS',r'ads'),('FUND',r'closed end fund')]:
        if re.search(r'\b(?:'+pattern+r')\b',suffix):
            return tag
    return None


def key(name):
    return re.sub('[^a-z0-9]','',name.lower())


def prepare(db):
    q=db.execute
    source(db,CLOCK,'身份待核','missing')
    evidence=events()
    rows=[]
    refs=[]
    previous=read(CLOCK)['pins']
    for line,slot in [('long','long'),('short','pending')]:
        p=SRC/(line+'.json')
        pin(p,previous[str(p)])
        sample=read(p)
        cut=utc(sample['meta']['clock'])
        files={Path(n).name:Path(n) for n in sample['sources']}
        for name in ('tickers.zip','nasdaqlisted.txt'):
            path=files[name]
            pin(path,previous[str(path)])
        items=q('select symbol,security_id,directory_name,decision,review from missing where slot=?',[slot]).fetchall()
        symbols={x[0] for x in items}
        master=defaultdict(list)
        for row in records(files['tickers.zip']):
            if row['ticker'] in symbols and row['table'] in ('stocks','funds'):
                master[row['ticker']].append(row)
        with files['nasdaqlisted.txt'].open(encoding='utf-8-sig') as f:
            directory={r['Symbol']:r['Security Name'] for r in csv.DictReader(f,delimiter='|')}
        for sym,sid,name,decision,before in items:
            check(directory.get(sym,'')==name and bool(name)==(before!='missing_on_exchange'),'directory')
            candidates=master[sym]
            notices=[r for r in evidence if r[4]==sym and r[3]<=str(cut.date()) and utc(r[-1])<=cut]
            refs.extend((slot,*r) for r in notices)
            category=issue(name)
            external=None
            if category:
                reason='PRODUCT_DESCRIPTION'
            elif len(candidates)==1 and candidates[0]['table']=='funds' and candidates[0]['category']=='CEF' and (
                 candidates[0]['exchange']=='NASDAQ' and candidates[0]['isdelisted']=='N'
                 and key(candidates[0]['name'])==key(name.rpartition(' - ')[0])):
                reason='FUND_MASTER_MATCH'
                external=candidates[0]['permaticker']
            elif not name:
                reason='ABSENT_FROM_DIRECTORY'
            else:
                reason='MISSING_STOCK_ID'
            rows.append((slot,sym,sid,name,before,category,external,reason,len(notices),len(candidates),False))
    q("""create temp table reviewed(slot varchar,symbol varchar,original_id varchar,description varchar,
       prior_review varchar,product_hint varchar,fund_reference_only varchar,reason varchar,
       events int,master_hits int,released boolean)""")
    db.executemany('insert into reviewed values (?,?,?,?,?,?,?,?,?,?,?)',sorted(rows))
    q("""create temp table relevant(slot varchar,window_start varchar,page int,line_no int,effective_day varchar,
       symbol varchar,company varchar,event varchar,downgrade varchar,prior_status varchar,
       updated_status varchar,received varchar)""")
    db.executemany('insert into relevant values (?,?,?,?,?,?,?,?,?,?,?,?)',sorted(refs))
    check(q("""select count(*),count(distinct(slot,symbol)),countif(released),
        countif(prior_review='explicit_other_instrument' and product_hint is null),
        countif(prior_review='review_common_first' and product_hint is not null)
        from reviewed""").fetchone()==(1093,1093,0,0,0),'scope')
    counts=[list(x) for x in q("""select slot,reason,count(*),countif(events>0) from reviewed
        group by 1,2 order by 1,2""").fetchall()]
    return dict(columns=['slot','reason','rows','with_events'],counts=counts,events=len(refs),
        public_pages=2,public_delta=58),[('待核产品与证券','reviewed','slot,symbol'),
        ('截止前已收事件','relevant','slot,effective_day,page,line_no')]


if __name__=='__main__':
    study(__file__,'当期证券待核分流','按原始名称后缀和同期基金表分类，不自动删除或赋予证券身份。公告仅在实际收件不晚于对应决策时刻时列为线索。不拼接新旧代码，不把待决时点当成已出榜。',prepare,'07')
