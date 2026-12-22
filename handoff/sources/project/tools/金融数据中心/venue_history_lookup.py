"""Exact historical venue diagnostics. No official release or training output."""
from research_sibling_lookup import load,connect,check,V
from venue_header_impact import (ANCHOR,ANCHOR_HASH,VCHECK,CHECK_HASH,VTIME,VH,REVIEW,AUDIT,HREC,HEADER_HASH,REPORT as HIT)
from datetime import date
import json,re,sys
HIT_HASH='a19c240f74e327e99e5b8249092ea9629cc9ec4a326c716601226a9087a3d098'
from venue_market_check import REPORT as MARKET,SHOW,SHOW_HASH
MARKET_HASH='baaeb7b6114dc72fc39267553ce3121000a343012638e34e731fd53570000b10'
from venue_exit_check import REPORT as EXIT
EXIT_HASH='e276327aecfe1c1aa11b26dfac14d528f663fd2ec696587346f2423027b04419'
PINS={EXIT:EXIT_HASH,MARKET:MARKET_HASH,SHOW:SHOW_HASH,ANCHOR:ANCHOR_HASH, VCHECK:CHECK_HASH, VTIME:VH, REVIEW:AUDIT, HREC:HEADER_HASH, HIT:HIT_HASH}
def rows(db,stmt,args):
    c=db.execute(stmt,args)
    fields=[k[0] for k in c.description]
    return [dict(zip(fields,v)) for v in c.fetchall()]
def venue(snapshot,security_id,day,frequency):
    check(snapshot==V and re.fullmatch('SHARADAR:[1-9][0-9]*',security_id) and
          date.fromisoformat(day).isoformat()==day and frequency in ('day','month'),'键或版本')
    with connect() as db:
        db.execute("set timezone='UTC'")
        key=[int(security_id.split(':')[1]),day,frequency=='month']
        for f,k,t in [(ANCHOR,'观察定位','a'),(ANCHOR,'申报交易线索','s'),(VCHECK,'相邻受理','r'),
          (HIT,'受理传导','h'),(MARKET,'交叉验收','m'),(MARKET,'观察位置','i'),(SHOW,'同码对照','c'),
          (EXIT,'批准函复核','cert'),(EXIT,'末端冲突','tail_risk')]:
            load(db,f,PINS[f],k,t)
        record=rows(db,"""select a.*,r.dt as filing_day,r.stamp0 accepted_at,r.tail_only
            from a left join r using(ref,id) where id=? and d=? and monthly=?""",key)
        ret=dict(snapshot=snapshot,security_id=security_id,day=day,frequency=frequency,eligible=False,
                 public_known_at=None,vendor_at=None,review_only=True,applied=0,
                 receipt={str(f):v for f,v in PINS.items()})
        if not record:return dict(ret,state='NOT_IN_REVIEW_SCOPE')
        a,=record
        papers=[]
        if a['ref'] is not None:
            papers=rows(db,"""select s.sym,s.company,s.adsh,s.anchor,s.title0,s.venue0,s.kind0,s.stamp0
                from s join r using(id,lo0,stamp0) where r.id=? and r.ref=? and s.timing='MATCH'
                order by s.adsh,s.anchor""",[key[0],a['ref']])
            check(papers and all(x['stamp0']==a['accepted_at'] for x in papers),'登记位置')
        market=rows(db,"""select m.adsh,m.anchor,m.sym,m.title0,m.venue0,m.route0,m.class0,m.legacy,
            m.path0,m.n_rows,m.n_match,i.tag_count from i join m using(id,ref,class0)
            where i.id=? and i.d=? and i.monthly=? order by m.adsh,m.anchor""",key)
        for r in market:
            check(r['tag_count']==len(market) and any(
                (x['adsh'],x['anchor'])==(r['adsh'],r['anchor']) for x in papers),'核验与登记不一致')
            r['display']=rows(db,"""select line0,sym,title,market,venue,same_title,limited_title
                from c where adsh=? and anchor=? order by line0,title""",[r['adsh'],r['anchor']])
            check(len(r['display'])==r['n_rows'],'同码对照')
            r['certificates']=rows(db,"""select agency,registrant,listed,accessionNumber,filingDate,added0,evidence0
                from cert where adsh=? and anchor=? and agency is not null""",[r['adsh'],r['anchor']])
        tail=rows(db,"""select ticker,dt,confirmed,line0,prior_line,adjustment,issue,risk,adsh,
            issuer_stamp,removal,form25_stamp,issuer_later,exchange_later,eligible
            from tail_risk where id=? and d=? and monthly=?""",key)
        check(len(tail)<=1 and all(x['dt']==a['asof_day'] and not x['eligible'] for x in tail),'末端定位')
        corrections=rows(db,"""select adsh,anchor,id_state,earlier_before,later_before,confirmed_before,
            corrected_acceptance,cutoff,status0,needs_recheck from h where id=? and d=? and monthly=?
            order by adsh,anchor""",key)
        return dict(ret,state=a['rel'],outside_old_pool=a['outside0'],decision_day=a['asof_day'],
          prior_consistent_index=papers,retrospective=dict(market_review=market,terminal_price_review=tail,classification=a['kind'],terminal_only=a['tail_only'],
             adjustment=a['adjustment'],urgent_market_event=a['urgent'],disputed=a['disputed'],
             later_count=a['late_n'],crossing=corrections))
def test():
    def get(i,d,f='day'):
        v=venue(V,'SHARADAR:'+str(i),d,f)
        check(not v['eligible'] and v['public_known_at'] is None and v['vendor_at'] is None,'限制')
        return v
    a=get(199991,'2019-07-31','month')
    b=get(199991,'2019-07-31')
    check(a['state']=='NO_PRIOR' and not a['prior_consistent_index'] and a['retrospective']['later_count'],'盘后')
    check(b['state']=='EARLIER_ONLY' and b['decision_day']=='2019-08-01' and
          b['prior_consistent_index'][0]['adsh']=='0000002488-19-000104','跨日')
    check(get(197193,'2020-02-28','month')['retrospective']['terminal_only'],'末次转场')
    check(get(124699,'2020-10-30','month')['retrospective']['crossing'],'跨界')
    check(get(637258,'2023-07-31','month')['outside_old_pool'],'池外')
    check(get(199991,'2019-08-03')['state']=='NOT_IN_REVIEW_SCOPE','周末')
    check(not a['retrospective']['market_review'] and not b['retrospective']['market_review'],'无关记录')
    for i,d,kind,n in [(195760,'2022-03-02','NO_VISIBLE_ROW',1),(196724,'2019-08-05','MULTI_MARKET',1),
        (198508,'2019-10-23','DISTINCT_DEBT',3),(197328,'2019-08-08','OTHER_VISIBLE',1),
        (193197,'2019-07-31','EXISTING_ADJUSTMENT',1),(633449,'2020-08-14','DISPLAY_MISMATCH',1),
        (197951,'2023-04-25','HIDDEN_MISMATCH',1),(193695,'2025-04-04','TITLE_SHORT',1)]:
        v=get(i,d);records=v['retrospective']['market_review']
        check(len(records)==n and all(z['class0']==kind for z in records),'判别 '+kind)
        if i==197951:check(records[0]['legacy']=='NO_ROW' and records[0]['n_match']==1,'引号')
        if i==198508:check(all(x['n_rows']>x['n_match']>0 for x in records),'普通股债券')
        if i==633449:check(v['retrospective']['adjustment'],'单位保留')
    for i,d,risk in [(633591,'2024-08-16','E'),(636689,'2023-05-12','D'),(634673,'2024-02-23',None)]:
        v=get(i,d);rec,=v['retrospective']['terminal_price_review']
        check(rec['risk']==risk and rec['adjustment']==(risk is None),'末端分级')
        if risk:
            check(rec['issuer_later'] and rec['exchange_later'] and
                  all(x['adsh']!=rec['adsh'] for x in v['prior_consistent_index']),'事后')
    check(not get(633591,'2024-08-15')['retrospective']['terminal_price_review'],'前日未外推')
    rec,=get(193695,'2025-04-04')['retrospective']['market_review']
    check(rec['certificates'][0]['added0']=='2025-03-04','实际新增')
    return 19

if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:print(json.dumps(venue(*sys.argv[1:]),default=str,ensure_ascii=False))
