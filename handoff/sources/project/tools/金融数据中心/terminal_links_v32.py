"""Retrospective event index for frozen V3.2 windows. Never computes or grants returns."""
from pathlib import Path
from collections import defaultdict
from datetime import date
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from center import guard,write,external_output_lock
from trial_v32 import task_check,record,TASK,csvfile
from research_gp_packages import persist
from settlement_index_check import PACKAGE,BRANCH,verify,review_xml,filings
from sec_snapshot import RECEIPT
from terminal_payment_review import read_instrument
from settlement_terms import validate
from settlement_reports_check import PROOF as OC
import label_evidence_v32 as a
from review_label_seats_v32 import REPORT as PREV,VERIFIED,FROM
from settlement_index import REPORT as SET,EVENTS as SEC,REM
from settlement_index_check import PROOF as SP
from settlement_terms import REVIEW as TERMS
from settlement_reports import RESULT as OTC
from label_evidence_v32 import CASE,TICK,EVENTS
from normalize import connect
from center import M,read,sha,check

SCRIPT=Path(__file__).resolve()
OUT=PREV.parent/('终止事件-'+sha(SCRIPT)[:12])
REPORT=OUT/'终止事件证据.json'
BOUND={PREV:'e989dac75a0900be74d64c4e5afe282fbe02b63b56f866cbd2d04ac82a13304a',
       VERIFIED:'7ed54e4d5e0ed9f3f7e0c404bb346c3b088ec291dc7a8ab6ff273ee09262f8ad',
       SET:'83f1df1968512356339ec5e08460201952df513de64b14ff90ac583b3170be70',
       SP:'2c16375a08c8056531028a26634e09f6707291815b829a50fb78438abf56312f',
       TERMS:'c6af3c6204c7628218b60d3d1351a65a6aaf265e4e4bfdd38a77885e204f881b',
       OTC:'7b10e7d14f0510e7b3fd11fab3de61fe2b2a3a7e3f656e519956caf386e0dbea',
       OC:'c055f42becb0717ec36d533f09982f552b7bb35563dbe47115961e43381f45f2',
       RECEIPT:'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0'}
def setup(db):
    pins={}
    def bind(p,h):return a.pin(pins,p,h)
    for p,h in BOUND.items():bind(p,h)
    for p in [CASE,TICK,EVENTS,a.PROTOCOL]:bind(p,a.PINS[p])
    check(not read(a.PROTOCOL)['authority_to_open'] and not read(PREV)['returns_read'],'scope')
    f=CASE.parent/'逐股缺口.parquet'
    db.read_parquet(bind(f,read(CASE)['files'][f.name])).create_view('gaps')
    for p,alias in [(TICK,'master'),(EVENTS,'acts')]:
        db.read_parquet([bind(k,h) for k,h in read(p)['files'].items()],hive_partitioning=False).create_view(alias)
    files=[]
    for y,v in read(VERIFIED)['parts'].items():
        p=FROM/y/'核对.json'
        bind(p,v)
        files.append(bind(p.parent/'前20核对.parquet',read(p)['files']['前20核对.parquet']))
    db.read_parquet(files).create_view('top0')
    q=db.execute
    q("""create temp table affected as select g.*,t.pos,t.branch,t.n_end_event
      from gaps g left join top0 t using(sid,freq,signal_day,horizon,entry_key,exit_key)
      where g.exit_key='ABSENT'""")
    q("""create temp table ids as select permaticker::bigint sid,ticker,regexp_extract(secfilings,'CIK=([0-9]+)',1) cik,
        lastpricedate::date last_d,category from master where "table"='stocks'""")
    q("""create temp table targets as select i.*,g.n,g.seats,g.priority from ids i join (
       select sid,ticker,last_d,count(*) n0,count(distinct (signal_day,horizon,freq)) n,count(pos) seats,
       count(*) filter(where entry_key='ONE_KEY' and n_end_event>0) priority
       from affected group by all) g using(sid,ticker,last_d)""")
    return pins

def table(db,name,fields,rows):
    db.execute('create temp table '+name+'('+fields+')')
    if rows:
        db.execute(f"insert into {name} select "+','.join(['unnest(?)']*len(rows[0])),[list(c) for c in zip(*rows,strict=True)])

def sec_index(db,pins):
    q=db.execute
    check(q("""select count(*),count(distinct sid),sum(n),sum(seats),sum(priority),countif(priority>0),
       countif(length(cik)<>10),countif(seats>0) from targets""").fetchall()==[(2482,2482,137934,4670,3982,434,0,450)],'targets')
    check(q("""select count(*) from affected where last_d>=stop_d or last_d<signal_day or
       ((entry_key='ONE_KEY')<>(last_d>=start_d)) or
       (pos is not null and ((last_d>start_d)<>(n_end_event>0)))""").fetchall()==[(0,)],'entry and exit dates')
    q("""create temp table events as select t.sid,t.ticker,t.last_d,a.date::date event_day,a.action,a.contraticker,
          nullif(trim(a.value),'') is not null value_present from acts a join targets t using(ticker)
          where abs(date_diff('day',last_d,date::date))<=7""")
    check(q("""select count(*),count(distinct sid) from events where action='delisted' and event_day=last_d""").fetchall()==[(2482,2482)],'source end')
    e=SEC/'事件源.json'
    a.pin(pins,e,read(SET)['inputs'][str(e)])
    paths=[]
    for k,h in read(e)['parts'].items():
        doc=SEC/k/'回读.json'
        a.pin(pins,doc,h)
        paths.append(a.pin(pins,doc.parent/'events.parquet',read(doc)['source']))
    db.read_parquet(paths,hive_partitioning=False).create_view('early')
    f=REM/'removal.parquet'
    db.read_parquet(a.pin(pins,f,read(SET)['inputs'][str(f)])).create_view('removal')
    q("""create temp table near25 as select t.sid,t.last_d,r.* from targets t join removal r on r.issuer_cik=t.cik
       where date_diff('day',t.last_d,r.filing_date::date) between -14 and 45""")
    q("""create temp table early8 as select sid,last_d,e.cik,accessionNumber acc,form,items,filingDate filed,
       reportDate period0,acceptanceDateTime accepted,primaryDocument doc,fileNumber num
       from targets join early e using(cik)
       where date_diff('day',last_d,filingDate::date) between -7 and 14 and form like '8-K%'""")
    check(verify()==BOUND[RECEIPT],'submissions')
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    wanted=defaultdict(list)
    for sid,cik,d in q('select sid,cik,last_d from targets order by sid').fetchall():wanted[cik].append((sid,d))
    rows=[];missing=[]
    with ZipFile(PACKAGE) as z:
        exch={r[0]:r for r in filings(z,'0001354457','25-NSE')}
        for cik,keys in sorted(wanted.items()):
            if 'CIK'+cik+'.json' not in z.NameToInfo:
                missing.append(cik)
                continue
            for r in filings(z,cik,('8-K','6-K')):
                for sid,d in keys:
                    if -7<=(date.fromisoformat(r[3])-d).days<=14:rows.append((sid,d,cik,*r))
    table(db,'late','sid bigint,last_d date,cik varchar,acc varchar,form varchar,items varchar,filed varchar,period0 varchar,accepted varchar,doc varchar,num varchar',rows)
    table(db,'absent','cik varchar',[(v,) for v in missing])
    q("""create temp table filings0 as
          select *,case when form like '6-K%' then '6K_LATER_ONLY'
            when x and y then 'BOTH' when x then 'EARLY_ONLY' else 'LATER_ONLY' end vintage,
          list_contains(string_split(items,','),'2.01') deal,list_contains(string_split(items,','),'3.01') venue
          from (select * exclude(old0),bool_or(old0) x,bool_or(not old0) y from
             (select *,true old0 from early8 union all select *,false from late) group by all)""")
    cur=q('select * from near25 order by accession,sid')
    fields=[f[0] for f in cur.description]
    notices={}
    for row in cur.fetchall():
        n=dict(zip(fields,row))
        acc=n['accession']
        if acc in notices:continue
        p=BRANCH/n['source']
        a.pin(pins,p,n['source_sha256'])
        review_xml(n)
        f=exch.get(acc)
        ok=bool(f and f[1]==n['form'] and f[3]==n['filing_date'] and f[5]==n['original_time'])
        notices[acc]=(acc,ok,read_instrument(n['class_text']))
    table(db,'classes','accession varchar,registry_ok boolean,title_kind varchar',list(notices.values()))
    q("""create temp table notices as select n.*,c.registry_ok,c.title_kind,
        count(distinct sid) over(partition by accession) matched_ids from near25 n join classes c using(accession)""")
    q("""create temp table pairs as select f.sid,f.last_d,f.acc,n.accession,f.num,n.title_kind,n.matched_ids,
       n.registry_ok,f.vintage,f.doc,f.form,f.cik,f.accepted,
       (n.registry_ok and f.vintage='BOTH' and n.title_kind='SHARE_TITLE' and n.matched_ids=1) clear_hint
       from filings0 f join notices n on f.sid=n.sid and f.last_d=n.last_d and f.cik=n.issuer_cik
       and f.num=n.issuer_file_number where f.deal and f.num<>''""")
    return len(notices),len(rows),len(missing)

def link(db,pins):
    q=db.execute
    old=read(SET)
    check(sha(SET)==read(SP)['source'] and not old['eligible'] and not read(SP)['applied'],'old scope')
    table(db,'legacy','sid bigint,last_d date,ticker varchar,cik varchar,old_hint varchar',
         [(int(r['id'].split(':')[1]),r['day'],r['ticker'],r['cik'],r['kind']) for r in old['events']])
    check(not q("""select 1 from legacy join targets using(sid) where legacy.ticker<>targets.ticker or legacy.cik<>targets.cik
         or legacy.last_d<>targets.last_d limit 1""").fetchall(),'legacy identity')
    reviewed=[]
    for t in read(TERMS)['terms']:
        check(t['confirmed_payment'] is None and not t['eligible'] and not t['security_confirmed'],'terms')
        primary=t['primary']
        a.pin(pins,primary['path'],primary['hash'])
        a.pin(pins,primary['path']+'.json',primary['receipt'])
        raw=validate(primary,t['ticker'])
        check(all(raw[k]==t[k] for k in raw),'clause replay')
        reviewed.append((int(t['id'].split(':')[1]),t['ticker'],t['day'],t['accession'],t['flag'],t['date']))
    table(db,'clauses','sid bigint,ticker varchar,last_d date,acc varchar,clause varchar,effective0 date',reviewed)
    check(not q("""select 1 from clauses c join targets t using(sid,last_d,ticker)
           anti join filings0 f on c.sid=f.sid and c.acc=f.acc limit 1""").fetchall(),'terms accession')
    check(read(OC)['input']==sha(OTC) and not read(OC)['eligible'] and not read(OC)['applied'],'tape')
    table(db,'trace0','sid bigint,d date,facility varchar,code varchar,line0 int,positive boolean',
         [(int(i.split(':')[1]),day,fac,code,line,pos) for i,day,fac,code,line,raw,pos,rel in read(OTC)['hits']])
    q("""create temp table trace as select r.*,l.last_d from trace0 r join legacy l using(sid)
       join targets using(sid,last_d,ticker,cik) where r.d>l.last_d""")
    q("""create temp table audit as with ev as (
       select sid,bool_or(action='acquisitioncash') cash_hint,bool_or(action='acquisitionstock') stock_hint,
        bool_or(action like 'acquisitionelect%') choice_hint,bool_or(action in ('exchangeto','tickerchangeto')) other_venue_or_code,
        bool_or(action='bankruptcyliquidation') distress from events group by sid),
       filings1 as (select sid,count(*) filter(where deal and vintage='BOTH') filings201,
        count(*) filter(where vintage='6K_LATER_ONLY') six_k from filings0 group by sid),
       n as (select sid,count(*) n25,count(*) filter(where title_kind='SHARE_TITLE' and registry_ok) common25
         from notices group by sid),
       p as (select sid,count(*) pairs,count(*) filter(where clear_hint) plain_pairs from pairs group by sid),
       post as (select sid,min(d) filter(where positive) report_after from trace group by sid)
       select t.*,ev.* exclude(sid),l.old_hint,coalesce(filings201,0) filings201,coalesce(six_k,0) six_k,
         coalesce(n25,0) n25,coalesce(common25,0) common25,coalesce(p.pairs,0) pair_count,
         coalesce(p.plain_pairs,0) unshared_count,c.clause,c.acc clause_acc,c.effective0,post.report_after,
         case when c.clause is not null then 'REVIEWED_CLAUSE_ONLY'
          when p.plain_pairs=1 and p.pairs=1 then 'SINGLE_LINK_CHECK_CLASS'
          when p.pairs>0 then 'MULTIPLE_OR_MIXED_REVIEW'
          when filings201>0 then 'ITEM_201_UNPAIRED'
          when n25>0 then 'REMOVAL_UNPAIRED'
          when six_k>0 then 'FOREIGN_NOTICE_REVIEW' else 'NO_PAIR_IN_RANGE' end evidence,
         false paid_verified,false eligible
       from targets t join ev using(sid) left join legacy l using(sid,ticker,cik,last_d)
        left join clauses c using(sid,ticker,last_d) left join filings1 using(sid) left join n using(sid)
        left join p using(sid) left join post using(sid)""")
    q("""create temp table mapped as select w.*,
       case when w.exit_key='NO_CALENDAR' then 'NO_CALENDAR' when w.exit_key='NO_MASTER' then 'NO_MASTER'
         when w.start_d>w.last_d then 'ENTRY_AFTER_LAST' when w.start_d=w.last_d then 'ENTRY_AT_LAST'
         else 'END_DURING_WINDOW' end stage,
       case when w.exit_key='ABSENT' then a.evidence end evidence,
       (w.exit_key='NO_CALENDAR' and a.sid is not null) other_window_hit,
       case when w.exit_key='ABSENT' then a.report_after<w.stop_d and a.report_after>w.last_d end post_report_before_exit,
       false eligible from gaps w left join audit a using(sid,ticker,last_d)""")
    check(q("""select count(*),count(distinct(sid,freq,signal_day,horizon)),count(evidence),
          countif(resolved or eligible) from mapped""").fetchall()==[(140600,140600,137934,0)],'all gaps')
    q("""create temp table top_map as select m.*,b.branch,b.pos,b.mask1,b.n_end_event from mapped m
          join top0 b using(sid,freq,signal_day,horizon,entry_key,exit_key)""")
    check(q("""select count(*),count(distinct(signal_day,branch,pos,horizon)),countif(stage='ENTRY_AT_LAST'),
       countif(stage='ENTRY_AFTER_LAST'),countif(stage='END_DURING_WINDOW'),countif(stage='NO_CALENDAR'),
       countif(stage='ENTRY_AT_LAST' and (mask1&4)=0) from top_map""").fetchall()==[(4770,4770,292,396,3982,100,0)],'top map')
    q("""create temp table requests as select p.sid,t.ticker,t.last_d,p.cik,p.acc,p.doc,p.accession,t.priority,t.seats,
        p.matched_ids,p.title_kind,p.clear_hint from pairs p join targets t using(sid,last_d)
        where t.seats>0 and p.registry_ok and p.vintage='BOTH'""")
    check(q("""select count(*),count(distinct sid),sum(n),sum(seats),sum(priority),
             countif(paid_verified or eligible) from audit""").fetchall()==[(2482,2482,137934,4670,3982,0)],'audit')
    return [list(r) for r in q("""select evidence,count(*),sum(n),countif(seats>0),sum(seats),
              countif(priority>0),sum(priority) from audit group by all order by 1""").fetchall()]

FILES=[('证券末日','audit','sid'),('原缺口映射','mapped','sid,freq,signal_day,horizon'),
       ('前20末日映射','top_map','branch,signal_day,horizon,pos'),('公司行动','events','sid,event_day,action,contraticker'),
       ('表单核对','filings0','sid,acc,vintage'),('交易所原件','notices','sid,accession'),
       ('同档候选','pairs','sid,acc,accession'),('报送线索','trace','sid,d,facility,code,line0'),
       ('前20待查原件','requests','priority desc,seats desc,sid,acc,accession'),('整包缺主体','absent','cik')]

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,4<<30)
        pins=setup(db)
        notices,forms,missing=sec_index(db,pins)
        links=link(db,pins)
        q=db.execute
        stats={}
        for k,s in {
         'top':'select stage,count(*),count(distinct sid) from top_map group by all',
         'all':'select stage,count(*),count(distinct sid),countif(other_window_hit) from mapped group by all',
         'reports':'select vintage,count(*),count(distinct sid) from filings0 group by all',
         'notices':'select title_kind,registry_ok,count(*),count(distinct accession) from notices group by all',
         'docs':'select count(*),count(distinct acc),count(distinct sid),countif(not ends_with(doc,\'.htm\')) from requests',
         'legacy':'select countif(old_hint is not null),countif(report_after is not null),countif(seats>0 and report_after is not null) from audit'
         }.items():
            stats[k]=[list(r) for r in q(s+' order by all').fetchall()]
        body=dict(stats=stats,notices=notices,forms=forms,missing_issuers=missing,groups=links,
           columns=['class','distinct_security_end','windows','top_ids','top_windows','held_ids','held_windows'],
           pins=pins,version=sha(SCRIPT),plan=sha(TASK),eligible=False,returns_read=False,paid_verified=0,
           scope='以永久证券号及最后报价日定位。终止线索与收购案、公司主体、真实撤牌日期和实际支付分别管理。多证券候选保留。交易所通知按末日前14日至后45日，8-K及6-K按前7日至后14日，均含边界。两版SEC索引同源，6-K只检后版。监管同名报送仅复用原已验范围。')
        guard(OUT,2<<30)
        with TemporaryDirectory(dir=OUT.parent) as tmp:
            p=Path(tmp)
            body['files']=persist(db,p,FILES)
            cur=q("""select sid,ticker,last_d,cik,seats,priority,evidence,filings201,n25,unshared_count,
                  clause,clause_acc,report_after,paid_verified from audit where seats>0 order by priority desc,seats desc,sid""")
            head=['永久号','主档代码线索','最后报价日','主体编号','前20窗口','期内终止窗口','证据分类','交易完成条目候选','交易所通知','非共享档号配对','合同类别','合同申报号','后续报送线索日','已核实支付']
            csvfile(p/'前20终止核对.csv',[head]+cur.fetchall())
            body['files']['前20终止核对.csv']=sha(p/'前20终止核对.csv')
            if not OUT.exists():
                write(p/REPORT.name,body)
                p.rename(OUT)
            else:
                for k,t,_ in FILES:
                    db.read_parquet(str(OUT/(k+'.parquet'))).create_view('again',replace=True)
                    for x,y in [(t,'again'),('again',t)]:
                        check(not q(f'select * from {x} except all select * from {y} limit 1').fetchall(),'replay')
                for k in body['files']:
                    if k.endswith('.parquet'):body['files'][k]=sha(OUT/k)
        check(read(REPORT)==body and all(sha(OUT/k)==v for k,v in body['files'].items()),'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT),stats,links)

if __name__=='__main__':run()
