"""Evidence queue for diagnostic top seats. No outcome or amount columns exported."""
from collections import Counter
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,hashlib
from center import M,ROOT,guard,check,read,sha,write,external_output_lock
from normalize import connect
from trial_v32 import task_check,record,csvfile
from verify_label_boards_v32 import REPORT as VERIFIED,OUT as FROM,PIN,NAMES
import label_evidence_v32 as a

SCRIPT=Path(__file__).resolve()
OUT=FROM/('待核-'+sha(SCRIPT)[:12])
REPORT=OUT/'前20端点复核.json'
def process(db):
    pins=a.configure(db)
    for p,h in PIN.items():a.pin(pins,p,h)
    a.pin(pins,VERIFIED,'7ed54e4d5e0ed9f3f7e0c404bb346c3b088ec291dc7a8ab6ff273ee09262f8ad')
    f=a.CASE.parent/'逐股缺口.parquet'
    db.read_parquet(a.pin(pins,f,read(a.CASE)['files'][f.name])).create_view('gaps')
    for p,doc,name,alias in [(FROM,VERIFIED,'前20核对.parquet','seats'),(a.OUT,a.REPORT,'日期证据.parquet','points')]:
        files=[]
        for y,h in read(doc)['parts'].items():
            r=p/y/'核对.json'
            a.pin(pins,r,h)
            files.append(a.pin(pins,p/y/name,read(r)['files'][name]))
        db.read_parquet(files).create_view(alias)
    q=db.execute
    q("""create temp table gap0 as select s.signal_day,s.branch,s.pos,s.sid,g.ticker,s.horizon,
         s.start_d,s.stop_d,s.entry_key,s.exit_key,g.lead,g.last_d,g.terminal,g.merger,g.change_d,g.spinoff,
         case when s.stop_d is null then '缺日历，保持未到期'
              when s.entry_key!='ONE_KEY' then '查进入资格和首日成交，不假定已买入'
              when s.n_end_event>0 then '查公告、退市及现金或换股对价'
              else '查进入日前后身份、终止交易日及缺行情原因' end todo
         from seats s join gaps g using(sid,signal_day,freq,horizon,entry_key,exit_key)
         where g.start_d=s.start_d and g.stop_d is not distinct from s.stop_d and not g.resolved""")
    check(q("""select count(*),count(distinct(signal_day,branch,pos,horizon)),
          countif(exit_key='NO_CALENDAR'),countif(entry_key='ABSENT') from gap0""").fetchall()==[(4770,4770,100,396)],'gap set')
    q("""create temp table requests as
         select sid,start_d d,cmp1 cmp,zero1 zv from seats where cmp1 in (1,2,3)
         union select sid,stop_d,cmp2,zero2 from seats where cmp2 in (1,2,3)""")
    q("""create temp table seek as select distinct sid,d,ordinal,cmp,zv from requests join points using(sid,d,cmp)
          where points.state='ONE_KEY' and points.primary_zero=zv""")
    check(q('select count(*)=(select count(*) from requests) and count(*)=count(distinct(sid,d)) from seek').fetchall()==[(True,)],'raw links')
    q("""create temp table originals as select sid,ticker,d,ordinal,cmp,zv,open op,volume vol
          from seek join ids using(sid) join quotes using(ticker) where date=d::varchar""")
    check(q('select count(*)=(select count(*) from seek) and count(*)=count(distinct(sid,d)) from originals').fetchall()==[(True,)],'opens')
    f=a.K/'规则与范围.json'
    a.pin(pins,f,read(a.K/'核对索引.json')['binding'])
    registry=read(f)['sources']['split']
    prev=None
    seen=Counter()
    files=0
    diff=[]
    for sid,t,d,n,cmp,zv,op,vol in q('select * from originals order by ticker,ordinal').fetchall():
        if t!=prev:
            p=a.RAW/(t+'.csv')
            check(p.resolve().is_relative_to(ROOT),'T7')
            raw=p.read_bytes()
            check(hashlib.sha256(raw).hexdigest()==registry[t]['sha256'],'original file')
            lines=raw.splitlines()
            files+=1
            prev=t
        row=next(csv.reader([lines[n-1].decode('utf8')]))
        m,dd,y=map(int,row[0].split('/'))
        check((y,m,dd)==(d.year,d.month,d.day) and (Fraction(vol)==0)==zv,'date or zero')
        first,second=Fraction(op),Fraction(row[1])
        check(second>0 and (1 if first==second else 3 if 100*abs(first-second)>second else 2)==cmp,'raw comparison')
        seen[cmp]+=1
        if cmp==3:diff.append([sid,t,d,n,zv,Fraction(row[5])==0,'查复权基准、代码沿革和交易记录'])
    check(len(diff)==q('select count(*) from requests where cmp=3').fetchall()[0][0],'flags')
    check(q('select count(*) from seats where cmp1=3 or cmp2=3').fetchall()==[(6710,)],'seat flags')
    reasons=q('select todo,count(*) from gap0 group by 1 order by 1').fetchall()
    heads=['观察日','分支','名次','永久号','主档代码线索','期限','进入日','退出日','进入状态','退出状态','事件线索',
           '末次行情日','退市或清算线索','收购合并线索','身份变更线索','分拆线索','待办']
    rows=q('select * from gap0 order by signal_day,branch,pos,horizon').fetchall()
    return dict(pins=pins,kibot_files=files,comparisons={str(i):seen[i] for i in [1,2,3]},issues=dict(reasons),
          resolved=0,returns_read=False,eligible=False,code=sha(SCRIPT),branches=NAMES,
          scope='7 分支全部期限的前20。仅复核有同码独立开盘记录的唯一证券日。缺口按席位和期限保留，差异按证券日合并。不能由差异直接判错或回写排名。'),{
          '前20窗口缺口.csv':[heads]+rows,'前20开盘价差异.csv':[['永久号','主档代码线索','日期','参照行号','主源零量','参照零量','待办']]+diff}

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,4<<30)
        body,tables=process(db)
        with TemporaryDirectory(dir=FROM) as tmp:
            p=Path(tmp)
            for name,rows in tables.items():csvfile(p/name,rows)
            body['files']={k:sha(p/k) for k in tables}
            write(p/REPORT.name,body)
            if not OUT.exists():p.rename(OUT)
        check(read(REPORT)==body and all(sha(OUT/k)==h for k,h in body['files'].items()),'evidence')
        for f,rows in tables.items():
            with (OUT/f).open(encoding='utf-8-sig',newline='') as source:
                check(len(list(csv.reader(source)))==len(rows),'CSV')
        record('04',REPORT)
        print(REPORT,sha(REPORT),body['issues'],body['comparisons'],body['kibot_files'])

if __name__=='__main__':run()
