"""Reconcile primary missing-seat disclosure leads. No availability, execution or return inference."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
from center import M,check,sha,read,write,guard,external_output_lock
from normalize import connect
from trial_v32 import task_check,record,csvfile,bind
from gap_clock_v321 import LINKS,BOUND
from verify_gap_clock_v321 import PROOF as REPORT
from terminal_traces_v32 import REPORT as TR
from terminal_docs_v32 import RAW,verify_doc,fetch
from settlement_index_check import BRANCH,review_xml
from filing_history import clean
import sys
def load(db):
    check(sha(REPORT)=='f960e619258f48986309080dcd83176bd35b2d140d6445ec2b58dc13f9d53442','revision')
    db.execute("set timezone='America/New_York'")
    pins={}
    bind(LINKS,BOUND[LINKS],pins)
    for meta,k in [(REPORT,'同池缺口'),(LINKS,'表单核对'),(LINKS,'交易所原件')]:
        n=('同池缺口复验' if k=='同池缺口' else k)+'.parquet'
        db.read_parquet(bind(meta.parent/n,read(meta)['files'][n],pins)).create_view(k)
    q=db.execute
    q("""create temp table cases as select sid,last_d,signal_day,freq,ticker,cutoff,entry,stage,
          unnest(string_split(by_cutoff,',')) acc from 同池缺口
          where reason='IN_PERIOD' and horizon=1 and affects_top and by_cutoff is not null""")
    docs=q("""select distinct ticker,sid,cik,c.acc,doc,accepted from cases c join 表单核对 f using(sid,last_d,acc)
             where f.accepted::timestamptz<=c.cutoff and f.vintage='BOTH' order by 1,4""").fetchall()
    return {acc:(t,s,str(int(cik))+'/'+acc.replace('-','')+'/'+fn,ts) for t,s,cik,acc,fn,ts in docs}

CODE=Path(__file__).resolve()
OUT=REPORT.parent/('主期限原件-'+sha(CODE)[:12])
PROOF=OUT/'原件与边界.json'
# Accession-specific findings, not ticker-based rules.
REVIEW={
'0001104659-19-039436':('PLAN','2019-07-25','The delisting will become effective on July 25, 2019'),
'0001437106-19-000046':('SUBSIDIARY','','Monitronics International, Inc.'),
'0001493152-23-025134':('HEARING','','will consider this matter in their decision'),
'0001213900-22-054149':('NOTICE','2022-09-07','effective at the opening of business on September 7, 2022'),
'0001437749-18-022121':('NOTICE','2018-12-20','suspended from Nasdaq at the opening of business on December 20, 2018'),
'0001618835-22-000158':('NOTICE','2022-08-11','effective at the open of business on August 11, 2022'),
'0001193125-23-287901':('CONDITIONAL','2023-12-12','suspended at the opening of business on December 12, 2023'),
'0001193125-16-731179':('CLOSED','2016-10-05','On October 5, 2016, the Company completed its previously announced merger','was automatically canceled and converted into the right to receive $4.00 in cash'),
'0001193125-16-731186':('REQUEST','','the Company notified NASDAQ that trading in the Company’s Common Stock is to be suspended'),
'0001193125-18-153631':('CLOSED','2018-05-04','On May 4, 2018, pursuant to the Business Combination Agreement','Merger Sub has merged with and into Impax','was converted into the right to receive one fully paid and nonassessable share of Class A common stock of New Amneal'),
'0001140361-23-053360':('NOTICE','2023-11-17','suspended at the open of business on November 17, 2023'),
'0001826000-23-000085':('NOTICE','2023-08-10','determined to suspend trading of the Company’s securities on August 10, 2023'),
'0001144204-16-138809':('PLAN','2016-12-19','on December 19, 2016, and expects trading in its common stock on Nasdaq to be suspended'),
'0001193125-23-004066':('NOTICE','2023-01-10','effective at the open of business on January 10, 2023'),
'0000914139-18-000041':('NOTICE','2018-08-17','suspended effective at the open of business on August 17, 2018'),
'0001104659-22-089067':('CLOSED','2022-08-11','On August 11, 2022, Redbox Entertainment Inc.','completed its previously announced mergers','was cancelled and converted into the right to receive the Merger Consideration','was suspended prior to the opening of NASDAQ on the Closing Date'),
'0001104659-22-127517':('NOTICE','2022-12-19','suspended effective at the open of trading on December 19, 2022'),
'0001104659-20-123617':('NOTICE','2020-11-12','suspended effective at the open of business on November 12, 2020'),
'0001437749-23-001076':('HEARING','','hearing is scheduled for January 19, 2023'),
'0001437749-23-001184':('NOTICE','2023-01-19','suspended from trading at the open of business on January 19, 2023')}
MERGED={198571:'0001193125-16-731179',197157:'0001193125-18-153631',632671:'0001104659-22-089067'}


def run(db,allow_fetch):
    task_check()
    guard(OUT)
    docs=load(db)
    check(set(docs)==set(REVIEW),'changed inputs')
    pins={}
    bind(TR,'5351cba9111e01568bd38b7bdb502ebd6b0ff08edbcd3ce3faf8ef646ce3d323',pins)
    k='末日观察.parquet'
    db.read_parquet(bind(TR.parent/k,read(TR)['files'][k],pins)).create_view('market')
    info={}
    for acc,(ticker,sid,rel,ts) in docs.items():
        f=RAW/rel
        if not f.exists() and allow_fetch:
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.htm.json').exists(),'unfinished')
            fetch(rel)
        d=verify_doc(rel)
        bind(f,d['sha256'],pins)
        bind(f.with_suffix('.htm.json'),d['receipt'],pins)
        txt=clean(f.read_text(errors='replace'))
        state,day,*keys=REVIEW[acc]
        positions=[txt.index(k) for k in keys]
        check((state=='CLOSED')==(MERGED.get(sid)==acc),'identity')
        info[acc]=dict(issuer=ticker,sid=sid,path=str(f),accepted=ts,positions=positions,
            url=read(f.with_suffix('.htm.json'))['url'],kind=state,day=day,sha256=d['sha256'])
    q=db.execute
    r=q("""select x.*,c.ticker from cases c join 交易所原件 x using(sid,last_d) where c.acc=x.accession""")
    cols=[k[0] for k in r.description]
    for row in r.fetchall():
        n=dict(zip(cols,row))
        review_xml(n)
        f=(BRANCH/n['source']).resolve()
        bind(f,n['source_sha256'],pins)
        info[n['accession']]=dict(issuer=n['ticker'],sid=n['sid'],path=str(f),accepted=n['accepted_utc'],
            kind='FORM25',day='',title=n['class_text'],sha256=n['source_sha256'])
    check(len(info)==23,'sources')
    cases=q("""select c.ticker,c.sid,c.signal_day,c.freq,c.cutoff,c.entry,g.endpoint,c.stage,c.last_d,m.positive_volume,m.flat_day,
           string_agg(c.acc,',' order by c.acc) accs
        from cases c join 同池缺口 g using(sid,signal_day,freq,last_d)
        join market m on c.sid=m.sid and c.last_d=m.last_d and c.ticker=m.ticker where g.horizon=1
        group by all order by c.signal_day,c.sid""").fetchall()
    out=[]
    for *r,refs in cases:
        docs0=[info[k] for k in refs.split(',')]
        check(all(d['sid']==r[1] and d['issuer']==r[0] for d in docs0),'case binding')
        labels={d['kind']:d['day'] for d in docs0}
        kind=next(k for k in ['CLOSED','NOTICE','CONDITIONAL','PLAN','HEARING','FORM25'] if k in labels)
        day=labels[kind]
        when='待核' if not day else '决策日或之前' if day<=str(r[4].date()) else '入场日或之前' if day<=str(r[5].date()) else '退出日或之前' if day<=str(r[6].date()) else '退出后'
        out.append([*r,refs,kind,day,when])
    check(len(out)==22 and len({r[1] for r in out})==18,'scope')
    with TemporaryDirectory(dir=OUT.parent) as td:
        tmp=Path(td)/'proof'
        tmp.mkdir()
        f=tmp/'主期限申报核实.csv'
        csvfile(f,['代码 永久号 信号日 频率 截止 入场 退出 缺口 最后报价 日量为正 末日同价 申报号 事项 文件日历提示 相对时点'.split(),*out])
        doc=dict(code=sha(CODE),audit=sha(REPORT),links=sha(LINKS),pins=pins,filings=info,files={f.name:sha(f)},
            counts=dict(Counter(r[-3] for r in out)),returns_read=False,formal=False,labels_released=False,
            scope='仅核主检验前20去重后受理时刻不晚于决策的线索。CLOSED 原件记录合并完成，NOTICE 为停牌安排，CONDITIONAL 有条件，PLAN 为计划，HEARING 为听证，FORM25 单独不推定生效。公告不替代真实可得时间和结算。')
        write(tmp/PROOF.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(PROOF)==doc and sha(OUT/f.name)==doc['files'][f.name],'readback')
        record('04',PROOF)
        print(PROOF,sha(PROOF),doc['counts'])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'),connect() as db:
        run(db,sys.argv[1:]==['--fetch'])
