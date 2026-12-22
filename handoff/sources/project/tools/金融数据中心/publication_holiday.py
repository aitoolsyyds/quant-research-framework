"""Reconcile EDGAR holiday exceptions against the actual archive and SGML, without time imputation."""
import re,sys
from zoneinfo import ZoneInfo
from datetime import datetime
from publication_priority import (BIND,WORK,M,V,MANUAL,PLAN,RULE,Path,check,guard,sha,pin,connect,read,
                                 external_output_lock,save_new,POLICY as BASE)
from publication_replay import bind,REPORT
from publication_lookup import PROOF
from daily_indexes import path,receipt,download,check_file
from fiscal_headers import location,fetch
SCRIPT=Path(__file__)
OUT=WORK/'V2.2节日申报核对'/sha(SCRIPT)[:16]
DOC=OUT/'交易日与申报日.json'
NY=ZoneInfo('America/New_York')
NOTICE='https://www.sec.gov/newsroom/whats-new/edgar-will-be-closed-tuesday-december-24-2019-wednesday-december-25-2019'
POLICY=dict(BASE,目标='核对2019年12月24日有交易但缺日清单的登记记录。公告与实际原件分开保留。',
  判断规则='按申报号核对12月23、26日原始索引及原始申报头。保留公告例外，不从假期、文件缺席、受理或登记时间推测实际发布时刻。',
  输出='申报头时间、索引位置、与证券观察的真实引用交集。仅限例外复核，不提前使用。',
  核验依据=NOTICE,完成条件='逐件核对主体、时间、版本、日期和使用范围。原文冲突继续单列。')
def run(online):
    guard(OUT,3<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        pins=bind(db)
        pin(pins,SCRIPT,sha(SCRIPT));pin(pins,REPORT,PROOF)
        q=db.execute
        q("set timezone='UTC'")
        rows=q("""select company,adsh,form,filed,public_at from ts where filed='20191224' order by adsh""").fetchall()
        check(len(rows)==len(set(r[1] for r in rows))==12,'登记日总量')
        items={a:[] for _,a,*_ in rows}
        cat='2019/QTR4/index.json'
        names={x['name'] for x in read(path(cat))['directory']['item']}
        check(not any(x.startswith('master.20191224.') for x in names),'目录已更新')
        for k in [cat,'2019/QTR4/master.20191223.idx','2019/QTR4/master.20191226.idx']:
            if k!=cat:
                check(path(k).name in names,'缺少相邻日')
                if online and not path(k).exists():download(k)
            pin(pins,receipt(k),check_file(k));pin(pins,path(k),read(receipt(k))['sha256'])
            if k==cat:continue
            for pos,text in enumerate(path(k).read_text(encoding='latin1').split('\n'),1):
                if not text[:1].isdigit():continue
                c,_,form,day,link=text.strip().split('|')
                a=Path(link).stem
                if a in items:items[a].append([k,pos,c.zfill(10),form,day,Path(link).parent.name.zfill(10)])
        details=[]
        for c,a,form,fd,at in rows:
            item=dict(cik=c,acc=a)
            h,r,url=location(item)
            if online and not h.exists():fetch(item)
            pin(pins,r,sha(r));pin(pins,h,read(r)['sha256'])
            text=h.read_text(errors='replace')
            def tags(k):return [v.strip() for v in re.findall('(?im)^<'+k+'>([^\r\n]*)',text)]
            check(read(r)['url']==url and a==tags('ACCESSION-NUMBER')[0] and c in tags('CIK') and form==tags('TYPE')[0],'原件身份')
            accepted=tags('ACCEPTANCE-DATETIME')[0]
            stamp=datetime.strptime(accepted,'%Y%m%d%H%M%S').replace(tzinfo=NY)
            filed=tags('FILING-DATE')[0]
            use=q("""select distinct a.id,a.d,a.monthly,a.asof_day,clock0.cutoff_utc,a.outside0
                from l join a0 a using(id,ref) join clock0 using(d,monthly,asof_day) where l.adsh=? order by 1,2,3""",[a]).fetchall()
            details.append(dict(adsh=a,cik=c,form=form,filed=fd,original_filed=filed,accepted=accepted,
                time_matches=stamp==at,date_matches=filed==fd,archive=items[a],uses=[list(u) for u in use],
                index_exact=sum(z[2:]==[c,form,fd,c] for z in items[a]),eligible=False))
        stats=dict(filings=len(details),index_exact=sum(t['index_exact']==1 for t in details),
            times=sum(t['time_matches'] for t in details),dates=sum(t['date_matches'] for t in details),
            accepted_24=sum(t['accepted'][:8]=='20191224' for t in details),
            observations=sum(len(t['uses']) for t in details),
            cut_before_26=sum(z[3]<'2019-12-26' for t in details for z in t['uses']))
        check(all(sha(Path(k))==h for k,h in pins.items()),'输入')
        print(DOC,save_new(DOC,dict(source=pins,policy=POLICY,records=details,version=RULE,plan=sha(PLAN),snapshot=V,
            manual=sha(MANUAL),stats=stats,eligible=False,applied=False)),stats)
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'参数')
    with external_output_lock(M/'历史每日索引.lock'),external_output_lock(M/'SEC财报头.lock'):run(bool(sys.argv[1:]))
