from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]

from sec_snapshot import PACKAGE,RECEIPT
from research_venue import lookup
from research_same_day import inputs
from filing_history import fetch
from sec_enlc_review import REPORT as PRIOR
from sec_enlc_scope import REPORT as QUEUE, NAMES
from sec_notes_reverse import receipt
from issuer_period_cover import Text
from security_sources import RAW
from xml.etree import ElementTree as ET
from collections import Counter
from datetime import timedelta
from key_clock_alignment import CAL
import csv,gzip,sys
DEST=OUT/'十四项市场与证券拆分'
REPORT=DEST/'单位股和普通股独立分层.json'
POLICY=dict(BASE,目标='从申报封面与交易所通知核对首批十四件市场标记差异，核准组合单位与可单独交易普通股的分离。',
 范围='13包追查分类中当日名单市场差异全量，另取SLAC分拆、换所、清盘期间7份原件和25-NSE，动作只作用于真实原资格内634673。检查同一公司的633592全量不受影响。',
 输入='两条文本解析路径和原件索引，历史证券区间，原始转板公告及年报实际交易日期，NASDAQ退市表，原始日历、用途队列与旧资格。',
 判断规则='看同一证券代码所在表行。标题、交易所、标签和受理时点分别评价。只有组合单位本身排除，不把含有作为组合组成部分描述的普通股一并排除。',
 业务边界='证券类型决定此处资格，转板上市日不代表代码实际启用日。历史受理与实际到达分开，首末报价不证明可交易。保留冲突和缺报状态。',
 输出='逐份原文定位、误判分组、单位资格更正、待核横截面、旧问题和新问题并集。所有历史依赖仍可回查，未发布。',
 独立验收='独立读取交易所原文、公司申报，按真实日历计算两个时点，与冻结输入反查核对，独立校验同公司普通股未改。')
ROOT=O/'01_原始数据源/SEC/原始申报文件'
def init(db):
    pins=inputs(db)
    for view,r,h,name in [('inv',receipt(NAMES),'07dcbb518a361929a4d1ff4197c0cd78759647d4ea61923084a741241bbbd0e0','反向全表'),
      ('tiers',PRIOR,'cb59cbca6bada26f29e1c1552c61642600436daefd470c445c7e286176644a37','追查分类'),
      ('prior0',PRIOR,'cb59cbca6bada26f29e1c1552c61642600436daefd470c445c7e286176644a37','资格调整并集'),
      ('queue0',QUEUE,'58bdf43684033698f177543313adef9dc9fb8f462257c769adcaac1e7199181d','复验并集')]:
        f=r.parent/(name+'.parquet')
        check(sha(r)==h and sha(f)==read(r)['files'][f.name],'旧范围')
        pins[str(r)]=h;pins[str(f)]=sha(f)
        db.read_parquet(str(f)).create_view(view)
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'SEC')
    check(sha(CAL)=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14','日历')
    for p in [RECEIPT,PACKAGE,CAL]:pins[str(p)]=sha(p)
    db.execute("""create temp table cases as select i.* from inv i join tiers t using(adsh,anchor,id)
     where t.in_day and t.review_route='MARKET_REVIEW'""")
    return pins
def docs(db,pins,limit):
    wanted=db.execute("select adsh,company::int,sym0,venue0,form,day0::varchar from cases order by 1").fetchall()
    check(len(wanted)==len(set(x[0] for x in wanted))==14,'原差异')
    with ZipFile(PACKAGE) as z:
        all0={cik:list(lookup(z,cik)) for cik in set(r[1] for r in wanted)}
    def main(rel):
        nonlocal limit
        f=ROOT/rel
        if not f.exists():
            check(limit>0,'缺例 '+rel);limit-=1
        rc,t=fetch(rel)
        check(sha(f)==rc['sha256'],'原件')
        for p in [f,f.with_suffix('.htm.json')]:pins[str(p)]=sha(p)
        parser=Text();parser.feed(f.read_text(errors='strict'));parser.close()
        return f,t,' '.join(' '.join(parser.parts).replace(chr(8203),'').split())
    results=[]
    for acc,cik,sym,venue,form,day in wanted:
        r,=[r for r in all0[cik] if r[3].split('/')[1]==acc.replace('-','')]
        check(r[1]==form and r[3].split('/')[0]==str(cik),'申报关系')
        f,t,body=main(r[3]);labels=[]
        for j,line in enumerate(rows(f),1):
            m=re.search(r'(?:^|\s)'+re.escape(sym)+r' (.{1,55})$',line)
            if m and re.match(r'(The )?(Nasdaq|NYSE|New York Stock Exchange)\b',m[1],re.I):
                check(line in body and line in t,'可见表头')
                labels.append([j,m[1],body.index(line),line])
        markets={('NAS' if 'nasdaq' in v.lower() else 'NY') for _,v,_,_ in labels}
        if markets=={'NAS','NY'}:status='DUAL_SHOWN'
        elif markets=={'NAS'}:status='DISPLAY_NASDAQ_TAG_OTHER'
        elif not markets:
            check(sym+' '+venue in t and sym+' '+venue in body,'缺标签')
            status='TAG_ONLY'
        elif all(x[3].startswith('Units,') for x in labels):status='UNIT_WRONG_SCOPE'
        else:status='OTHER_VENUE_REVIEW'
        results.append(dict(adsh=acc,company=cik,symbol=sym,venue=venue,day=day,primary=r[3],stamp=r[4],labels=labels,status=status))
    check(Counter(x['status'] for x in results)=={'DUAL_SHOWN':1,'DISPLAY_NASDAQ_TAG_OTHER':3,'TAG_ONLY':2,
      'UNIT_WRONG_SCOPE':2,'OTHER_VENUE_REVIEW':6},'分组')
    dates=['2021-04-02','2022-03-31','2022-12-23','2022-12-27','2023-03-29','2024-02-12','2024-02-20']
    slac=sorted(r for r in all0[1834755] if r[1] in ('10-K','8-K','8-A12B') and r[0] in dates)
    check([r[0] for r in slac]==dates,'SLAC')
    ev=[]
    for d,k,_,rel,utc in slac:
        f,t,body=main(rel)
        if d=='2021-04-02':terms=['commencing on April 5, 2021','Any Units not separated will continue to trade on the New York Stock Exchange','“SLAC.U.”','“SLAC” and “SLAC WS,”']
        elif d=='2022-03-31':terms=['one-fourth of one redeemable warrant','SLAC.U','New York Stock Exchange']
        elif d=='2022-12-23':terms=['one-fourth of one redeemable warrant','The Nasdaq Stock Market, LLC']
        elif d=='2023-03-29':terms=['began trading on Nasdaq on December 23, 2022']
        else:terms=['one-fourth of one redeemable warrant SLACU The Nasdaq Stock Market LLC','SLAC The Nasdaq Stock Market LLC']
        if d=='2024-02-20':terms+=['Company expects that the last day of trading','February 26, 2024']
        check(all(v in t and v in body for v in terms),'原文 '+d)
        ev.append([d,k,rel,utc,[[x,t.index(x)] for x in terms]])
    p=RAW/'form25/0001354457-24-000111.xml'
    check(sha(p)=='336a8704d7c58bbb886cf165e5e7a4e83b251640926990f79c4aa6dcb0d71fe2','退市')
    pins[str(p)]=sha(p)
    xml=ET.parse(p)
    for k,v in [('exchange/cik','0001354457'),('issuer/cik','0001834755'),('descriptionClassSecurity','Class A Common Stock, Warrants, and Units'),('signatureData/signatureDate','2024-02-26')]:
        check(xml.findtext(k)==v,k)
    return results,ev
def build(db,tmp,proof):
    q=db.execute
    with gzip.open(CAL,'rt') as f:ds={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    nxt=dict(zip(ds,list(ds)[1:]));ends=set({d[:7]:d for d in ds}.values())
    actual={(m,d,a,utc) for m,d,a,utc in q('select monthly,d,asof_day,cutoff_utc from panel where id=634673').fetchall()}
    keys={(m,d,a,(ds[a]+timedelta(seconds=1)).isoformat()) for d in nxt for m in [True,False]
      for a in [d if m else nxt[d]] if '2021-04-05'<=a<='2024-02-26' and (not m or d in ends)}
    check(keys==actual and len(actual)==763,'旧观察日')
    check(q("""select count(*) from acts where ticker='SLAC' and action='spacunitseparation' and date='2021-04-05' and contraticker='SLAC.U'""").fetchall()==[(1,)],'单位与股票')
    check(q("select count(*) from panel where id=633592").fetchall()==[(306,)],'原普通股')
    check(not q('select 1 from queue0 where id=634673').fetchall(),'已有依赖')
    p=tmp/'cal.csv'
    with p.open('x') as f:
        w=csv.writer(f);w.writerow(['a','next_session']);w.writerows(nxt.items())
    q("""create temp table overlay as select p.*,i.sym,m.cik,m.venue,m.categories,r.next_session,
         'SHARE_AND_WARRANT_UNIT' actual_type,if(p.asof_day<'2022-12-23','NYSE','NASDAQ') listing_evidence,
         p.asof_day='2022-12-23' symbol_day_review,true old_in_scope,false corrected_in_scope,false eligible
       from panel p join intervals i on p.id=i.id and i.lo<=p.asof_day and i.hi>p.asof_day
       join master m on m.permaticker=p.id::varchar and m.price_role='stocks'
       join read_csv(?,all_varchar=true) r on r.a=p.asof_day
       where p.id=634673 and i.sym in ('SLAC.U','SLACU') and m.cik='0001834755'
         and m.ticker='SLACU' and m.categories=['Domestic Common Stock Secondary Class']""",[str(p)])
    p.unlink()
    check(q('select count(*),count(distinct (d,monthly)),countif(monthly),countif(a_change>0 or b_change>0),count(known_from) from overlay').fetchall()==[(763,763,34,0,0)],'单位范围')
    q("""create temp table combined as select * from prior0 union all by name select id,if(monthly,'month','day') as clock,
      d as observation,asof_day as decision,next_session,1 old_state,'ELIGIBLE_VENDOR_RECONSTRUCTION' old_reason,venue old_venue_hint,venue new_venue_hint,
      listing_evidence market_candidate,'UNIT_NOT_COMMON' issue,'EXCLUDE_UNIT_ONLY' restriction,
      null historical_vendor_known_at,false use_allowed from overlay""")
    q("""create temp table delta0 as select id,d,asof_day,cutoff_utc,if(monthly,'MOM12_1','ROC10') purpose,a_change input_mask,
      'UNIT_NOT_COMMON' venue_hold from overlay union all select id,d,asof_day,cutoff_utc,if(monthly,'GP_AT','NATR14'),b_change,'UNIT_NOT_COMMON' from overlay""")
    q("""create temp table pending as select * exclude(added),if(added,'ENLC','BASE') stage0 from queue0
      union all by name select * exclude(cutoff_utc),'SLACU' stage0 from delta0""")
    q("""create temp table impact as select p.monthly,p.d,p.asof_day,count(*) before_n,countif(p.id<>634673) after_unit_only,
      countif(p.id=633592) common_n,true recheck_label,true recheck_rank,false eligible
      from panel p join overlay using(monthly,d,asof_day) group by 1,2,3""")
    def facts(sql):return [list(row) for row in q(sql).fetchall()]
    check(facts('select count(*),count(distinct (id,clock,observation)),countif(use_allowed),countif(id=633592) from combined')==[[8242,8242,0,0]],'两个证券角色')
    check(facts('select count(*),count(distinct (purpose,id,d)),countif(stage0=\'SLACU\') from pending')==[[140404,140404,1526]],'四用途')
    return dict(decision=dict(Counter(r['status'] for r in proof)),scope=facts("""select monthly,listing_evidence,count(*),countif(symbol_day_review) from overlay group by 1,2 order by 1,2"""),
     summary=facts("""select monthly,count(*),sum(common_n),sum(before_n-after_unit_only) from impact group by 1 order by 1"""))
def run(limit):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);proof,events=docs(db,pins,limit);stats=build(db,Path(tmp),proof)
        files=persist(db,Path(tmp),[('单位更正','overlay','monthly,d'),('资格调整并集','combined','id,clock,observation,decision'),
           ('复验并集','pending','purpose,id,d'),('实际依赖','delta0','d,purpose'),('受影响横截面','impact','monthly,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,proof=proof,events=events,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser();parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'附注补核.lock'):run(parser.parse_args().fetch_limit)
