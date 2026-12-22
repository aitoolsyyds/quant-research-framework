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
from sec_unit_segments_check import REPORT as VALID
from sec_unit_segments import REPORT as OLD,SLAC,B,CHAIN,WIN,REVIEW,CAL,STOCKS,PINS,inputs,raw
from sec_unit_mixed import REPORT as MIX
from sec_unit_history import ROOT,PACKAGE,RECEIPT,lookup,RAW,ET
from sec_units_review import table,compact
from research_unit_chain import RAW as QUARTERS
from datetime import date,timedelta
from collections import Counter
import csv,gzip,hashlib
DEST=OUT/'整段证券类别对照'
REPORT=DEST/'季度清单申报与摘牌核查.json'
POLICY=dict(BASE,目标='全量核对108段申报异常证券在整个代码区间的季度类别。对上轮剩余22段逐件定位注册类别、证券拆分和终止证据。',
 范围='原三十包108段，先复核旧观察及季度期末。22段扩展20个申报主体的年度文件、事件和退市资料。只评估证券类型和实际观测跨度。',
 输入='主档原包、季度证券定宽清单、历史身份、首末年报和事件报告、摘牌通知、交易日历、股票报价及原用途明细。',
 判断规则='不按交易代码后缀或当前名称推断。按永久编号与实际日期查季度记录，定位每个原始标识的行号，复核可见的证券类别、代码和交易所。区分单位和子单位。多编号逐个核，不将停牌当摘牌。',
 输出='实际代码区间、季度证据与有效性、SEC原件位置、逐个观察的风险范围及市场边界。未覆盖的区间或冲突单列。',
 业务边界='首条价格和法律上市日期不同，零成交不代表缺行。季度分类仅佐证证券属性，不作按日可交易或披露可得的证据。原件用于事后核对，不能作历史输入。',
 独立验收='用主档CSV定位编号后直接读取官方文件固定列，独立对照季度索引。用另一种解析器逐行验证原件，保留错行、冲突、关联证券和无原件状态。')
DATES={'ACKIT':'2021-02-02','ACKIU':'2020-12-28','AMCIU':'2021-02-09','ATSPT':'2021-04-16','ATSPU':'2021-03-16 2022-05-02','AURC':'2021-05-11','BLUWU':'2021-02-08 2021-09-15','EVLVU':'2021-07-22','GPAC':'2021-03-03','GSDWU':'2022-10-13 2024-01-24','HECCU':'2020-07-28 2021-06-23','LVOXU':'2021-06-24 2023-12-22','MAQC':'2021-06-04','OAKU':'2023-05-19','QETA':'2023-11-29','REVBU':'2022-01-14 2023-01-10','RSVAU':'2020-12-07 2021-07-19','SEPAU':'2023-01-24 2024-07-15','SVSVU':'2020-12-08 2022-05-05','TDACU':'2021-11-04','TVACU':'2021-02-09 2022-02-14'}
def wanted(targets,docs):
    result={}
    for s,c,a,b,i,r in targets:
        ks=sorted(d for d in docs[c] if d[1]=='10-K' and a<=d[0]<b)
        for d in docs[c]:
            if d[1]=='8-K' and d[0] in DATES.get(s,'').split() or d in ks[:1]+ks[-1:]:
                result[d[3]]=d
    return result
def init(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'资料 '+p.name);pins[str(p)]=h
    for f,h,items in [
      (VALID,'d4a3eb4e852c859864761c711c7effb6406af93154c7d7204555a2899f56a1e7',[('全段复核','scope0')]),
      (MIX,'1684c8a4ea98bb740e9473cb1261508c3428c4e1e729b92ccc3341582182f905',[('逐项归类','rest')]),
      (B,'160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe',[('证据跨度','s'),('股类原点','pt')]),
      (CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',[('季度类别定位','qt')]),
      (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('证据区间','seg')]),
      (OLD,'ed5db427abdbb60b4edfd2ffe2b22ce45781d2b593b594b55db633eb7809105a',[('资格调整并集','adj'),('复验并集','pending')])]:
        add(f,h)
        for n,v in items:
            p=f.parent/(n+'.parquet');add(p,read(f)['files'][p.name]);db.read_parquet(str(p)).create_view(v)
    for p in [CAL,STOCKS]:add(p,PINS[p])
    add(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    add(PACKAGE,read(RECEIPT)['digest'])
    paths=[]
    for p,h in read(STOCKS)['files'].items():
        if any('/year='+str(y)+'/' in p for y in range(2018,2027)):
            add(Path(p),h);paths.append(p)
    db.read_parquet(sorted(paths),hive_partitioning=False).create_view('prices')
    with gzip.open(CAL,'rt') as f:ds=[r['session_date'] for r in csv.DictReader(f)]
    db.execute("create temp table cal as select d,lead(d) over(order by d) next_session from (select unnest(?) d)",[ds])
    db.execute("""create temp table focus as select distinct r.sym0,s.company,s.lo,s.hi,r.id,r.route0,r.review_reason
       from rest r join s using(id,sym0,lo,hi)""")
    return pins
def sources(db,pins):
    targets=db.execute('select sym0,company::int,lo,hi,id,route0 from focus order by 1').fetchall()
    with ZipFile(PACKAGE) as z:
        docs={c:list(lookup(z,c)) for c in set(r[1] for r in targets)}
    selected=wanted(targets,docs)
    check(len(targets)==22 and len(docs)==20 and len(selected)==64,'申报范围')
    check(hashlib.sha256(''.join(k+sha(ROOT/k) for k in sorted(selected)).encode()).hexdigest()=='9099913a72a2a1cdac3e1978b46d7a77ebb59dd7a3badf8a544b462f5cb6e61d','批次')
    proof=[];removed=[];lines=[]
    for r,(d,k,_,_,stamp) in sorted(selected.items()):
        p=ROOT/r;meta=p.with_suffix('.htm.json')
        check(sha(p)==read(meta)['sha256'] and read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+r,'原件')
        for f in [p,meta]:pins[str(f)]=sha(f)
        text=clean(p.read_text())
        symbols={}
        for s,c,a,b,i,route in targets:
            if not r.startswith(str(c)+'/'):continue
            hit=table(p,s)
            for x in hit:
                label=compact(x['title'])
                check(x['raw_lines'] and 'nasdaq' in x['market'].lower(),'逐行')
                what='SUBUNIT' if label.startswith('subunit') else 'UNIT' if label.startswith(('unit','newunit')) else 'SHARE' if 'ordinaryshare' in label or 'commonstock' in label else 'OTHER'
                lines.append((i,s,d,r,x['index'],what))
            symbols[s]=hit
        facts=[]
        for m in re.finditer(r'(?i)commenced (?:separate |public )?trading|began (?:separate |public )?trading|mandatorily separated|units (?:automatically )?separated|will no longer trade|commencing on [a-z]+ [0-9]|(?:trading|securities) (?:w[ae][sr]e? |will be )?suspended|(?:new )?trading symbol[s]? ',text):
            facts.append([m.start(),text[max(0,m.start()-96):m.end()+180]])
        proof.append(dict(path=r,filed=d,accepted=stamp,form=k,symbols=symbols,facts=facts))
    for s,c,a,b,i,route in targets:
        for d,k,_,r,stamp in docs[c]:
            if not (k in ('25','25-NSE') and a<=d and (date.fromisoformat(d)-date.fromisoformat(b)).days<=65):continue
            no=r.split('/')[1]
            p=RAW/'form25'/(no[:10]+'-'+no[10:12]+'-'+no[12:]+'.xml')
            desc=None
            if p.exists():
                pins[str(p)]=sha(p)
                xml=ET.parse(p)
                check(int(xml.findtext('issuer/cik'))==c and xml.findtext('exchange/cik')=='0001354457','主体')
                desc=xml.findtext('descriptionClassSecurity')
            removed.append(dict(id=i,symbol=s,path=r,date=d,accepted=stamp,description=desc,available=desc is not None))
    db.execute("create temp table covers as select unnest(?) id,unnest(?) sym,unnest(?) filed,unnest(?) rel,unnest(?) idx,unnest(?) kind",list(map(list,zip(*lines))))
    return proof,removed
def classify(db,pins):
    q=db.execute
    def facts(sql):return [list(row) for row in q(sql).fetchall()]
    refs=read(CHAIN)['source']
    ids={int(r['permaticker']):(n,r['cusips'].split()) for n,r in enumerate(raw('tickers'),2) if r['table']=='stocks'}
    q("""create temp table qq as select s.sym0,s.lo,s.hi,j.* from s join qt j on s.id=j.id
          and j.quarter_end>=s.lo and j.quarter_end<s.hi""")
    cover=[]
    for per, in q('select distinct period from qq order by 1').fetchall():
        p=QUARTERS/(per+'.txt');h=sha(p);check(h==refs[str(p)],'季度原件');pins[str(p)]=h
        body=p.read_text(encoding='ascii').splitlines()
        index={r[:9]:i for i,r in enumerate(body,1)}
        for i,lo,slot,n,rn,rm,hint in q('select id,lo,slot,line_no,source_line,removed,hint from qq where period=?',[per]).fetchall():
            row,keys=ids[i]
            check(rn==row,'主档行')
            key=keys[slot-1] if keys else None
            check(index.get(key)==n,'原始行定位')
            if not n:continue
            r=body[n-1];desc=r[40:67].strip()
            check((r[67:70]=='*D*')==rm,'删除标记')
            flag='UNIT' if re.search(r'\b(?:UNIT|UNITS|UT|UTS)\b',desc) else 'SHARE_HINT' if re.search(r'\b(?:ORD|SHS|COM|CL A|CLASS A)\b',desc) else 'OTHER'
            check((flag=='UNIT')==(hint=='UNIT'),'季度类别')
            cover.append((i,lo,slot,per,flag))
    q("""create temp table rawhint as select unnest(?) id,unnest(?) lo,unnest(?) slot,unnest(?) period,unnest(?) kind""",list(map(list,zip(*cover))))
    q("""create temp table qq1 as select j.*,k.kind,coalesce(not j.removed and not j.review and j.owners=1 and k.kind is not null,false) accepted_hint
       from qq j left join rawhint k using(id,lo,slot,period)""")
    q("""create temp table roles as with tier as (
       select id,lo,count(distinct period) filter(accepted_hint and kind='UNIT') units0,
          count(distinct slot) filter(accepted_hint and kind='UNIT') slots0,
          count(distinct period) filter(accepted_hint and kind='SHARE_HINT') shares0,
          countif(accepted_hint and kind='OTHER') unclear from qq1 group by all),
       titles as (select id,min(kind) class0,count(*) lines0,count(distinct kind) variants0 from covers group by 1)
       select s.*,o.route0,o.exposures,o.first_used,o.last_used,m.ticker,m.categories,
       coalesce(t.units0,0) unit_n,coalesce(t.shares0,0) share_n,coalesce(t.slots0,0) slot_n,coalesce(t.unclear,0) unclear_n,
       c.class0,c.lines0,c.variants0,g.status event_status,g.product_hint,g.side0,g.event_id,g.boundary,false use_allowed
       from s join scope0 o using(id,sym0,lo,hi) join master m on m.permaticker=s.id::varchar and m.price_role='stocks' and m.cik=s.company
       join intervals i on s.id=i.id and s.sym0=i.sym and s.lo=i.lo and s.hi=i.hi
       left join tier t on t.id=s.id and t.lo=s.lo
       left join titles c on c.id=s.id and s.unmarked>0 and o.route0<>'PRIOR_QUEUE'
       left join seg g on g.id=s.id and g.sym=s.sym0 and g.lo=s.lo and g.hi=s.hi""")
    check(facts("select count(*),count(distinct (id,lo)),count(distinct id),sum(exposures),countif(unit_n>0 and share_n>0) from roles")==[[108,108,94,76414,0]],'分母')
    q("""create temp table daily as select r.id,r.sym0,r.lo,r.hi,r.ticker,c.d,p.date is not null found,try_cast(p.volume as double)=0 zero_v,
      p.volume as raw_volume,false eligible from roles r join cal c on c.d>=r.lo and c.d<r.hi and c.d<='2026-01-02'
       left join prices p on p.ticker=r.ticker and p.date=c.d""")
    check(not q("select 1 from daily group by id,d having count(*)>1 limit 1").fetchall(),'价格多解')
    q("""create temp table transitions as select r.id,r.sym0,r.lo,r.hi,r.ticker,r.company,i.id other_id,i.lo other_lo,i.hi other_hi,
       m.cik other_company,case when i.id<>r.id and i.sym=r.sym0 then 'SAME_SYMBOL'
          when i.lo=r.hi then 'NEXT' else 'PREVIOUS' end neighbor,i.sym neighbor_symbol,
       false eligible from roles r join intervals i on (r.sym0=i.sym and i.id<>r.id) or
            (r.id=i.id and (r.lo=i.hi or r.hi=i.lo)) join master m on i.id::varchar=m.permaticker and m.price_role='stocks'""")
    q("""create temp table edge0 as select s.id,s.sym0,i.sym,p.d,p.asof_day,p.monthly,p.cutoff_utc,
         'TERMINAL_ALIAS_REVIEW' flag,false eligible from focus s join intervals i on s.id=i.id and s.hi=i.lo and i.sym=s.sym0||'1'
         join panel p on i.id=p.id and p.asof_day>=i.lo and p.asof_day<i.hi""")
    check(facts('select count(*),count(distinct id) from edge0')==[[5,4]],'尾部')
    q("""create temp table absent as select c.d, p.date is not null found, a.date is not null parent_found,
      exists(select 1 from intervals i where i.sym='ATSPT' and i.lo<=c.d and i.hi>c.d) linked,false eligible
       from cal c left join prices p on p.ticker='ATSPT' and p.date=c.d
       left join prices a on a.ticker='SOUN' and a.date=c.d where c.d between '2021-04-14' and '2021-04-25'""")
    check(facts('select count(*),countif(found),countif(linked),countif(parent_found) from absent')==[[8,0,0,8]],'子单位区间')
    return dict(buckets=facts("""select route0,count(*),sum(exposures),countif(unit_n>0),countif(share_n>0),countif(unit_n=0 and share_n=0)
       from roles group by 1 order by 1"""),daily=facts("select count(*),countif(found),countif(zero_v) from daily"),
       edges=facts("select neighbor,count(*),countif(company=other_company) from transitions group by 1 order by 1"),
       docs=facts("select class0,count(*),sum(exposures),sum(lines0) from roles where class0 is not null group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);proof,removed=sources(db,pins);stats=classify(db,pins)
        check(any(any('April 14, 2021' in s and 'ATSPT' in s for _,s in r['facts']) for r in proof if r['filed']=='2022-03-09'),'子单位原件')
        files=persist(db,Path(tmp),[('季度回核','qq1','id,lo,slot,period'),('全部区间','roles','id,lo'),('封面证据','covers','id,rel,idx'),
           ('交易日','daily','id,d'),('前后代码','transitions','id,lo,other_id,other_lo,neighbor_symbol'),('末段','edge0','id,d,monthly'),('子单位缺口','absent','d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,proof=proof,removed=removed,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
