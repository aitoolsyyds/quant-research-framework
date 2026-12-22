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
from sec_unit_history import ROOT,PACKAGE,RECEIPT,lookup,ZipFile,fetch
from sec_unit_segments_check import REPORT as VALID
from sec_unit_batch import REPORT as B,receipt,NAMES
from sec_units_review import table,Cover,compact
from collections import Counter
def choose(db):
    for p,n,v in [(VALID,'剩余风险','rest'),(B,'证据跨度','s'),(receipt(NAMES),'反向全表','inv')]:
        f=p.parent/(n+'.parquet')
        check(sha(f)==read(p)['files'][f.name],'清单')
        db.read_parquet(str(f)).create_view(v)
    return db.execute("""with base as (select i.id,i.sym0,i.adsh,i.company,i.day0::varchar day0,i.anchor,i.title0,
      regexp_matches(lower(trim(i.title0)),'^(new +|sub)?units?([:,. (]|$)') unit0
      from inv i join s on i.id=s.id and i.sym0=s.sym0 and i.lo=s.lo and i.hi=s.hi
      where s.unmarked>0 and s.review0='MIXED' and (i.in_day or i.in_month) and i.id_state='MATCH'
       and i.id in (select id from rest)), grouped as (
      select *,countif(unit0) over(partition by id) unit_n,countif(not unit0) over(partition by id) other_n,
       row_number() over(partition by id,unit0 order by day0,adsh,anchor) rn,
       row_number() over(partition by id,unit0 order by day0 desc,adsh desc,anchor desc) rr from base)
      select * from grouped where unit0=(unit_n<other_n) or rn=1 or rr=1 order by id,day0,adsh,anchor""").fetchall()
def index(wanted):
    keys={(r[2].replace('-',''),int(r[3])) for r in wanted}
    with ZipFile(PACKAGE) as z:
        files={(r[3].split('/')[1],c):r[3] for c in {x[1] for x in keys} for r in lookup(z,c) if (r[3].split('/')[1],c) in keys}
    check(keys==files.keys(),'原件定位')
    return files
DEST=OUT/'申报股类冲突'
REPORT=DEST/'代码与展示行交叉复核.json'
POLICY=dict(BASE,目标='区分可见证券代码与申报标签差异、同码多类别及同代码跨文件矛盾。按复验工作量安排其余证券。',
 范围='本次未解决的22个编号，混合类别8个编号。对每个混合段抽出全部少数类别和多数类别首次、末次两个对照。标注实际申报点的反例，不给整段授予资格。',
 输入='历史全段观察、30包反查、原件目录与申报文件。SEC 标签、可见行和数值数据集同源，不计独立来源。',
 判断规则='对比同一行完整代码、标签、标题及同主体其他证券，保留标点和内部空格。同码不同证券继续隔离。首末对照一致不能替代整个期间的证明。',
 输出='34份原件的复核证据、八个冲突段的处理类型、22个标识按用途的待核范围。没有覆盖原证券主档。',
 业务边界='只用于核验定位，不能用报告的多数票修正或推断历史交易状态，不能以当日无申报补齐历史身份。',
 独立验收='两个解析器重建同行，另逐个读取TradingSymbol内嵌值，对照先前首末抽查。每个剩余用途键进入且只进入一类。')
from sec_units_review import REPORT as SAMPLE
def init(db):
    pins={}
    for f,h,n in [(VALID,'d4a3eb4e852c859864761c711c7effb6406af93154c7d7204555a2899f56a1e7','剩余风险'),
                  (B,'160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe','证据跨度'),
                  (receipt(NAMES),'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910','反向全表'),
                  (SAMPLE,'3f1bf5019c9e5a84807b1338ca1f0f350e857cef150af2f6789724c6828c53cc',None)]:
        check(sha(f)==h,'输入版本')
        pins[str(f)]=h
        if n:pins[str(f.parent/(n+'.parquet'))]=read(f)['files'][n+'.parquet']
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'SEC')
    pins[str(PACKAGE)]=sha(PACKAGE);pins[str(RECEIPT)]=sha(RECEIPT)
    wanted=choose(db);files=index(wanted)
    check(len(wanted)==len(files)==34,'冲突样本')
    proof=[]
    prior={(r['adsh'],r['symbol']):r for r in read(SAMPLE)['proof']}
    for i,s,a,c,d,anchor,title,u,nu,no,rn,rr in wanted:
        rel=files[a.replace('-',''),int(c)];p=ROOT/rel;meta=p.with_suffix('.htm.json')
        check(sha(p)==read(meta)['sha256'] and read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'原文')
        pins[str(p)]=sha(p);pins[str(meta)]=sha(meta)
        b=p.read_text()
        symbols=[clean(j[1]) for j in re.finditer(r'(?is)<ix:nonnumeric[^>]*name="dei:TradingSymbol"[^>]*>(.*?)</ix:nonnumeric>',b)]
        hit=table(p,s)
        check(hit and all(x['raw_lines'] for x in hit),'同行')
        if (a,s) in prior:
            check([r['cells'] for r in prior[a,s]['rows']]==[r['cells'] for r in hit],'先前抽核一致')
        parser=Cover();parser.feed(b);parser.close()
        others=[l for n,l in parser.out if n<60 and len(l)==3 and 'nasdaq' in l[-1].lower() and l[1]!=s]
        kinds={('UNIT' if compact(r['title']).startswith(('unit','subunit','newunit')) else 'SHARE'
             if re.search('ordinaryshare|commonstock',compact(r['title'])) else 'OTHER') for r in hit}
        check('OTHER' not in kinds and nu!=no,'边界')
        tagged='UNIT' if u else 'SHARE'
        if len(kinds)>1:route='SAME_SYMBOL_CONFLICT'
        elif tagged in kinds:route='DISPLAY_AGREES'
        elif u and symbols.count(s)>=2 and any(z[1].startswith(s+' ') and compact(z[0]).startswith('unit') for z in others):
            route='TRUNCATED_SYMBOL'
        else:route='TITLE_ROW_CONFLICT'
        proof.append(dict(id=i,symbol=s,adsh=a,company=c,date=d,anchor=anchor,title=title,source=rel,disputed=u==(nu<no),
            tagged=tagged,visible=sorted(kinds),route=route,prior=(a,s) in prior,exact=hit,other_rows=others,inline_symbols=symbols,eligible=False))
    return pins,proof
def assess(db,proof):
    queue=[]
    for i in sorted({x['id'] for x in proof}):
        group=[x for x in proof if x['id']==i]
        controls=[r for r in group if not r['disputed']]
        check(len(controls)==2 and all(r['route']=='DISPLAY_AGREES' for r in controls) and controls[0]['visible']==controls[1]['visible'],'对照')
        routes={r['route'] for r in group if r['disputed']}
        check(len(routes)==1,'分层')
        tag=next(iter(routes))
        if tag=='DISPLAY_AGREES':tag='CROSS_FILE_CONFLICT'
        if tag in ('TRUNCATED_SYMBOL','TITLE_ROW_CONFLICT'):
            check(all(r['visible']==controls[0]['visible'] for r in group),'可见行')
        queue.append((i,tag,len(group)-2))
    q=db.execute
    def facts(sql):return [list(x) for x in q(sql).fetchall()]
    q("create temp table mixed as select unnest(?) id,unnest(?) issue,unnest(?) rare",list(map(list,zip(*queue))))
    q("""create temp table route as select r.*,coalesce(m.issue,r.route0) review_reason,
       m.rare from rest r left join mixed m using(id)""")
    check(facts("select count(*),count(distinct (id,d,purpose)),count(distinct id),countif(delta is not null),countif(eligible) from route")==[[19308,19308,22,378,0]],'分母')
    check(facts("select count(*) from route where (review_reason='MIXED_CHECK' or (rare is not null and route0<>'MIXED_CHECK'))")==[[0]],'范围')
    q("""create temp table totals as select id,sym0,review_reason,count(*) inputs,min(asof_day) first_day,max(asof_day) last_day,
      countif(delta is not null) filings,countif(prev_window) already_window,countif(purpose='MOM12_1') months0,
      countif(purpose='ROC10') days0,false eligible from route group by all""")
    v=Counter(r['route'] for r in proof if r['disputed'])
    check(v=={'TRUNCATED_SYMBOL':4,'TITLE_ROW_CONFLICT':7,'SAME_SYMBOL_CONFLICT':1,'DISPLAY_AGREES':6},'反例')
    return dict(rare=dict(v),prior=sum(r['prior'] for r in proof),summary=facts('select review_reason,count(*),sum(inputs),sum(filings) from totals group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,proof=init(db);stats=assess(db,proof)
        files=persist(db,Path(tmp),[('逐项归类','route','id,d,purpose'),('核验顺序','totals','inputs desc,id')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,proof=proof,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
