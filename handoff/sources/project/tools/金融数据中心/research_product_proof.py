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
from research_product_classes import REPORT as PRODUCT,FROM,CHAIN,QUARTERS,NAMES,sources
from sec_class_ledger import ROOT,lookup,table
from sec_notes_partition import report
DEST=OUT/'产品原件交叉'
REPORT=DEST/'按日期与证券逐项对照.json'
POLICY=dict(BASE,目标='独立重读产品性质线索，区分直接上市普通股、存托凭证、普通合伙单位与可分离证券，保留冲突的同码和发行人。',
 范围='三十期申报原始文本摘录和全部候选对照，另冻结十三份高影响、标题异常、多证券及正常对照HTML原件。',
 输入='原件位置、证券标题、交易代码、市场、申报日期、主体目录、二十四期季度证券记录和各自摘要。',
 判断规则='同一申报的同一上下文三项齐全才可归属。原件可见交易行、脚注与结构化标签分开，不能把普通股字样或其他代码的存托股份错认成交易证券。',
 业务边界='申报受理时间不是供应商到达时间。单份文件只核当次陈述。原件和标签同源。季度证据仅在实际命中、标识唯一且无版本风险时参与交叉。',
 输出='每项的原件位置、申报日期和类别，分层抽查原件及冲突，保留原始标题。',
 独立验收='逐行重建证券、标题和场所，核实高影响例外和普通股反例，每种证券的归属均可定位。')
def init(db):
    pins={}
    sources(db,pins,[(PRODUCT,'b6275f8a39eec1c8cac237b449f5716a52402735f1dc8c6d7851730eeb1363b3',[('申报标题','t'),('证据区间','g'),('季度类别','qt')])])
    archives=read(FROM)['source']
    def add(p,h):
        check(sha(p)==h,'输入 '+p.name);pins[str(p)]=h
    add(FROM,'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910')
    parts=[report(n) for n in NAMES]
    for r in parts:add(r,archives[str(r)])
    for k,name in [('申报','master0'),('原文','txt')]:
        paths=[]
        for r in parts:
            f=r.parent/(k+'.parquet');add(f,read(r)['files'][f.name]);paths.append(str(f))
        db.read_parquet(paths,hive_partitioning=False).create_view(name)
    add(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    add(PACKAGE,read(RECEIPT)['digest'])
    sample=db.execute("""with chosen as (select *,row_number() over(partition by sym order by dt,adsh,anchor) as rn from t where
    (sym='DMLP' and kind='OTHER') or (sym in ('CNTA','VRNA','CNTB') and kind='BASE_SHARE') or (sym in ('MNSB','IXHL') and kind='REVIEW') or (sym in ('RCEL','BGNE','ADAP') and kind='ADS') or (sym in ('ARLP','CHNGU','MMLP','PAA') and kind in ('UNIT','EQUITY_UNIT','PARTNER')))
    select sym,adsh,company,form,dt from chosen where rn=1 order by sym<>'DMLP',sym""").fetchall()
    q=db.execute
    check(len(sample)==13,'样本')
    q("""create temp table observed(sym varchar,adsh varchar,company varchar,form0 varchar,day0 varchar,path0 varchar,
      accepted varchar,rows0 varchar,ref0 varchar,finding varchar,eligible boolean)""")
    with ZipFile(PACKAGE) as z:
        for s,a,c,k,dt in sample:
            item,=[v for v in lookup(z,int(c)) if v[3].split('/')[1]==a.replace('-','')]
            p=ROOT/item[3];m=p.with_suffix(p.suffix+'.json');b=read(m)
            add(p,b['sha256']);add(m,sha(m))
            check(b['url']=='https://www.sec.gov/Archives/edgar/data/'+item[3] and b['bytes']==p.stat().st_size and item[1]==k
               and datetime.fromisoformat(item[4]).utcoffset() is not None,'原件链接')
            visible=table(p,s);x=clean(p.read_text())
            check(visible and all('nasdaq' in r['market'].lower() for r in visible),'交易所 '+s)
            ts=[v['title'].lower() for v in visible]
            ref=''
            if s=='MNSB':
                other=table(p,'MNSBP')
                check(ts==['common stock'] and len(other)==1 and 'depositary' in other[0]['title'].lower() and 'preferred' in other[0]['title'].lower(),'同行错码')
                ref=json.dumps(other,ensure_ascii=False);finding='OTHER_SYMBOL_PREFERRED'
            elif s=='CNTA':
                pos=x.index('Not for trading, but only in connection with the listing of the American Depositary Shares')
                check(len(ts)==2 and ts[0].startswith('ordinary') and ts[1].startswith('american depositary') and '*' in visible[0]['market'],'仅供登记')
                ref=x[pos:pos+135];finding='ADS_REGISTRATION_FOOTNOTE'
            elif s=='VRNA':
                pos=x.index('The ordinary shares are represented by American Depositary Shares')
                check(len(ts)==1 and ts[0].startswith('ordinary') and '*' in ts[0],'关联脚注')
                ref=x[pos:pos+145];finding='ORDINARY_REPRESENTED_BY_ADS'
            elif s in ('CHNGU','PAA','ARLP','MMLP','DMLP'):
                check(len(ts)==1 and 'units' in ts[0],'单位')
                finding='UNIT_CONFIRMED'
            elif s=='CNTB':
                check(len(ts)==1 and ts[0].startswith('ordinary shares'),'变更反例')
                finding='ORDINARY_BOUNDARY_REVIEW'
            else:
                check(len(ts)==1 and 'american depositary shares' in ts[0],'存托证券')
                finding='ADS_DECLARED'
            q('insert into observed values (?,?,?,?,?,?,?,?,?,?,false)',[s,a,c,k,dt,item[3],item[4],json.dumps(visible,ensure_ascii=False),ref,finding])
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table originals as select z.* from txt z semi join (select distinct adsh from t) v using(adsh)
       where z.tag in ('Security12bTitle','SecurityExchangeName','TradingSymbol')""")
    q("""create temp table reassembled as with raw0 as (
       select adsh,version,ddate,qtrs,dimh,dimn,coreg,context,min(line0) line_anchor,
       max(value) filter(tag='TradingSymbol') code0,max(value) filter(tag='Security12bTitle') name0,
       max(value) filter(tag='SecurityExchangeName') market0,count(distinct tag) nt,count(*) n0
       from originals group by all)
      select t.*,b.accepted,b.line0 submission_line,a.line_anchor,a.code0,a.name0,a.market0,a.nt,a.n0,
       o.finding,case when t.id_state<>'MATCH' then 'IDENTITY'
         when o.finding='UNIT_CONFIRMED' then 'UNIT'
         when regexp_matches(lower(a.name0),'^american *deposit[oa]ry *(share|receipt)') then 'ADS'
         when regexp_matches(lower(a.name0),'^common *unit|tangible equity unit|^units?.*limited partner') then 'UNIT'
         else 'OTHER' end independent_role
       from t join master0 b on t.adsh=b.adsh and t.company=b.company and t.form=b.form and t.dt=b.accepted::date::varchar
       left join raw0 a on a.adsh=t.adsh and a.line_anchor=t.anchor and a.context is not distinct from t.context
       left join observed o on o.sym=t.sym and o.adsh=t.adsh and o.company=t.company""")
    check(facts("select count(*) from reassembled")==facts("select count(*) from t"),'原始候选')
    check(facts("""select count(*) from reassembled where id_state='MATCH' and (nt is distinct from 3 or code0 is distinct from sym
       or name0 is distinct from title0 or market0 is distinct from venue0 or company is distinct from cik)""")==[[0]],'上下文')
    check(facts("""select count(*) from reassembled a join g using(id,sym,lo,hi) where route0 like '%BOTH'
       and (independent_role<>if(g.ads_n>0,'ADS','UNIT') or market0<>'NASDAQ' or n0<>3)""")==[[0]],'双证据')
    q("""create temp table control as select o.sym,o.adsh,o.finding,count(*) entries,
       countif(v.name0 is distinct from v.title0) different,countif(v.independent_role='UNIT') units,
       countif(v.independent_role='ADS') ads,false eligible from observed o join reassembled v using(adsh,sym) group by all""")
    check(facts("select count(*),countif(eligible) from control")==[[13,0]],'样本覆盖')
    return dict(covers=facts("select finding,count(*) from observed group by 1 order by 1"),
       counts=facts("""select id_state,count(*),countif(nt=3),countif(n0=3) from reassembled group by 1 order by 1"""),
       verified=facts("""select independent_role,count(*),count(distinct a.adsh),count(distinct a.id)
       from reassembled a join g using(id,sym,lo,hi) where route0 like '%BOTH' group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原件展示','observed','sym,adsh'),('上下文核证','reassembled','id,lo,dt,adsh,anchor'),('原件反例','control','sym,adsh')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
