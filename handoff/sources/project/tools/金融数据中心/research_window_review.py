"""Materialize a read-only evidence index for quarterly inputs. No model access or fallback."""
import json,sys
from research_revision_proof import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as EX,DEST as E,GRAPH,STRICT,plain)
from research_revision_links import REPORT as FILES
from research_window_raw import REPORT as RAW,ORIGINAL
from research_statement_review import lookup as previous
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'月末复核总索引'
REPORT=DEST/'窗口复核入口.json'
POLICY=dict(BASE,目标='聚合毛利资产窗口问题。保留没有命中原通知的时段。按已核口径递推同申报中被常规金额核对漏掉的字段。',
 输入='D002、D005原始定位验证、季度与年度、申报差异、截止分离及原件定位。只读使用已绑定核验结果。',
 判断规则='各类线索允许重叠。按证券及真实观察日去重，保留旧通知、季度、变动、币种及窗口信息。没有命中不构成资格。',
 输出='复核入口及按档金额明细。补查PAE同档年度字段。保留原金额、修订标签、独立推算与版本。无原始依据不提供更正。',
 独立验收='原始键集合与观察标记双向核对。核错版本、用途、日期、未登记时点、同源口径及当时证据不足的案例。',
 完成条件='所有有值观察均有核查状态。全部命中可逐月定位。不得以此入口授权训练或直接读取作交易输入。')
PINS={ORIGINAL:'4f9cfc3a4083dab4a439211df122fa6ad72f5add1253362a9b5352ec5c7c1f79',
 RAW:'3f5fc55ad8490f2bae43c96278c30601a2649901e44e606f568cd83ba18412c4',
 FILES:'a3be174138ac144a07ec85b63f47fd5f4e2857e33438e6f1445940b56ec26f9b',
 STRICT:'79a19a3b9a0ac6c8604ecf0b4fb8f012236b0b16f2f532c2a712f6a4e93ebaa5',
 GRAPH:'587d0e30686a6397f864bbf26b4eb12460e0e82bd9ed34a548759febf41d6121',
 EX:'2f6f160d88b6cc8430ea43cb0d2e3232ee0c7365df3200ac353a43fffee96a82'}
def bind(db):
    pins={}
    for p,h in PINS.items():
        doc=read(p)
        check(sha(p)==h and doc['version']==RULE and doc['snapshot']==V and doc['manual']==VERSION and not doc['eligible'],'上游')
        pins[str(p)]=h
        for k,digest in doc['files'].items():
            src=p.parent/k
            check(sha(src)==digest,'文件')
            pins[str(src)]=digest
    for n,f in [('base',ORIGINAL.parent/'逐月控制'),('window_values',ORIGINAL.parent/'滚动核对'),
       ('links',ORIGINAL.parent/'原报复用'),('origin',RAW.parent/'原始行号'),('audit',GRAPH.parent/'期间核对'),
       ('revisions',E/'修订影响'),('secsource',GRAPH.parent/'原始事实')]:
        db.read_parquet(str(f)+'.parquet').create_view(n)
    return pins
def consolidate(db,pins):
    q=db.execute
    p,=q("""select distinct file from revisions where acc='0001720821-21-000075' and file is not null""").fetchall()
    p=Path(p[0]);pins[str(p)]=read(EX)['source'][str(p)]
    check(sha(p)==pins[str(p)],'申报原件')
    text=plain(p.read_text())
    check('Year Ended December 31, 2020 As filed Restatement adjustments As Restated Revenues $ 2,714,628 $ — $ 2,714,628 Cost of revenues 2,098,153 — $ 2,098,153 Selling, general and administrative expenses 498,827 — 498,827 Amortization of intangible assets 34,154 — 34,154 Total operating expenses 2,631,134 — 2,631,134 Program profit 83,494 — 83,494' in text,'年度列')
    check((2714628-2098153)*1000==616475000 and (616475-498827-34154)*1000==83494000,'年度口径')
    check(q("""select distinct r.ticker,r.dim,r.original,r.revised,r.restated,l.revenue,l.cor from revisions r join links l using(idx)
       where r.acc='0001720821-21-000075' and r.idx=2237523""").fetchall()==
         [('PAE','ARY','616475000','83494000','616475000','2714628000','2098153000')],'年度复算')
    q("""create temp table final_fields as select * exclude(interpretation,derived_gp,file),
      if(idx=2237523 and acc='0001720821-21-000075','PROGRAM_PROFIT_EXCLUDES_MORE',interpretation) interpretation,
      if(idx=2237523 and acc='0001720821-21-000075','616475000',derived_gp) derived_gp,
      if(idx=2237523 and acc='0001720821-21-000075',?,file) file from revisions""",[str(p)])
    q("""create temp table summary as with f as (
       select security_id,d,count(distinct acc) doc_count,
        bool_or(interpretation in ('PROGRAM_PROFIT_EXCLUDES_MORE','PRODUCT_ONLY','SEGMENT_EXCLUDES_DIRECT_COSTS')) definition_review
        from final_fields group by 1,2)
       select b.*,coalesce(f.definition_review,false) definition_review,a.state cutoff_scope,
        h.state later_scope,(b.prior_notice or b.transition_risk or b.duration_risk or b.result='DIFFERENT' or b.currency_review) needs_review
       from base b left join f using(security_id,d)
        left join audit a on a.security_id=b.security_id and a.d=b.d and a.mode0='RECEIPT_CUTOFF'
        left join audit h on h.security_id=b.security_id and h.d=b.d and h.mode0='RETROSPECTIVE'""")
    check(q("""select count(*),count(distinct(security_id,d)),countif(needs_review),countif(eligible),
       count(cutoff_scope),count(later_scope),countif(amended and not needs_review) from summary""").fetchall()==
       [(210700,210700,6202,0,146,146,0)],'总范围')
    check(not q("""select security_id,d from final_fields except select security_id,d from summary where needs_review""").fetchall(),'修订遗漏')
    return dict(reviews=[list(r) for r in q("""select interpretation,count(distinct(acc,idx,field)),count(distinct acc),
       count(distinct(security_id,d)),count(distinct(security_id,d)) filter(where direct) from final_fields group by 1 order by 1""").fetchall()],
       scope=list(q("""select count(*),countif(prior_notice or transition_risk or duration_risk),
        countif(result='DIFFERENT' and not (prior_notice or transition_risk or duration_risk)),
        countif(currency_review and result!='DIFFERENT' and not (prior_notice or transition_risk or duration_risk)),
        countif(definition_review) from summary where needs_review""").fetchall()[0]))
def lookup(kind,snapshot,sid,d):
    base=previous(kind,snapshot,sid,d)
    guard(DEST)
    receipt=read(REPORT)
    check(receipt['program']==sha(SCRIPT) and receipt['plan']==sha(PLAN) and receipt['snapshot']==V and
       receipt['version']==RULE and receipt['manual']==VERSION and all(sha(DEST/k)==v for k,v in receipt['files'].items()),'索引')
    with connect() as db:
        bind(db)
        db.read_parquet(str(DEST/'月末索引.parquet')).create_view('summary')
        db.read_parquet(str(DEST/'修订口径.parquet')).create_view('final_fields')
        result=dict(eligible=False,applied=False,review_only=True,evidence=str(REPORT),detail=base)
        for name,s in [('month','select * from summary where security_id=? and d=?'),
           ('references',"""with r as (select security_id,d,dim,unnest(ids) idx from window_values where security_id=? and d=?)
              select r.*,l.day0,l.reportperiod,l.currency,l.cur,l.same_values,o.master_row,o.ar_row,o.mr_row,o.art_row
              from r join links l using(idx) join origin o on o.idx::bigint=l.idx order by l.reportperiod,r.dim"""),
           ('windows','select * from audit where security_id=? and d=? order by mode0'),
           ('revision','select * from final_fields where security_id=? and d=? order by acc,idx,field,pos')]:
            rows=db.execute(s,[sid,d]).fetchall()
            result[name]=[dict(zip([f[0] for f in db.description],row)) for row in rows]
        result['state']='OUTSIDE_FINITE_PANEL' if not result['month'] else (
          'REVIEW' if result['month'][0]['needs_review'] else 'NO_TRIGGER')
        return result
def test():
    def probe(k,d):
        r=lookup('GP_AT',V,'SHARADAR:'+k,d)
        check(not r['eligible'] and not r['applied'],'不得授权')
        return r
    p=probe('115428','2021-05-28')
    check(p['revision'][0]['derived_gp']=='616475000' and p['month'][0]['definition_review'],'同档漏项')
    check(probe('199086','2022-05-31')['revision'][0]['derived_gp']=='69799000','分部口径')
    p=probe('633408','2022-12-30')
    check(len(p['references'])==4 and [r['state'] for r in p['windows']]==['NO_PATH','CONFLICT'],'未来列')
    check(probe('110814','2025-02-28')['state']=='REVIEW','同日滚动')
    check(probe('633408','2022-12-31')['state']=='OUTSIDE_FINITE_PANEL','日期')
    for kind,snap in [('ROC10',V),('GP_AT','unknown')]:
        try:lookup(kind,snap,'SHARADAR:633408','2022-12-30')
        except ValueError:continue
        raise AssertionError('版本')
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);stats=consolidate(db,pins)
        files=persist(db,Path(tmp),[('月末索引','summary','security_id,d'),('修订口径','final_fields','security_id,d,acc,idx,field,pos')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
    test()
    print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    if len(sys.argv)==5:print(json.dumps(lookup(*sys.argv[1:]),ensure_ascii=False))
    else:
        check(len(sys.argv)==1,'用途、版本、永久证券编号及观察日')
        with external_output_lock(M/'试点原行回查.lock'):run()
