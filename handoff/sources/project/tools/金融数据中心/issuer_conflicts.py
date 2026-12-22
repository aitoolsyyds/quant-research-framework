"""Check retained issuer metadata in both directions. Do not turn candidate filing dates into listing intervals."""
from collections import Counter
from pathlib import Path
import tempfile
from center import M,V,guard,check,read,sha,external_output_lock
from governance import RULE,PLAN,WORK
from evidence import save_new
from normalize import connect
from issuer_evidence import OUT as SRC,PRE,holders
from security_timeline import FILES

SCRIPT=Path(__file__)
OUT=WORK/'证券身份冲突核验'/sha(SCRIPT)[:16]
ROOT=OUT/'交叉'
RULES={
'目标':'按同一申报号交叉核对发行人时点，排查同一代码对应不同申报人的冲突及合并前后错配。',
'范围':'所有目标发行人、实际取得的 SEC 原表单索引、旧版申报索引、全体目录及全部身份候选。',
'业务边界':'发行人档案和公司证券目录都是 SEC 同源。目录时间不同，未证明当时的流通类别和会计主体。',
'输入':'分片受控归档、原申报表单索引、交易所和发行人目录、永久证券及合并变动分段。',
'输出':'旧版交集、重要申报定位、未取得原件、接收时间、跨主体申报、现行代码冲突与证券级风险索引。',
'判断规则':'按 CIK 及申报号核历史线索。主体仅用于候选。对申报时点异常或仅主体匹配的记录不自动确定归属。',
'核验依据':'各分片 CRC、哈希、原始行号、旧版逐行比对、两个来源的证券标识集合。',
'容差':'标识与日期逐值比较。原始提交和接收时间分别保留。范围外资料单列不截断。',
'异常分类':'代码对应其他主体、同一主体多个证券、同一申报关联多个 CIK、缺历史、原始日期异常以及已公开时点不可证。',
'修复方法':'按精确申报号查原文与修订、并购协议、证券类别及交易所变更时间，独立复验后再改身份关联。',
'修复边界':'不得根据证券目录与公司档案两票胜出修改 CIK。不得把新会计主体前身报表映射到旧证券。',
'关联影响':'B03、B04、Q03、Q04、Q13、Q14、Q19、Q22。主档变化触发历史用途重验。',
'独立验收':'旧版每个事件与全档原始索引双向逐键对照，回查所有冲突和候选缺口，检查时间格式和归属数。',
'失败恢复':'来源分片变化停止复用。临时目录写全后整体改名，不修改主档。',
'完成条件':'每个候选均可追溯且所有未核实关联受限。正式使用仍需独立原件和历史时点。',
'持续维护':'按批次增量查新旧主体变化及修订，保留旧代码的适用范围。'}

def attach(db):
    ids,cfg=holders(db)
    p=SRC/'发行人索引.json'
    cert=read(p)
    check(cert['rule']==sha(SRC/'规则.json') and cfg==read(SRC/'规则.json'),'EDGAR scope')
    members=[]
    for k,h in cert['parts'].items():
        a=SRC/k/'回读.json'
        r=read(a)
        check(sha(a)==h and all(sha(a.parent/f)==v for f,v in r['files'].items()),'filing evidence')
        members.extend(r['ids'])
    check(ids==members,'issuer scope')
    for t in ('profiles','filings'):
        db.read_parquet([str(SRC/k/(t+'.parquet')) for k in cert['parts']],hive_partitioning=False).create_view(t)
    for t in ('periods','company_check','candidates','collisions','restrictions'):
        f=FILES/(t+'.parquet')
        check(sha(f)==read(FILES/'区间.json')['files'][f.name],'timeline drift')
        db.read_parquet(str(f),hive_partitioning=False).create_view(t)
    check(db.sql("select cik from profiles order by cik").fetchall()==[(c,) for c in ids],'issuer ids')
    db.execute("""create temp table previous as select * from read_csv(?,all_varchar=true,header=true,
                  nullstr='__absent__')""",[str(PRE)])
    return dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=RULES,
             previous=sha(PRE),index=sha(p),master=sha(FILES/'区间.json'))

def build(db,folder):
    db.execute("""create temp table notices as select *,
       contains(','||replace(items,' ','')||',',',3.01,') and form in ('8-K','8-K/A') listing_item,
       contains(','||replace(items,' ','')||',',',4.02,') and form in ('8-K','8-K/A') reliability_item,
       form in ('CERTNAS','8-A12B','8-A12B/A') registration_item,
       regexp_matches(replace(items,' ',''),'(^|,)(2\\.01|5\\.01|5\\.06)(,|$)') and form in ('8-K','8-K/A') transition_item,
       try_cast(acceptanceDateTime as timestamptz) as accepted_utc,
       null::timestamptz as vendor_first_available,
       count(*) over(partition by accessionNumber) shared_with, false as release_allowed from filings""")
    check(db.sql("""select count(*)=count(distinct (cik,member,ordinal)) and
                count(*)=(select sum(rows_selected::bigint) from profiles) from notices""").fetchall()==[(True,)],'all filings')
    left="""select issuer_cik,accession,form,filing_date,report_date,acceptance_at_utc,items,primary_document,metadata_source_member
             from previous"""
    right="""select cik,accessionNumber,form,filingDate,reportDate,acceptanceDateTime,items,primaryDocument,member
             from notices where (listing_item or reliability_item or registration_item)"""
    db.execute('create temp table old_only as '+left+' except all '+right)
    db.execute('create temp table fresh_only as '+right+' except all '+left)
    db.execute("""create temp table shared as select accessionNumber,count(distinct cik) parties,
                   list(cik order by cik) issuers from notices group by 1 having count(*)>1""")
    db.execute("""create temp table conflicts as select c.*,a.status as directory_record,b.status as vendor_record,
         list_contains(cast(a.symbols::json as varchar[]),company_symbol) as directory_symbol_present,
         list_contains(cast(b.symbols::json as varchar[]),company_symbol) as vendor_symbol_present,
         a.name as directory_name,b.name as vendor_name, 'E' as association_state, false as replace_allowed
         from company_check c left join profiles a on c.company_cik=a.cik left join profiles b on c.issuer_cik=b.cik
         where grade='CIK_CONFLICT'""")
    db.execute("""create temp table risk as with signals as (
         select cik,count(*) filings,count(*) filter(registration_item) registration,
          count(*) filter(listing_item) listing_notices,count(*) filter(reliability_item) reconsider,
          count(*) filter(transition_item) possible_transition,count(*) filter(shared_with>1) cross_issuer,
          min(accepted_utc) first_candidate,max(accepted_utc) last_candidate from notices group by 1),
        a as (select security_id,count(*) forms,count(*) filter(date_warning) order_issues from candidates group by 1),
        b as (select security_id,countif(transition<>'') breaks,countif(issue<>'') errors from periods group by 1),
        c as (select security_id,count(*) conflicts from conflicts group by 1),
        d as (select sid from collisions union select other from collisions)
        select m.security_id,m.ticker,m.permaticker,m.cik,m.cik_size,m.classes,p.status,
            s.* exclude(cik),a.forms,a.order_issues,b.breaks,b.errors,c.conflicts,d.sid is not null as overlapping,
            m.price_role is null as no_price_history,
            case when m.classes<>1 or c.conflicts>0 or b.errors>0 or d.sid is not null then 'E' else 'P' end as link_state,
            false as release_allowed
        from master m left join profiles p on m.cik=p.cik left join signals s on m.cik=s.cik
          left join a on m.security_id=a.security_id left join b on m.security_id=b.security_id
          left join c on m.security_id=c.security_id left join d on m.security_id=d.sid""")
    check(db.sql("""select count(*)=count(distinct security_id) and count(*)=(select count(*) from master)
            and countif(release_allowed)=0 from risk""").fetchall()==[(True,)],'security population')
    summary={}
    for name in ('old_only','fresh_only','conflicts','shared','risk','notices'):
        p=folder/(name+'.parquet')
        db.execute('copy '+name+' to ? (format parquet,compression zstd)',[str(p)])
        db.read_parquet(str(p),hive_partitioning=False).create_view('replay',replace=True)
        for a,b in [(name,'replay'),('replay',name)]:
            check(not db.sql('select * from '+a+' except all select * from '+b+' limit 1').fetchall(),'roundtrip '+name)
        summary[name]=db.sql('select count(*) from '+name).fetchall()[0][0]
    summary['previous']=db.sql('select count(*) from previous').fetchall()[0][0]
    summary['disputed']=db.sql("select count(*) from risk where link_state='E'").fetchall()[0][0]
    summary['acceptance_absent']=db.sql('select count(*) from notices where accepted_utc is null').fetchall()[0][0]
    summary['symbol_lookup']=[list(r) for r in db.sql("""select directory_symbol_present,vendor_symbol_present,
        count(*) from conflicts group by 1,2 order by 1,2""").fetchall()]
    return summary

def run():
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        cfg=attach(db)
        rule=save_new(OUT/'范围.json',cfg)
        if not ROOT.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as temp:
                folder=Path(temp)
                summary=build(db,folder)
                check(sha(SCRIPT)==cfg['program'],'version')
                save_new(folder/'独立核对.json',dict(rule=rule,counts=summary,
                     files={p.name:sha(p) for p in folder.glob('*.parquet')},eligible=False,corrections=0))
                folder.rename(ROOT)
        p=ROOT/'独立核对.json'
        check(read(p)['rule']==rule and all(sha(ROOT/k)==v for k,v in read(p)['files'].items()),'proof')
        print(sha(p),read(p)['counts'])
if __name__=='__main__':
    with external_output_lock(M/'证券身份冲突核验.lock'):
        run()
