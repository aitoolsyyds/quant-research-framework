"""Check independent prior security-code observations against all September 13F keys and active lists."""
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,check,read,sha,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from nport_anchors import OUT as AN,config,POLICY as BASE
from form13_issuer_lines import OUT as ISS,REPORT as NAMES,sources,inputs,DAY,REVIEW
from form13_quarter_axes import KEYS,base
from form13_key_gaps import FILE,RAW,parse_text,binding
SCRIPT=Path(__file__)
KEY='2026q3'
OUT=WORK/'基金持仓与机构申报对照'/sha(SCRIPT)[:16]/AN.parent.name
FINAL=OUT/'同季证据'
PROOF=FINAL/'全键复核.json'
POLICY=dict(BASE,目标='查验 N-PORT 记录能否提供缺失证券编号的线索。与已配对的持仓组成对照；逐项核前后两期 13F 清单。',
 范围='2026Q3 全部 2557930 键、关联的 9037 份申报、相关 N-PORT 标识和季末前后编号变化。所有种类保留分母。',
 输入='旧逐键版本、原件持仓行、季度活跃版本、两期官方编号清单、基金登记历史风险及同类持仓标识。',
 判断规则='身份与版本先行，金额与数量事后检验。证券代码和类别双向唯一，申报管理人及来源编号一致。不得重复占用另一个已匹配的份额。已删除、身份多解、时点风险、合报、多股类和候选例外单列。',
 核验依据='原报版本和历史目录分别按期核对。证券清单加入和移除不是精确生效日。没有列入不代表编号错误。',
 容差='标识精确，金额及数量超过显示半格分别记为超界。涉及修订、时点、同源披露和登记缺口不得直接放行。',
 业务边界='N-PORT 报告人与 13F 管理人不同。一个或多个申报人观察、同名以及金额一致均不能单独确认历史关系。',
 输出='原配对对照组和全部未配对项保持原分母，另存新增线索及排除依据。禁止将候选当正式更正。',
 独立验收='独立按源记录重建申报人集合、历史清单及证券对照。核实每一键、两种显示容差、版本排除和实际复用。')
def setup():
    upstream,meta=inputs()
    check(sha(NAMES)=='93832378be3b68e451e9cab19d20a0cac1f9e4db78f4e53fc40fe20ea5aca963'
      and sha(ISS/'条件.json')==read(NAMES)['binding'] and read(ISS/'条件.json')==meta,'申报原件')
    names={}
    for section,h in read(NAMES)['parts'].items():
        p=ISS/section/'核验.json';f=p.parent/'名称.parquet'
        check(sha(p)==h and sha(f)==read(p)['sha256'],'申报行')
        names[str(f)]=read(p)['sha256']
    f=AN/KEY/'覆盖.json'
    check(sha(f)=='d92f0b2d95021fd562a6068c36a3dbdbd6278153cef61624ea9c11bc571160ac'
       and read(f)['binding']==sha(AN/(KEY+'.json')) and read(AN/(KEY+'.json'))==config(KEY)
       and all(sha(f.parent/n)==h for n,h in read(f)['files'].items()),'标识来源')
    binding()
    for year in ('2026q2',KEY):
        r=read(FILE)['periods'][year]
        check(not r['flags'] and r['rows']==r['text_rows'] and all(sha(RAW/n)==h for n,h in r['files'].items()),'季度清单')
    axis=base()
    cfg=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,eligible=False,
        upstream=sha(NAMES),names=names,inputs=axis['paths']['holdings'],prior=sha(KEYS),people=axis['people'],
        directory=sha(FILE),references=sha(f))
    return cfg,upstream
def lists(db,folder):
    path=folder/'records.csv'
    with path.open('x',newline='') as stream:
        w=csv.writer(stream)
        w.writerow(['period','rownum','cusip','issuer_name','title','flag'])
        for key in ('2026q2',KEY):
            for i,c,_,name,title,flag,_ in parse_text(RAW/(key+'.txt')):
                w.writerow([key,i,c,name,title,flag or 'LIVE'])
    db.execute("""create temp table official as select period,cusip,count(*) rows_n,
      if(count(*)=1,min(flag),'REPEATED') flag,if(count(*)=1,min(issuer_name),null) issuer_name,
      if(count(*)=1,min(title),null) title from read_csv(?,header=true,all_varchar=true)
      group by 1,2""",[str(path)])
    path.unlink()
def build(db,folder,cfg,prior):
    q=db.execute
    for name,files in [('names',list(cfg['names'])),('keys',str(KEYS)),('holdings',list(cfg['inputs'])),
                       ('np',str(AN/KEY/'review.parquet'))]:
        db.read_parquet(files,hive_partitioning=False).create_view(name)
    sources(db,prior)
    lists(db,folder)
    people=read(REVIEW/'管理人.json')
    q('create temp table live(investorid varchar,accession_number varchar primary key,risk boolean)')
    db.executemany('insert into live values (?,?,?)',[(d['vendor']['id'],a,bool(d['risks'])) for d in people.values() for a in d['candidate']])
    q("""create temp table universe as
       select k.investorid,k.ticker,k.securitytype,k.method,k.cusip prior_id,k.accession_number prior_filing,
          p.orphan,p.hint,p.master,p.cusip candidate_id,p.reporters,p.risk registration,
          (h.value::decimal(21,1)*1000000)::bigint cash,(h.units::decimal(21,1)*1000)::bigint units
          from keys k join np p using(ticker,securitytype) join holdings h using(ticker,securitytype,investorid,date)""")
    check(q('select count(*),count(distinct (investorid,ticker,securitytype)),countif(prior_id is null) from universe').fetchone()
        ==(2557930,2557930,64549),'分母')
    q("""create temp table direct as
          select u.*,o.flag old_flag,b.flag new_flag,b.issuer_name new_name,o.issuer_name old_name,
            p.flag before_flag,p.issuer_name before_name
          from universe u left join official o on u.prior_id=o.cusip and o.period='2026q3'
          left join official b on u.candidate_id=b.cusip and b.period='2026q3'
          left join official p on u.candidate_id=p.cusip and p.period='2026q2'""")
    q("""create temp table peers as select investorid,ticker,securitytype,method,prior_id,candidate_id,prior_filing,master,hint,
      old_flag,new_flag,before_flag,
      case when hint not in ('ONE_REGISTRANT','MULTIPLE_REGISTRANTS') then 'NO_COMPARISON'
         when prior_id=candidate_id then 'SAME'
         when old_flag='*A*' and new_flag='*D*' and before_flag in ('LIVE','*A*') and old_name=new_name
                 and before_name=new_name then 'ADDED_REMOVED_NAME'
         when new_flag='*D*' then 'DELETED'
         when old_flag='*A*' then 'ADDED'
         when old_flag in ('LIVE','*A*') and new_flag in ('LIVE','*A*') then 'BOTH_LISTED'
         else 'DIFFERENT' end as finding
      from direct where method<>'UNPAIRED'""")
    q("""create temp table target as select * from direct where method='UNPAIRED'""")
    q("""create temp table detail as
       with selected as (select distinct investorid,candidate_id cusip from target
          where hint in ('ONE_REGISTRANT','MULTIPLE_REGISTRANTS')),
       entries as (select l.investorid,l.risk,s.*,n.issuer,n.figi
          from src_lines s join names n using(accession_number,ordinal) join live l using(accession_number)
          semi join selected z on l.investorid=z.investorid and s.cusip=z.cusip
          where s.sshprnamttype='SH' and s.putcall='')
       select investorid,cusip,min(accession_number) filing,count(distinct accession_number) forms,
         count(*) n_lines,count(distinct titleofclass) classes,count(distinct issuer) issuers,
         countif(othermanager<>'') shared_lines,count(distinct nullif(figi,'')) figis,
         bool_or(risk) concerns,sum(value::bigint) orig_cash,sum(sshprnamt::bigint) orig_qty
         from entries group by 1,2""")
    q("""create temp table unmatched as
       with used as (select distinct investorid,prior_id from peers where securitytype not in ('CLL','PUT','DBT')),
       records as (select t.investorid,t.ticker,t.securitytype,t.candidate_id,t.orphan,t.hint,t.master,
           t.registration,t.new_flag,t.before_flag,d.filing,d.forms,d.n_lines,d.classes,d.issuers,d.shared_lines,
           d.figis,d.concerns,d.orig_cash-t.cash dc,d.orig_qty-t.units dq,
           case when t.hint not in ('ONE_REGISTRANT','MULTIPLE_REGISTRANTS') then t.hint
                when t.new_flag in ('*D*','REPEATED') then 'STALE_LIST'
                when d.forms is null then 'NO_LIVE_MATCH'
                when d.forms<>1 then 'MORE_THAN_ONE_FILING'
                when u.prior_id is not null then 'ALREADY_USED'
                when d.classes>1 or d.issuers>1 or d.figis>1 then 'MULTIPLE_CLASSES'
                when d.concerns or d.shared_lines>0 then 'REPORTING_RISK'
                else 'CANDIDATE' end rationale
           from target t left join detail d on t.investorid=d.investorid and t.candidate_id=d.cusip
           left join used u on t.investorid=u.investorid and t.candidate_id=u.prior_id)
       select *,case when rationale<>'CANDIDATE' then 'NOT_TESTED'
         when abs(dc)>50000 or abs(dq)>50 then 'OUTSIDE' when abs(dc)=50000 or abs(dq)=50 then 'BOUNDARY'
         else 'INSIDE' end amount_check from records""")
    check(q("""select count(*),count(distinct(investorid,ticker,securitytype)),countif(rationale='CANDIDATE'),
          count(distinct (investorid,candidate_id)) filter(where rationale='CANDIDATE')
          from unmatched""").fetchone()[:2]==(64549,64549),'未对应项重复')
    check(not q("""select 1 from unmatched where rationale='CANDIDATE' group by investorid,candidate_id
           having count(*)<>1 limit 1""").fetchall(),'一行多用')
    controls=dict(q('select finding,count(*) from peers group by 1').fetchall())
    check(sum(controls.values())==2493381 and controls['SAME']==1859590,'同季对照')
    for view in ('peers','unmatched'):
        p=folder/(view+'.parquet')
        q('copy (select * from '+view+' order by investorid,ticker,securitytype) to ? (format parquet,compression zstd)',[str(p)])
        check(not q('select 1 from (select * from '+view+' except all select * from read_parquet(?)) limit 1',[str(p)]).fetchall(),'回读')
    return dict(controls=controls,reasons=dict(q('select rationale,count(*) from unmatched group by 1').fetchall()),
        by_kind=[list(r) for r in q("""select securitytype,orphan,hint,amount_check,count(*),count(distinct ticker)
          from unmatched where rationale='CANDIDATE' group by 1,2,3,4 order by 1,2,3,4""").fetchall()],
        amounts=dict(q('select amount_check,count(*) from unmatched group by 1').fetchall()))
def run():
    guard(OUT,9<<30)
    cfg,prior=setup()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'规则.json',cfg)
    if not FINAL.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            f=Path(tmp)
            stats=build(db,f,cfg,prior)
            save_new(f/PROOF.name,dict(binding=mark,stats=stats,eligible=False,corrected=0,
              files={p.name:sha(p) for p in f.glob('*.parquet')}))
            f.rename(FINAL)
    r=read(PROOF)
    check(r['binding']==mark and all(sha(FINAL/k)==v for k,v in r['files'].items()),'回读')
    print(PROOF,sha(PROOF),r['stats'])
if __name__=='__main__':
    with external_output_lock(M/'基金持仓与机构申报.lock'):run()
