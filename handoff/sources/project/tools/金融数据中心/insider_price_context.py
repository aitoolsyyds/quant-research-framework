"""Q17. Preserve all derivative prices and isolate trade vs exercise disclosure contexts."""
from collections import Counter
from pathlib import Path
import tempfile,sys,urllib.error
from center import M,V,read,check,guard,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE,FIELDS
from normalize import connect
from insider_exercise_prices import OUT as SOURCE,RESULT,INDEX,LEDGER,TERMS,REPORT,PK,setup
from insider_exercise_replay import PROOF
from insider_term_dates import POLICY as OLD
from filing_history import fetch
from insider_xml import RAW
SCRIPT=Path(__file__)
OUT=SOURCE/('申报交易情形-'+sha(SCRIPT)[:16])
RULES=OUT/'范围.json'
TASKS=OUT/'核查队列.json'
RECEIPT=OUT/'原件回读.json'
POLICY=dict(OLD,目标='按申报交易性质区分两列价格，保留投影歧义。验证参考样本，不推断全期口径。',
 范围='全部 D009 DA/DD。原始匹配、修订隔离和未关联行分别保留。按表单、事件、空零和脚注分层。',
 业务边界='SEC 表格当前说明用于分流，非对全部历史的法律判断。P/S 单列，M C O X 单列。A 仅提示授予等，不能假设免费。',
 判断规则='按原始申报和角色键核对。禁止用成交价或行权价来定位交易。第 8 栏空白与明确为零分开。',
 核验依据='SEC Form 4、5 的 Table II 说明及 XML 原文、季度表与 Sharadar 字段字典。原件和季度表同源。',
 修复方法='先分离供应商原值、SEC 交易价、行权价和金额。仅记录问题和精度边界，不自动改价。',
 独立验收='全量重读分组，双解析核对原件节点、金额和脚注，检查多人合报、不同价格和正常对照。',
 完成条件='原分区全部键保留、抽查逐项可定位或记录缺口、其他未覆盖行不改变资格。')
URLS=['https://www.sec.gov/files/form4.pdf','https://www.sec.gov/files/form5.pdf','https://sharadar.com/docs/insiders']
def verify():
    check(sha(RESULT)=='b6b487bd7a1096a2f0e6d59bb9bce4c522a6e17c480954eec2fb2f278bde746d' and
        sha(PROOF)=='5da73397f2e046fd50951f5cbfa28953d720648e112ceadecbaef1df16c8c1c9' and
        sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4' and
        sha(LEDGER)=='818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27','前序')
    a=read(RESULT);check(a['plan']==sha(PLAN) and a['dictionary']==sha(FIELDS) and read(PROOF)['source']==sha(RESULT),'版本')
    return a
def annual(db,yr,sources,binding):
    p=SOURCE/yr/'分区.json';f=SOURCE/yr/'价格分层.parquet'
    check(sha(p)==sources['parts'][yr] and sha(f)==read(p)['sha256'],'前版分区')
    guard(OUT,4<<30);folder=OUT/yr
    if not folder.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            stage=Path(tmp);part=stage/'情形.parquet'
            db.read_parquet(str(f)).create_view('old',replace=True)
            quarters=[v[0] for v in db.sql('select distinct q from old where located order by 1').fetchall()]
            for name,folder0,fn in [('base',INDEX,'DERIV_TRANS.parquet'),('terms',TERMS,'DERIV_TRANS/补充列.parquet')]:
                paths=[]
                for q in quarters:
                    m=INDEX/q/'manifest.json';n=TERMS/q/'DERIV_TRANS/核对.json'
                    check(sha(m)==read(LEDGER)['quarters'][q] and sha(n)==read(REPORT)['files'][q+'/DERIV_TRANS'],'季度')
                    h=read(m)['tables']['DERIV_TRANS']['sha256'] if name=='base' else read(n)['sha256']
                    file=folder0/q/fn;check(sha(file)==h,'索引');paths.append(str(file))
                db.read_parquet(paths,filename=True).create_view(name+'_all',replace=True)
                db.execute(f"""create or replace temp view {name} as select regexp_extract(filename,'/([0-9]{{4}}q[1-4])/',1) q1,
                    accession_number acc1,deriv_trans_sk sk1,* exclude(filename,accession_number,deriv_trans_sk) from {name}_all""")
            db.execute(f"""copy (with extended as (
              select o.*,case when tcode in ('P','S') then 'TRADE' when tcode in ('M','C','O','X') then 'EXERCISE'
                when tcode='A' then 'AWARD_OR_OTHER' else 'OTHER' end category,
              case when not located then 'UNLINKED' when price='' then 'EMPTY' when num(price)=0 then 'ZERO'
                when num(price)>0 then 'POSITIVE' else 'REVIEW' end price_state,
              case when not located then 'UNLINKED' when trans_pricepershare_fn<>'' and conv_exercise_price_fn<>'' then 'BOTH'
                when trans_pricepershare_fn<>'' then 'TRADE' when conv_exercise_price_fn<>'' then 'EXERCISE' else 'NONE' end notes,
              coalesce(date_check='EXACT' and raw_name_equal and raw_ticker_equal,false) raw_alignment,
              case when flags<>0 then 'HOLD_VERSION' when not located then 'HOLD_LINK'
                 when tcode in ('P','S') then 'CHECK_COLUMN_8' when tcode in ('M','C','O','X') then 'CHECK_COLUMN_2'
                 else 'CHECK_TERMS' end purpose,
              coalesce(o.price=trans_pricepershare and o.exercise=conv_exercise_price and o.tcode=trans_code
                 and o.kind='D'||trans_acquired_disp_cd,false) matched
              from old o left join (base join terms using(q1,acc1,sk1)) z on q=q1 and acc=acc1 and sk=sk1)
              select * from extended order by {PK}) to ? (format parquet,compression zstd)""",[str(part)])
            db.read_parquet(str(part)).create_view('fresh',replace=True)
            check(db.sql(f"""select count(*),count(distinct({PK})),countif(matched<>located or eligible)
              from fresh""").fetchall()==[(read(p)['rows'],read(p)['rows'],0)],'关联')
            for l,r in [('fresh','old'),('old','fresh')]:
                check(not db.sql(f'select {PK} from {l} except all select {PK} from {r} limit 1').fetchall(),'键差')
            counts=[list(r) for r in db.sql("""select formtype,tcode,category,reason,price_state,notes,raw_alignment,purpose,count(*)
                from fresh group by all order by all""").fetchall()]
            save_new(stage/'回执.json',dict(binding=binding,year=yr,prior=sha(p),sha256=sha(part),groups=counts,eligible=False))
            stage.rename(folder)
    z=folder/'回执.json';r=read(z)
    check(r['binding']==binding and r['prior']==sha(p) and r['sha256']==sha(folder/'情形.parquet') and not r['eligible'],'复用')
    return sha(z)
def stage():
    guard(OUT,4<<30);src=verify();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(RULES,dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),source=sha(PROOF),urls=URLS,
      policy=POLICY,fields=sha(FIELDS),selection='每种表单和代码、价格组、是否含价格脚注各取一个最小固定摘要。另加同值对照、多人申报和两条特殊转换。核查命中申报内所有原单候选。',eligible=False))
    with connect() as db:
        setup(db);parts={yr:annual(db,yr,src,binding) for yr in sorted(src['parts'])}
        db.read_parquet([str(OUT/y/'情形.parquet') for y in parts]).create_view('r')
        counts=[list(x) for x in db.sql("""select reason,category,price_state,count(*),countif(notes not in ('NONE','UNLINKED')),
            countif(raw_alignment) from r group by all order by all""").fetchall()]
        total=Counter()
        for reason,cat,price,n,*_ in counts:total[reason]+=n
        check(dict(total)==src['counts'],'全期范围')
        rows=db.sql("""with sample as (select *,case
              when reason='EXERCISE_EXACT' then price_state
              when reason='EXERCISE_ONLY' then 'EMPTY'
              when reason='TRANSACTION_EXACT' then 'POSITIVE_CONTROL'
              when reason='SAME_SEC_PRICE' then 'SAME_CONTROL' end stratum from r
              where flags=0 and formtype in ('4','5') and tcode in ('P','S','M','C','X','O','A','D','J')
                and reason in ('EXERCISE_EXACT','EXERCISE_ONLY','TRANSACTION_EXACT','SAME_SEC_PRICE')),
            chosen as (select acc from sample qualify row_number() over(partition by formtype,tcode,stratum,notes<>'NONE'
                order by sha256('Q17-53/'||acc||'/'||sk),reporter)=1)
            select distinct issuer,acc from r where acc in (select acc from chosen) or
              acc in ('0001181431-10-005240','0001477932-18-003130','0001477932-18-004464') order by 2""").fetchall()
        docs={acc:f"{int(issuer)}/{acc.replace('-','')}/{acc}.txt" for issuer,acc in rows}
        check(len(docs)==len(rows) and '0001181431-10-005240' in docs,'申报身份')
        selected=db.execute("select count(*),count(distinct(q,acc,sk)) from r where acc in (select unnest(?)) and flags=0 and located",[list(docs)]).fetchall()[0]
    print(save_new(TASKS,dict(binding=binding,parts=parts,counts=counts,files=docs,rows=selected[0],sec_keys=selected[1],eligible=False,applied=0)),
        len(docs),selected,flush=True)
def download(online):
    tasks=read(TASKS);files={};failed={}
    for acc,rel in tasks['files'].items():
        guard(OUT,4<<30);p=RAW/rel
        if not p.exists() and online:
            try:fetch(rel)
            except urllib.error.HTTPError as e:
                if e.code in (403,429):raise
                failed[acc]=str(e.code);continue
            except (TimeoutError,urllib.error.URLError) as e:
                failed[acc]=type(e).__name__;continue
        if not p.exists():failed[acc]='MISSING';continue
        meta=p.with_suffix('.txt.json');info=read(meta)
        check(info['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and sha(p)==info['sha256'] and
              info['bytes']==p.stat().st_size and acc.encode() in p.read_bytes(),'申报原文')
        files[acc]=dict(file=sha(p),receipt=sha(meta))
        if len(files)%25==0:print(len(files),len(failed),flush=True)
    if failed:print('未取得',failed,flush=True)
    check(not failed and len(files)==len(tasks['files']),'申报缺口')
    print(save_new(RECEIPT,dict(source=sha(TASKS),files=files,eligible=False)))
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch'],['--plan']),'参数')
    with external_output_lock(M/'内部人交易情形.lock'):
        stage()
        if '--plan' not in sys.argv:download('--fetch' in sys.argv)
