"""Measure exact-symbol coverage for every row of a completed FINRA retrieval segment."""
import argparse
from collections import Counter
from pathlib import Path

from center import M,V,check,guard,sha,read,external_output_lock
from evidence import acquisition,save_new
from governance import WORK,PLAN,RULE,FIELDS
from normalize import connect
from quote_check import checked_manifest
from transfer_tape import OUT as QUEUE
from transfer_tape_check import OUT as DONE
from event_tape import ROOT,URL
from kibot_reference import inventory,LEDGER,BRANCH
from listing_report import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'监管日报全行对照'/sha(SCRIPT)[:16]
HASH='bfd93f8f02f6c0fd060b087ff5261449e9c2b35aa4b986b76a26fc7ae6622b5c'
KBFAQ='2dc3c398d4acc558ebefea2c2aa178a217e275c3a9c898ab46db472da5e3ca7e'
POLICY=dict(BASE,
  目标='验证全部已冻结日报的每个报送行能否在三张行情相关表及外部未复权日线找到同代码同日期。',
  范围='取件清单四段所有报送行，CNMS 与 FORF 分开。日期按原交易日，不外推未取得的日期及未报送证券。',
  业务边界='按字节匹配代码，仅提供检索线索。证券身份、市场、类别和更名须另验。无报送不能判无成交。禁止当作回填、正式资格或历史可用时间。',
  输入='四段取件回执、独立复核、FINRA 原件、三张行情相关表和 Kibot 未复权原件及说明。',
  输出='每个报送市场、日期、代码一行，保留原始报送数量、Kibot 数量、两张行情表的缺行与零量状态、每日基本面键。保留逐日分母及汇总。',
  判断规则='正量报送遇缺行和零量分开统计。Sharadar 成交量已作拆股等调整，只查是否为零。Kibot 日量含盘前盘后，报送量大于日量时仅作差异线索。',
  核验依据='FINRA 日报原件与使用指南、Kibot 官方 FAQ 和请求原件、Sharadar 字段原文。未证明交易过滤、零股处理及复权一致。',
  容差='数量为十进制。不得以浮点数近似判零，小数精度超过比较范围时停止。不得对代码换大小写、去标点或作同名合并。',
  异常分类='按来源分开缺行、零量、有量。保留外部无日线和数量关系。跨产品、行情表均无、交易别名及交易范围冲突均待核。',
  修复方法='对照发行人、实际交易记录、报价口径及调整因子，核对证券连续性和交易日后再判定。',
  修复边界='仅新增证据，不填交易量、价格、身份或披露时间，不更改历史库。',
  关联影响='Q03、Q04、Q05、Q06、Q07、Q08、Q15、Q19、Q21。旧数据沿用原绑定。',
  独立验收='原始日报独立逐行解析，三张 ZIP 日期位图与价格十进制标志、Kibot 原始 CSV 单独重建，对全部字段双向对账。',
  失败恢复='每段独立验证上游证据和实际文件。中断只续未完成段，既有结果须验证摘要和双向内容。',
  完成条件='四段逐文件全量对账并独立回查通过仅代表代码日索引已复现，未覆盖权益与交易资格核验。',
  持续维护='以快照、规则、代码版本和输入哈希固定范围。新增日期和规则变化独立存放。')
def sources(n):
    check(sha(QUEUE/'任务.json')==HASH and sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'队列或字典')
    queue=read(QUEUE/'任务.json')
    src=QUEUE/f'分段{n}.json'
    audit=DONE/str(n)/'回查.json'
    proof=read(audit)
    report=read(src)
    check(proof['source']==sha(src) and proof['binding']==report['binding']==HASH and
          proof['program']==sha(SCRIPT.with_name('transfer_tape_check.py')) and proof['plan']==sha(PLAN)
          and proof['version']==RULE and proof['snapshot']==V and proof['batch']==n
          and proof['records']==sha(audit.parent/'独立报送.json'),'上游独立复核')
    check(len(queue['queue'])==982 and queue['program']==sha(SCRIPT.with_name('transfer_tape.py'))
          and set(report['items'])=={k for k,v in queue['queue'].items() if v['batch']==n},'范围')
    files=[]
    for key,h in sorted(report['items'].items()):
        r=QUEUE/'逐日'/(key+'.json')
        record=read(r)
        check(record['binding']==HASH and sha(r)==h,'逐日证据')
        m=record['meta']
        d,k=key[:10],key[10:]
        f=ROOT/(k+'shvol'+d.replace('-','')+'.txt')
        info=f.with_suffix('.json')
        check(k in ('CNMS','FORF') and m['source']['path']==str(f) and sha(f)==m['source']['sha256']
              and m['source']==read(info) and sha(info)==m['meta'] and m['source']['url']==URL+f.name,'报送原件')
        files.append([str(f),d,k,m['lines']])
    check(len(files)==proof['stats']['files'] and sum(v[-1] for v in files)==proof['stats']['lines'],'原始条数')
    faq=ROOT/'Kibot-us-faq.html'
    check(sha(faq)==read(faq.with_suffix('.json'))['sha256']==KBFAQ and
          read(faq.with_suffix('.json'))['url']=='https://www.kibot.com/faq.html','日量口径')
    check(sha(LEDGER)=='06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a','原行情清单')
    metadata=acquisition()['tables']
    cfg=dict(plan=sha(PLAN),snapshot=V,version=RULE,batch=n,policy=POLICY,program=sha(SCRIPT),audit=sha(audit),
             source=sha(src),queue=HASH,files=files,ledger=sha(LEDGER),dictionary=sha(FIELDS),faq=KBFAQ,
             finra_guide='https://www.finra.org/sites/default/files/2020-12/short-sale-volume-user-guide.pdf',
             finra_guide_local=False,tables={k:metadata[k]['manifest'] for k in ('stocks','funds','daily')},
             modules={s:sha(SCRIPT.with_name(s+'.py')) for s in ['quote_check','kibot_reference','normalize','transfer_tape_check']})
    return cfg,metadata

def validate_result(q,view,expected):
    check(q(f"""select count(*),count(distinct (d,feed,symbol)),countif(
      not regexp_full_match(reported,'[0-9]{{1,22}}([.][0-9]{{1,12}})?') or reported is null
      or (kb is not null and not regexp_full_match(kb,'[0-9]{{1,22}}([.][0-9]{{1,12}})?'))
      or feed not in ('CNMS','FORF') or symbol is null or symbol=''
      or stock not in ('POS','ZERO','NONE') or fund not in ('POS','ZERO','NONE') or daily is null)
      from {view}""").fetchone()==(expected,expected,0),'精度、代码或关联倍增')

def run(n):
    folder=OUT/str(n)
    guard(folder,6<<30)
    folder.mkdir(parents=True,exist_ok=True)
    cfg,metadata=sources(n)
    marker=save_new(folder/'范围.json',cfg)
    file=folder/'逐键.parquet'
    receipt=folder/'回查.json'
    sources_k=inventory()['raw']
    kfiles=[]
    for t,z in sources_k.items():
        f=BRANCH/'raw/kibot/raw'/(t+'.csv')
        check(sha(f)==z['sha256'],'原始行情 '+t)
        kfiles.append(str(f))
    days=cfg['files']
    years={d[:4] for _,d,_,_ in days}
    with connect() as db:
        q=db.execute
        q("create temp table targets(filename varchar primary key,d varchar,feed varchar,n int)")
        db.executemany("insert into targets values (?,?,?,?)",days)
        q("""create temp table tape as select d,feed,day,symbol,reported from read_csv(?,
           header=true, delim='|', quote='', escape='', auto_detect=false,
           columns={'day':'VARCHAR','symbol':'VARCHAR','short':'VARCHAR','exempt':'VARCHAR','reported':'VARCHAR','market':'VARCHAR'},
           null_padding=true,filename=true,nullstr='__N__') join targets using(filename)""",[[f for f,*_ in days]])
        check(not q("""select d,feed from tape join targets using(d,feed) group by d,feed,n having
           count(*)<>n+1 or countif(symbol is null and try_cast(day as int)=n)<>1 or
           countif(symbol is not null and day=replace(d,'-',''))<>n""").fetchall()
           and q("select count(distinct (d,feed)) from tape").fetchone()[0]==len(days),'按日逐份文件')
        q("create temp table dates as select distinct d from targets")
        q("""create temp table rawbars as select regexp_extract(filename,'/([A-Z]+)[.]csv$',1) symbol,
            strftime(strptime(day,'%m/%d/%Y'),'%Y-%m-%d') d,kb from read_csv(?,header=false,auto_detect=false,
            columns={'day':'VARCHAR','o':'VARCHAR','h':'VARCHAR','l':'VARCHAR','c':'VARCHAR','kb':'VARCHAR'},
            delim=',',filename=true,nullstr='__N__')""",[kfiles])
        check(q("select count(*),count(distinct symbol),countif(symbol='' or kb is null) from rawbars").fetchone()==
              (sum(k['rows'] for k in sources_k.values()),sum(k['rows']>0 for k in sources_k.values()),0),'外部行情行数')
        q('create temp table bars as select * from rawbars semi join dates using(d)')
        q('drop table rawbars')
        for table in cfg['tables']:
            selected=[f for f in checked_manifest(table,metadata) if Path(f).parent.name[5:] in years]
            expr="true" if table=='daily' else "case when regexp_full_match(volume,'[+]?0+([.]0+)?([eE][+-]?[0-9]+)?') then 'ZERO' else 'POS' end"
            q(f"""create temp table {table} as select date as d,ticker as symbol,{expr} as tag from read_parquet(?,hive_partitioning=false)
                 semi join dates on dates.d=date""",[selected])
        q("""create temp table joined as select d,feed,symbol,reported,coalesce(s.tag,'NONE') stock,coalesce(f.tag,'NONE') fund,
                coalesce(a.tag,false) daily,kb from (select d,feed,symbol,reported from tape where symbol is not null) t
             left join stocks s using(d,symbol) left join funds f using(d,symbol) left join daily a using(d,symbol)
             left join bars using(d,symbol)""")
        total=sum(x[-1] for x in days)
        validate_result(q,'joined',total)
        guard(folder,2<<30)
        temp=file if file.exists() else folder/'临时.parquet'
        if receipt.exists():check(file.exists() and sha(file)==read(receipt)['file'],'原件变化')
        if not file.exists():
            q(f"""copy (select * from joined order by d,feed,symbol) to '{temp}' (format parquet,compression zstd)""")
        db.read_parquet(str(temp),hive_partitioning=False).create_view('stored')
        for a,b in [('joined','stored'),('stored','joined')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'落盘差异')
        grouped=q("""select feed,stock,fund,daily,reported::decimal(36,12)>0 positive,
            case when kb is null then 'NO_BAR' when kb::decimal(36,12)=0 then 'ZERO_BAR'
            when kb::decimal(36,12)<reported::decimal(36,12) then 'BELOW_REPORTED' else 'AT_LEAST_REPORTED' end as relation,
            count(*) from stored group by all order by 1,2,3,4,5,6""").fetchall()
        check(sum(x[-1] for x in grouped)==total and sha(SCRIPT)==cfg['program'],'总数或程序变化')
        if not file.exists():temp.replace(file)
        out=dict(binding=marker,rows=total,files=len(days),file=sha(file),groups=[list(v) for v in grouped],eligible=False)
        print(n,receipt,save_new(receipt,out),total,len(grouped),flush=True)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('batch',type=int,choices=range(1,5))
    with external_output_lock(M/'监管日报全行.lock'):run(parser.parse_args().batch)
