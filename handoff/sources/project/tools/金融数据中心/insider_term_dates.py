"""Restore omitted event clocks and derivative terms using every archived SEC transaction key."""
from pathlib import Path
from collections import Counter
import csv,zipfile,tempfile,shutil
from center import M,V,sha,check,guard,read,external_output_lock
from governance import WORK,PLAN,RULE
from insider_index import INDEX,LAYOUT
from insider_sources import ROOT as Z
from insider_match import setup,RULES as BASE
from normalize import connect,quote
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'内部人交易日期与行号'/sha(SCRIPT)[:16]
REPORT=OUT/'逐季回放.json'
LEDGER=INDEX/'索引对账.json'
TYPES=('DERIV_TRANS','NONDERIV_TRANS')
POLICY=dict(BASE,目标='重建 SEC 逐笔行号对应的视同执行日、行权日和到期日，测量原索引投影歧义。',
    范围='全部留存季度的衍生与非衍生交易。非交易持仓另验。',
    判断规则='不以其他日期取代交易日。原表原键精确投影，双向多重集和键唯一检查。除行号外原列一致的组，按日期及条款拆分，再检验剩余重复。保留原始脚注编号。',
    输出='每季增量列、来源摘要、歧义及日期统计。不得按值去重、把行号当作 XML 顺序或推测成交时间。',
    独立验收='对照旧索引所有列和主键，按原始 TSV 另行计算日期差，回查两份原文。',
    完成条件='每个留存原始交易键一一覆盖。无资格变动。')
def layout(t):
    clock=['DEEMED_EXECUTION_DATE']
    if t=='DERIV_TRANS':clock+=['EXCERCISE_DATE','EXPIRATION_DATE','CONV_EXERCISE_PRICE','UNDLYNG_SEC_TITLE','UNDLYNG_SEC_SHARES']
    return clock
def part(db,q,t,src,meta):
    folder=OUT/q/t;ref=INDEX/q/(t+'.parquet');key=LAYOUT[t].split()[0]
    check(sha(ref)==meta['sha256'],'索引 '+q+t)
    bind=dict(q=q,table=t,script=sha(SCRIPT),source=src,prior=sha(ref),member=meta['member'],expected=meta['rows'])
    if not folder.exists():
        folder.parent.mkdir(exist_ok=True,parents=True)
        with tempfile.TemporaryDirectory(dir=folder.parent) as d:
            stage=Path(d);raw=stage/'input.tsv'
            with zipfile.ZipFile(Z/(q+'.zip')) as z,z.open(meta['member']) as f,raw.open('xb') as g:
                shutil.copyfileobj(f,g,4<<20)
            with raw.open(encoding='utf-8-sig',newline='') as f:header=next(csv.reader(f,delimiter='\t'))
            base=['ACCESSION_NUMBER',*LAYOUT[t].split()];clock=layout(t)
            notes=[n for n in header if n.endswith('_FN') and n not in base]
            add=clock+notes
            check(len(header)==len(set(header)) and set(base+add)<=set(header) and not set(base)&set(add),'字段 '+q+t)
            db.execute("create or replace temp table incoming as select * from read_csv(?,delim='\\t',auto_detect=false,header=true,quote='\"',escape='\"',strict_mode=true,nullstr='__FC_NO_NULL_7231__',columns={"+
                ','.join("'"+n+"':'VARCHAR'" for n in header)+"})",[str(raw)])
            raw.unlink()
            query=lambda cols:','.join(map(quote,cols))
            db.read_parquet(str(ref),hive_partitioning=False).create_view('baseline',replace=True)
            before='select '+query(base)+' from incoming';after='select '+query(base)+' from baseline'
            for a,b in [(before,after),(after,before)]:check(not db.execute(a+' except all '+b+' limit 1').fetchall(),'原索引差异 '+q+t)
            total,unique,missing=db.sql(f"""select count(*),count(distinct (accession_number,{key})),
                countif(accession_number='' or {key}='') from incoming""").fetchall()[0]
            check(total==unique==meta['rows'] and not missing,'主键')
            keys=query(['ACCESSION_NUMBER',key])
            dest=stage/'补充列.parquet';fields=query(add)
            db.execute(f"copy (select {keys},{fields} from incoming order by {keys}) to ? (format parquet,compression zstd)",[str(dest)])
            db.read_parquet(str(dest),hive_partitioning=False).create_view('sidecar',replace=True)
            left='select '+query(base+add)+' from incoming'
            right='select '+query(base+add)+' from baseline join sidecar using('+keys+')'
            for a,b in [(left,right),(right,left)]:check(not db.execute(a+' except all '+b+' limit 1').fetchall(),'关联差异')
            checks={}
            for name,extras in [('projected',[]),('terms',clock),('footnotes',add)]:
                cols=query([x for x in base if x!=key]+extras)
                checks[name]=list(db.sql(f"select count(*),coalesce(sum(n),0) from (select count(*) n from incoming group by {cols} having count(*)>1)").fetchall()[0])
            dates=db.sql("""select countif(deemed_execution_date<>''),countif(deemed_execution_date<>'' and trans_date=''),
                countif(deemed_execution_date<>'' and trans_date<>'' and deemed_execution_date<>trans_date),
                countif(deemed_execution_date<>'' and asof_day(deemed_execution_date) is null) from incoming""").fetchall()[0]
            check(checks['projected'][1]>=checks['terms'][1]>=checks['footnotes'][1],'重复范围')
            save_new(stage/'核对.json',dict(binding=bind,rows=total,fields=add,sha256=sha(dest),ambiguity=checks,
                dates=dict(zip(['deemed','no_trade_date','distinct','unparsed'],dates)),eligible=False))
            guard(folder,4<<30);stage.rename(folder)
    p=folder/'核对.json';r=read(p)
    check(r['binding']==bind and r['sha256']==sha(folder/'补充列.parquet') and not r['eligible'],'回读')
    return sha(p),r
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(LEDGER)=='818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27','SEC 总数')
    idx=read(LEDGER);rows=Counter();stats=Counter();details={};pins={}
    binding=save_new(OUT/'范围.json',dict(plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),ledger=sha(LEDGER),
        version=RULE,snapshot=V,quarters=idx['quarters'],types=list(TYPES),eligible=False))
    with connect() as db:
        setup(db)
        for q,h in sorted(idx['quarters'].items()):
            guard(OUT,4<<30);m=INDEX/q/'manifest.json'
            check(sha(m)==h and read(m)['policy']==idx['policy'] and read(m)['quarter']==q,'季度')
            a=read(m);d=sha(Z/(q+'.zip'));check(a['archive']==d,'季度包')
            for t in TYPES:
                proof,r=part(db,q,t,d,a['tables'][t])
                rows[t]+=r['rows'];stats.update(r['dates'])
                for name,(groups,n) in r['ambiguity'].items():
                    stats[name+'_groups']+=groups;stats[name+'_rows']+=n
                details[q+'/'+t]=proof
            pins[q]=d
            if len(pins)%10==0:print(q,len(pins),sum(rows.values()),flush=True)
    check(len(pins)==83 and len(details)==166 and all(rows[t]==idx['counts'][t] for t in TYPES),'覆盖')
    result=dict(snapshot=V,version=RULE,plan=sha(PLAN),binding=binding,files=details,counts=dict(rows),stats=dict(stats),
       archives=pins,eligible=False,applied=0)
    print(save_new(REPORT,result),dict(rows),dict(stats),flush=True);check(result==read(REPORT),'回读')
if __name__=='__main__':
    with external_output_lock(M/'内部人交易时点复核.lock'):run()
