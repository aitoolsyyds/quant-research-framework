"""Check whether the time of day in early filing indices is present in the original SEC header."""
import argparse,hashlib,json
from pathlib import Path
from urllib.error import URLError
from center import M,guard,sha,check,read,now,V
from governance import WORK,PLAN,RULE
from normalize import connect
from daily_exposure import POLICY as BASE
from daily_exposure import OUT as EX
from fiscal_headers import location, fetch
from evidence import save_new
from center import external_output_lock
from collections import Counter
import re,time
from datetime import datetime
from zoneinfo import ZoneInfo
path=EX/'报表关联.parquet'
with connect() as d:
 cases=d.execute("""with ordered as (select cik,possible_id,form,filed::varchar day_,period::varchar report_,accepted_utc,
   local_time::time='00:00:00' as midnight,year(filed) yr,month(filed)<=6 early
   from read_parquet(?) where year(filed) between 1998 and 2003 and local_time::date=filed and clock_source='INDEX'
       and form in ('10-K','10-Q'))
   select * from ordered qualify row_number() over(partition by yr,early,midnight order by day_,possible_id,cik)=1 order by yr,early,midnight""",[str(path)]).fetchall()

SCRIPT=Path(__file__)
OUT=WORK/'每日接收秒值抽查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='独立检查纽约午夜及非午夜接收时点能否从原件中找到。',
 范围='1998 至 2003 年每个半年分 10-Q、10-K 合计的午夜和非午夜两组，按日期、申报号和主体各取首份。空组保留。',
 输入='固定 ART 报告对应 SEC 索引、原始 SGML 头、上一轮试点和修正后的报表关联摘要。',
 判断规则='按原件中申报号、主体、所属期、表单、登记日和接收字符串复核。未记录时钟则缺证，不视为午夜或已知。',
 独立验收='对照非午夜记录，按申报逐一核原始字节及接收秒。不得由小样本推断全量时点。',
 完成条件='逐件记录原件时点、缺口和抽样方法。不改供应商时间，不外推。')

def run(limit):
    guard(OUT,2<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    skip=0
    plan=save_new(OUT/'范围.json',dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),
          header=sha(SCRIPT.with_name('fiscal_headers.py')),timeline=sha(path),jobs=[list(k) for k in cases]))
    refs={}
    counts=Counter()
    attempts=errors=0
    for cik,acc,form,filed,period,stamp,midnight,year,early in cases:
        key=cik+'-'+acc
        j=dict(cik=cik,acc=acc)
        src,meta,url=location(j)
        if not src.exists():
            check(not meta.exists() and not (OUT/(key+'.json')).exists(),'unbound receipt')
            if attempts>=limit:
                skip+=1
                continue
            attempts+=1
            time.sleep(.8)
            try:
                fetch(j)
            except (URLError,TimeoutError,ConnectionError) as e:
                code=getattr(e,'code',None)
                retry=getattr(e,'headers',{}).get('Retry-After')
                save_new(OUT/(key+'-failed-'+str(time.time_ns())+'.json'),dict(rule=plan,at=now(),code=code,retry=retry))
                errors+=1
                skip+=1
                if code in (401,403,429) or retry or errors>=3:
                    raise
                continue
        rec=read(meta)
        body=src.read_bytes()
        check(rec['url']==url and rec['sha256']==sha(src) and rec['bytes']==len(body),'header')
        def fields(tag):
            return [v.strip().decode('ascii') for v in re.findall(rb'(?im)^<'+tag+br'>([^\r\n]*)',body)]
        clocks=fields(b'ACCEPTANCE-DATETIME')
        local=datetime.fromisoformat(stamp).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d%H%M%S')
        same=fields(b'ACCESSION-NUMBER')==[acc] and cik in fields(b'CIK') and fields(b'TYPE')==[form] and \
            fields(b'FILING-DATE')==[filed.replace('-','')] and fields(b'PERIOD')==[period.replace('-','')]
        status='IDENTITY_REVIEW' if not same else 'NO_CLOCK' if not clocks else 'SAME' if clocks==[local] else 'CONFLICT'
        refs[key]=save_new(OUT/(key+'.json'),dict(rule=plan,source=str(src),file=sha(src),metadata=sha(meta),
             index=stamp,local=local,original=clocks,status=status,eligible=False))
        counts[('MIDNIGHT_' if midnight else 'OTHER_')+status]+=1
    check(len(refs)+skip==len(cases),'jobs')
    name=hashlib.sha256(json.dumps(refs,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('抽查-'+name+'.json'),dict(rule=plan,records=refs,counts=dict(counts),pending=skip,
          possible_groups=24,empty_groups=24-len(cases),eligible=False)),dict(counts),skip,attempts,errors)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'SEC财报头.lock'),external_output_lock(M/'历史定期报表.lock'):
        run(p.parse_args().fetch_limit)
