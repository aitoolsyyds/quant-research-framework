"""Match same-day index entries without inferring current archive availability or a report period."""
from collections import Counter,defaultdict
from datetime import datetime
import gzip
import re
from pathlib import Path

from center import M,V,guard,external_output_lock,sha,read,check
from evidence import save_new
from governance import PLAN,WORK,RULE
from daily_indexes import OUT as INDEX,check_file,path,quarter
from daily_windows import OUT as CLOCK,shortlist,configuration,POLICY as PRIOR
from daily_prior import OUT as EARLY
from daily_late import OUT as LATE
from daily_comparison import OUT as COMPARISON

SCRIPT=Path(__file__)
OUT=WORK/'登记日替代申报'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='核对原登记日实际出现的全部申报号，追查其他申报是否提供原日期的独立定位。',
    范围='全部调查键。按各日 master 全表核对。同主体其他表单、同表单不同号及不同日期单列。',
    输入='每日下载回执及原件，反向日期时钟，早版候选，前后报告数值对照。',
    输出='逐件保留原行号、路径、登记日、表单、申报号、历史版本及数量。期间与身份后续分开查。',
    判断规则='同日同 CIK 同表单同登记日的异号只记线索。不能根据公司名、相近金额或当前股票代码判断。',
    独立验收='按完整文件逐行验证列结构与原日期，再用独立正则核对目标行。按来源文件与唯一键对账。',
    完成条件='全部申报与观察行的分母对齐。未取得其他版本原件、期间和金额时保持待核。')
LINE=re.compile(rb'(\d+)\|(.+)\|([^|]+)\|(\d{8}|\d{4}-\d\d-\d\d)\|edgar/data/(\d+)/(\d{10}-\d\d-\d{6})\.txt\s*')

def parse(name,day,ciks):
    file=path(name)
    body=file.read_bytes()
    if name.endswith('.gz'):
        body=gzip.decompress(body)
    lines=body.splitlines()
    header,=[i for i,row in enumerate(lines[:28]) if row.startswith(b'CIK') and b'Company Name' in row]
    check([s.strip() for s in lines[header].split(b'|')]==
          [b'CIK',b'Company Name',b'Form Type',b'Date Filed',b'File Name'] and
          set(lines[header+1].strip())=={45},'format')
    date_line,=[s for s in lines[:header] if s.startswith(b'Last Data Received:')]
    text=date_line.split(b':',1)[1].strip().decode('ascii')
    fmt='%B %d, %Y' if len(text.split()[0])>3 else '%b %d, %Y'
    check(day==datetime.strptime(text,fmt).date().isoformat(),'index header '+name)
    matches=defaultdict(list)
    count=0
    reverse=Counter()
    for pos,row in enumerate(lines[header+2:],header+3):
        if not row.strip():
            continue
        m=LINE.fullmatch(row)
        check(m is not None,'format error '+name+' '+str(pos))
        count+=1
        c=m[1].decode().zfill(10)
        if c in ciks:
            data=dict(line=pos,form=m[3].decode('latin1'),filed=m[4].decode().replace('-',''),
                      path_cik=m[5].decode().zfill(10),acc=m[6].decode())
            matches[c].append(data)
            reverse[c,pos,data['form'],data['filed'],data['path_cik'],data['acc']]+=1
    check(count>0,'empty daily index')
    by_columns=Counter()
    for pos,row in enumerate(body.split(b'\n'),1):
        key,_,other=row.partition(b'|')
        if key.isdigit() and key.decode().zfill(10) in ciks:
            _,form,filed,ref=other.rstrip().decode('latin1').rsplit('|',3)
            parts=ref.split('/')
            by_columns[key.decode().zfill(10),pos,form,filed.replace('-',''),parts[-2].zfill(10),parts[-1][:-4]]+=1
    check(by_columns==reverse,'independent index parser')
    return count,dict(matches)

def baseline():
    f,=[p for p in INDEX.glob('日索引-*.json') if set(read(p)['counts'])<={'CACHED','UNLISTED'}]
    data=read(f)
    prior=EARLY/'前版定位.json'
    sources=read(prior)
    check(data['binding']==sha(INDEX/'范围.json') and sources['binding']==sha(EARLY/'范围.json') and
          all(sha(EARLY/(k+'.json'))==v for k,v in sources['files'].items()),'catalog')
    check(all(check_file(n)==h for n,h in data['sources'].items()),'original daily')
    timeline=CLOCK/'原始时序.json'
    clock=read(timeline)
    check(clock==configuration() and clock['binding']==read(INDEX/'范围.json')['parent'] and
          read(EARLY/'范围.json')['references'][str(LATE/'范围.json')]==clock['binding'],'observations')
    comp=COMPARISON/'影响汇总.json'
    profile=read(comp)
    pair=COMPARISON/'逐键对照.json'
    check(profile['keys']==sha(pair) and profile['binding']==read(pair)['binding']==sha(COMPARISON/'范围.json'),'comparison')
    ciks=defaultdict(set)
    for item in clock['cases'].values():
        ciks[item['dates']['filed']].add(item['cik'])
    check(set(data['days'])==set(ciks),'all dates')
    counts={}
    matches={}
    for day,detail in sorted(data['days'].items()):
        catalog=quarter(day)+'/index.json'
        name=shortlist(day,read(path(catalog)))
        check(catalog in data['sources'],'catalog reference')
        if name is None:
            check(detail['state']=='UNLISTED','unlisted')
            continue
        check(name==detail['source'] and name in data['sources'],'daily reference')
        counts[day],matches[day]=parse(name,day,ciks[day])
    directed=defaultdict(Counter)
    for row in read(pair)['rows']:
        directed[row['report']['acc']][row['direction']]+=1
    records={}
    stats=defaultdict(Counter)
    for acc,entry in clock['cases'].items():
        day=entry['dates']['filed']
        all_rows=matches.get(day,{}).get(entry['cik'],[])
        candidates=[r for r in all_rows if r['form']==entry['form'] and r['filed']==day.replace('-','')]
        ids=sorted(set(t['acc'] for t in candidates if t['acc']!=acc))
        other=sources['items'][acc]['ids']
        if day not in matches:
            status='DATE_UNLISTED'
        elif any(r['acc']==acc for r in candidates):
            status='SAME_ACCESSION_REVIEW'
        elif ids:
            status='OTHER_ACCESSION'
        else:
            status='NO_SAME_FORM'
        check(sum(directed[acc].values())==entry['rows'],'rows')
        records[acc]=dict(day=day,cik=entry['cik'],form=entry['form'],period=entry['period'],state=status,
            target_rows=all_rows,ids=ids,other_sources=other,intersect=sorted(set(ids)&set(other)),
            direction=dict(directed[acc]),study=entry['study'],rows=entry['rows'],eligible=False)
        stats[status].update(filings=1,rows=entry['rows'],study=entry['study'],in_study=int(entry['study']>0))
    check(sum(c['rows'] for c in stats.values())==profile['profiles']['all']['rows'],'rows observed')
    return dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,
        references={str(p):sha(p) for p in (prior,timeline,comp,f)},daily_row_counts=counts,
        stats={k:dict(v) for k,v in stats.items()},records=records,eligible=False)

if __name__=='__main__':
    with external_output_lock(M/'历史登记日核对.lock'):
        guard(OUT,3<<30)
        OUT.mkdir(parents=True,exist_ok=True)
        data=baseline()
        print(save_new(OUT/'登记日定位.json',data),data['stats'],sum(data['daily_row_counts'].values()))
