"""Compare the accession in each header with its actual presence on the investigated daily lists."""
from collections import defaultdict,Counter
from datetime import datetime
import re
from pathlib import Path

from center import M,V,guard,sha,read,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from daily_indexes import quarter,check_file,path
from daily_windows import OUT as W,configuration,shortlist,plus
from daily_index_match import OUT as FIRST,parse,LINE,POLICY as PRIOR
from daily_previous_headers import OUT as H
from daily_quarter_evidence import OUT as A
from daily_comparison import OUT as C
from daily_late import OUT as LATE

SCRIPT=Path(__file__)
OUT=WORK/'历史申报日期回读'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='从原登记日、接收、变动、头部及邻近日的实际每日索引回查原始申报号。',
    范围='全部异常申报及关联观察。扫描所列的实有全部日索引。未列索引与未命中分开。没有连续扫描全部历史。',
    输入='核验过的逐份申报头、原始目录、逐日 master、其他申报及季度金额对照，前后季诊断明细。',
    输出='每份候选在相关日期的实际索引、重复或多主体、原登记日是否有早期线索、金额证据、逐条限制的日期范围。',
    判断规则='同申报号同表单同 CIK 才算定位。以观察日相对已查到的最早列示日分组，禁止用该日代替公告或供应商首次可用时点。',
    核验依据='SEC 不同日期的同源存档，索引可能有事后变更。日期标记与接收秒、登记日期和所查日索引各自保留。',
    独立验收='重读目录和原件，按完整日索引逐行解析，再按主体和路径独立重建。排查漏项、无目录和重复匹配。',
    完成条件='调查范围内全部申报、观察和目录可追溯。原始未公开、未收齐和实际到达时间不明仍需隔离。')

def irregular(name,day,issuers):
    # Missing descriptive fields in historical master records are evidence, never a reason to skip a row.
    raw=path(name).read_bytes()
    lines=raw.splitlines()
    label,=[row.split(b':',1)[1].strip().decode() for row in lines[:20] if row.startswith(b'Last Data Received:')]
    fmt='%B %d, %Y' if len(label.split()[0])>3 else '%b %d, %Y'
    check(datetime.strptime(label,fmt).date().isoformat()==day,'index day mismatch')
    start=next(i for i,s in enumerate(lines) if s.startswith(b'------'))+1
    gaps=[]
    entries=defaultdict(list)
    loose=re.compile(LINE.pattern.replace(rb'(.+)',rb'(.*)').replace(rb'([^|]+)',rb'([^|]*)')
                     .replace(rb'(\d{8}|\d{4}-\d\d-\d\d)',rb'(\d{8}|\d{4}-\d\d-\d\d|)'))
    for i,row in enumerate(lines[start:],start+1):
        m=loose.fullmatch(row)
        check(m and row.count(b'|')==4,'unexpected index structure')
        c=m[1].decode().zfill(10)
        if not LINE.fullmatch(row):
            missing=[k for k,v in zip(('name','form','filed'),m.groups()[1:4]) if not v]
            check(missing,'non-blank parse issue')
            gaps.append(dict(source=name,line=i,cik=c,acc=m[6].decode(),missing=missing,target=c in issuers))
        if c in issuers:
            entries[c].append(dict(line=i,form=m[3].decode('latin1'),filed=m[4].decode().replace('-',''),
                                    path_cik=m[5].decode().zfill(10),acc=m[6].decode()))
    # Separate byte-column check, including the two incomplete historical records.
    for i,line in enumerate(raw.decode('latin1').split('\n')[start:],start+1):
        if not line.strip():
            continue
        c,issuer,form,stamp,location=line.strip().split('|')
        m=loose.fullmatch(lines[i-1])
        check([t.decode('latin1') for t in m.groups()]==[c,issuer,form,stamp,location.split('/')[2],location.split('/')[-1][:-4]],
              'secondary parser')
    check(gaps,'no explanation for index error')
    return len(lines)-start,dict(entries),gaps

def window():
    p=W/'原始时序.json'
    c=read(p)
    check(c==configuration(),'timeline')
    valid=[f for f in W.glob('日期覆盖-*.json') if read(f)['rule']==sha(p) and set(read(f)['counts'])<={'UNLISTED','CACHED'}]
    check(len(valid)==1,'wait for complete catalog coverage')
    r=read(valid[0])
    check(all(check_file(k)==v for k,v in r['links'].items()),'daily index SHA')
    targets=defaultdict(set)
    for acc,j in c['cases'].items():
        for day in j['dates'].values():
            if day:
                targets[day].add(j['cik'])
        for i,y in enumerate(r['probes'][acc],1):
            check(y==plus(j['dates']['accepted'],i) and i<=5,'probe dates')
            targets[y].add(j['cik'])
            if i<len(r['probes'][acc]):
                check(r['days'][y]['state']=='UNLISTED','unexpected gap')
        check(len(r['probes'][acc])==5 or r['days'][y]['state']=='CACHED','short probe')
    check(set(targets)==set(r['days']) and set(c['cases'])==set(r['probes']),'scope')
    byday={}
    totals={}
    used=set()
    gaps=[]
    for day in sorted(targets):
        meta=r['days'][day]
        catalog=quarter(day)+'/index.json'
        used.add(catalog)
        name=shortlist(day,read(path(catalog)))
        check(meta['catalog']==catalog and meta['source']==name,'listed')
        if name:
            used.add(name)
            try:
                totals[day],byday[day]=parse(name,day,targets[day])
            except ValueError as error:
                if not str(error).startswith('format error '+name+' '):
                    raise
                totals[day],byday[day],issues=irregular(name,day,targets[day])
                gaps.extend(issues)
        else:
            check(meta['state']=='UNLISTED','missing')
    check(used==set(r['links']) and len(totals)==r['counts']['CACHED'],'file coverage')
    return c,valid[0],r,byday,totals,gaps

def assemble():
    clock,win,meta,look,sizes,index_gaps=window()
    first=FIRST/'登记日定位.json'
    amount=A/'金额版本.json'
    previous,=[f for f in H.glob('历史定位-*.json') if not read(f)['pending']]
    original=read(first)
    alt=read(previous)
    money=read(amount)
    check(original['references'][str(W/'原始时序.json')]==sha(W/'原始时序.json') and
          alt['binding']==sha(H/'范围.json') and money['rule']==sha(A/'范围.json') and
          read(A/'范围.json')['binding'][str(H/'范围.json')]==alt['binding'] and
          read(H/'范围.json')['source']==sha(first),'alternate bindings')
    prices=read(C/'影响汇总.json')
    check(prices['keys']==sha(C/'逐键对照.json') and original['references'][str(C/'影响汇总.json')]==sha(C/'影响汇总.json'),'diagnostic')
    alternate=defaultdict(list)
    for pair in money['rows']:
        j=pair['task']
        key=j['cik']+'-'+j['acc']
        earlier=alt['records'][key]
        if earlier['state'].startswith('HTTP_'):
            check(sha(H/(key+'-未取得.json'))==earlier['evidence'],'missing header')
        else:
            check(sha(Path(earlier['file']))==earlier['raw'],'prior file')
        alternate[j['original']].append(dict(acc=j['acc'],state=earlier['state'],same_three=pair['same_three'],
                    day_match=j['daily'],quarter_or_index=j['archive']))
    check(len(money['rows'])==len(alt['records']),'alternate count')
    jobs=read(LATE/'范围.json')['jobs']
    rows={}
    groups=defaultdict(Counter)
    gaps=Counter()
    for j in jobs:
        acc=j['acc']
        h=clock['cases'][acc]
        prev=original['records'][acc]
        a=h['dates']
        dates=sorted({day for day in a.values() if day}|set(meta['probes'][acc]))
        available=[day for day in dates if day in look]
        found=[]
        for day in available:
            hits=look[day].get(j['cik'],[])
            if day==a['filed']:
                check(hits==prev['target_rows'],'registration')
            for row in hits:
                if row['acc']==acc:
                    found.append(dict(index_day=day,**row))
        exact=[t for t in found if t['form']==j['form']]
        first_hit=min((t['index_day'] for t in exact),default=None)
        label='NOT_FOUND_IN_CHECKED_DAYS'
        if first_hit:
            label=('EARLIER_INDEX_REVIEW' if first_hit<a['accepted'] else
                   'ACCEPTANCE_DAY' if first_hit==a['accepted'] else 'LATER_INDEX')
        elif found:
            label='FORM_REVIEW'
        unlisted=sorted(set(dates)-set(available))
        earlier=alternate[acc]
        check({t['acc'] for t in earlier}==set(prev['ids']+prev['other_sources']),'earlier set')
        region=('ALTERNATE_BALANCES' if any(e['same_three'] and e['day_match'] for e in earlier) else
                'DIFFERENT_ACCESSION' if prev['ids'] else 'OTHER_ARCHIVE_ONLY' if earlier else 'NO_EARLY_DOCUMENT_LOCATED')
        rows[acc]=dict(clock=a,status=label,days=dates,unlisted=unlisted,first_observed=first_hit,
              index_rows=found,earlier=earlier,earlier_state=region,observations=j['observations'],eligible=False)
        for key in [label,region]:
            groups[key].update(filings=1,rows=h['rows'],research=h['study'])
        if a['filed']=='2005-10-09':
            gaps[label]+=1
    check(set(rows)==set(original['records']) and sum(len(r['observations']) for r in rows.values())==
          prices['profiles']['all']['rows'],'unit coverage')
    check(isinstance(index_gaps,list) and all(row['missing'] and row['source'] in meta['links']
                                             for row in index_gaps),'retained index gaps')
    deps=(win,first,W/'原始时序.json',previous,amount,C/'影响汇总.json',LATE/'范围.json')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),references={str(p):sha(p) for p in deps},
         days=meta['counts'],counts={k:dict(v) for k,v in groups.items()},cohort_20051009=dict(gaps),
         examined=sizes,incomplete_index_rows=index_gaps,rows=rows,eligible=False,published=False)

if __name__=='__main__':
    with external_output_lock(M/'历史时序全日索引回查.lock'):
        guard(OUT,3<<30)
        OUT.mkdir(parents=True,exist_ok=True)
        result=assemble()
        print(save_new(OUT/'日期回读.json',result),result['days'],result['counts'],result['cohort_20051009'],sum(result['examined'].values()))
