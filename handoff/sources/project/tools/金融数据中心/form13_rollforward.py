"""Roll the 13F census forward from the existing archive, including filers outside the vendor master."""
from collections import Counter,defaultdict
import json
from pathlib import Path
import re
import zipfile
from center import check,read,sha,guard,M,V,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from sec_snapshot import verify,PACKAGE,RECEIPT
from form13_times import FORMS,FIELDS
from form13_positions import POLICY as BASE
from form13_direct import OUT as ORIGINAL,DAY
from form13_version_check import OUT as AUDIT

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓索引换期'/sha(SCRIPT)[:16]
TAG='5ce3cd81fd533f6b'
PRIOR=WORK/('目标与自检/季度持仓原件齐备-'+TAG+'.json')
POP=AUDIT/'申报分母.json'
JOBS=ORIGINAL/'申报目标.json'
POLICY=dict(BASE,目标='查明 10,022 个尚未覆盖的供应商持仓键并追溯同季的迟报、增报及非主档申报。',
    范围='12 月 12 日归档内全部 SEC 提交索引成员，按实际报告期取 2026 年三季度 HR 与 NT 及修订。同期登记但属其他报告期的记录分开。',
    业务边界='全部索引成员不等于所有法律义务人。管理人归属以原件核实。新索引不能倒推旧时点已知，不以 CIK 汇总代替证券核对。',
    输入='已通过 CRC 的新 SEC 提交索引、原 8,998 份去重申报、供应商主档和持仓原包分母。',
    输出='逐份申报定位、接收和登记时间、申报类型、初版变化、受影响管理人、通知和主档外记录。',
    判断规则='按档案 CIK 与申报号核双方，修改和退出与新增分列，报告期与申报日分开。按有明细原件的 HR 及修订完整性复核。',
    核验依据='原始压缩包、成员 CRC 与序号、原批次和已读取原件，独立反查所有成员。',
    容差='整数序号、标识、字节数及时间精确；不采用时间差或金额差容忍替代主体证据。',
    异常分类='新报、旧件消失、日期变化、披露主体重复、同主体多版、仅通知、无主档及无对应原件。',
    修复方法='另建增量证据层，受影响管理人当季全组重查。原有版本和无关组保留。',
    独立验收='从成员清单重建申报分母，独立对照旧索引、原件和供应商分区。逐管理人前后核对，保持未覆盖状态。',
    完成条件='原件、最新索引、对应版本及键级数量逐层对账。覆盖不自动签发历史资格。')
def run():
    guard(OUT,4<<30)
    new=verify()
    check(sha(PRIOR)=='d09983ba2021f3f1b347c253dc99af0c123ada8c440b9a20279d7803239ef247' and
          sha(POP)==read(PRIOR)['evidence'][str(POP)] and sha(JOBS)==read(ORIGINAL/'逐件回读-249c903bf4566237.json')['manifest'],'先前版本')
    original=read(JOBS)['tasks']
    people=read(POP)['people']
    OUT.mkdir(parents=True,exist_ok=True)
    spec=dict(snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,quarter=DAY,program=sha(SCRIPT),
              archive=new,day=DAY,original=sha(JOBS),prior=sha(PRIOR),population=sha(POP),forms=FORMS,columns=FIELDS)
    marker=save_new(OUT/'范围.json',spec)
    report=OUT/'增量范围.json'
    if report.exists():
        current=read(report)
        check(current['binding']==marker and all(sha(OUT/k)==h for k,h in current['refs'].items()),'完成件')
        print(report,sha(report),current['counts'])
        return
    stats=Counter()
    now={}
    other=[]
    types=Counter()
    with zipfile.ZipFile(PACKAGE) as z:
        check(len(z.filelist)==len(z.NameToInfo)==read(RECEIPT)['entries'],'压缩成员')
        for i,member in enumerate(z.filelist):
            if i%100000==0:
                guard(OUT,3<<30)
                print('members',i,len(now),flush=True)
            name=member.filename
            raw=z.read(member)
            if name=='placeholder.txt':
                stats['placeholder']+=1
                continue
            match=re.fullmatch(r'CIK(\d{10})(-submissions-\d+)?\.json',name)
            check(match,'索引文件名')
            cik=match[1]
            stats['history' if match[2] else 'root']+=1
            if b'13F-' not in raw and b'\\u' not in raw:continue
            payload=json.loads(raw)
            if match[2]:
                data=payload
            else:
                check(int(cik)==int(payload['cik']),'主档身份')
                data=payload['filings']['recent']
            forms=data['form']
            check(all(len(data[k])==len(forms) for k in [*FIELDS,'size']),'字段个数')
            for j,form in enumerate(forms):
                if form not in FORMS:continue
                stats['all_filing_rows']+=1
                stamp=data['filingDate'][j]
                day=data['reportDate'][j]
                if day!=DAY and stamp<DAY:continue
                a=data['accessionNumber'][j]
                r=dict(cik=cik,accession=a,form=form,filed=stamp,stamp=data['acceptanceDateTime'][j],day=day,
                       bytes=data['size'][j],primary=data['primaryDocument'][j],member=name,ordinal=j,crc=member.CRC)
                if day!=DAY:
                    other.append(r)
                    continue
                check(re.fullmatch(r'\d{10}-\d{2}-\d{6}',a) and (cik,a) not in now,'重复或缺申报号')
                now[cik,a]=r
                types[form]+=1
    previous={(x['cik'],x['accession']):x for x in original}
    hr={k:v for k,v in now.items() if v['form'] in ('13F-HR','13F-HR/A')}
    owners=Counter(a for _,a in now)
    changed=[];removed=[]
    for key,j in previous.items():
        if key not in hr:removed.append(list(key))
        elif any(hr[key][k]!=j[k] for k in ('filed','stamp','form')):changed.append(list(key))
    counts=Counter(c for c,a in hr)
    before=Counter(c for c,a in previous)
    detail=[]
    for c in sorted(set(counts)|set(before)|set(people)):
        v=people.get(c)
        amount=v['count'] if v else 0
        if not counts[c] and not before[c] and not amount:continue
        detail.append(dict(cik=c,vendor=v,prior=before[c],current=counts[c]))
    stats.update(dict(original=len(previous),hr=len(hr),new=len(hr.keys()-previous.keys()),managers=len(counts),
         unmatched_before=sum(v['count'] for c,v in people.items() if c not in before),
         unmatched_now=sum(v['count'] for c,v in people.items() if c not in counts),
         notice=len(now)-len(hr),owner_overlap=sum(n>1 for n in owners.values()),
         changed=len(changed),removed=len(removed),other_period=len(other)))
    check(stats['original']==8998 and stats['unmatched_before']==10022 and sha(SCRIPT)==spec['program'],'先前分母')
    refs={file:save_new(OUT/file,obj) for file,obj in [('本期.json',[now[k] for k in sorted(now)]),('其他报告期.json',other),
             ('管理人.json',detail),('异动.json',dict(removed=removed,changed=changed,added=[list(k) for k in sorted(hr.keys()-previous.keys())]))]}
    print(report,save_new(report,dict(binding=marker,refs=refs,counts=dict(stats),types=dict(types),eligible=False)),stats,types)
if __name__=='__main__':
    with external_output_lock(M/'持仓申报索引换期.lock'):run()
