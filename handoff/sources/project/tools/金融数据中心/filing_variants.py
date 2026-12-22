"""Supplement frozen symbol and first-price scopes with all current-report form variants."""
from pathlib import Path
from datetime import date,timedelta
from collections import Counter,defaultdict
import argparse,json,re,time,zipfile
from center import guard,check,external_output_lock,M,V,now,read,sha
from governance import WORK,RULE,PLAN
from evidence import save_new
from symbol_filings import OUT as CHANGE,FIELDS,path,accepted,RAW,fetch
from first_price_filings import REPORT as PRICE
from first_price_filings_check import rebuild
from form13_times import archive,verify_package
from merger_source import PACKAGE,RECEIPT,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'换码与首价特殊表单'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'补充.json'
POLICY=dict(BASE,目标='排除固定表类名单漏掉8-K或6-K衍生表单的影响。',
 范围='全部18个原换码窗和1672个原首价窗，分别保留主体、观察及交叠来源，含无记录窗口。',
 判断规则='原窗不变。对表类去除标点并转大写后以8K或6K为前缀。双向核原记录及全衍生表单，不以是否有报价筛选。',
 独立验收='复读第二版提交索引，按日期差重建窗口并核对新增申报号、文件名、申报日及时刻，逐件查SEC存档。')
def freeze():
    regular=CHANGE/'范围.json'
    check(sha(regular)=='a2be88fae02333ca0552f6ad0e176d71d8e402023e2509213d919b91d167dddf'
        and sha(PRICE)=='75ddba423a77f11818bf936de786ad2bc7d810f876b12a219fcf60699b682e45','窗口')
    routine=read(regular);prices=read(PRICE)
    check(routine['plan']==prices['plan']==sha(PLAN) and sha(PACKAGE)==prices['archive']==read(RECEIPT)['digest'],'归档')
    windows=defaultdict(list);old={}
    for n,x in routine['windows'].items():
        key='change/'+n
        windows[x['issuer']['cik']].append((key,date.fromisoformat(n.split('-',1)[1])))
        old[key]=x
    for x in prices['records']:
        key='price/'+str(x['id'])
        windows[x['cik']].append((key,date.fromisoformat(x['day'])))
        old[key]=x
    check(len(windows)==1636 and len(old)==1690,'分母')
    forms=set();tasks={};matches={k:[] for k in old};freq=Counter()
    def applicable(s):return re.sub('[^A-Z0-9]','',s.upper()).startswith(('8K','6K'))
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,items in windows.items():
            main='CIK'+cik+'.json'
            profile=json.loads(z.read(main))
            check(int(profile['cik'])==int(cik),'主体')
            for name in [main]+[x['name'] for x in profile['filings']['files']]:
                batch=profile['filings']['recent'] if name==main else json.loads(z.read(name))
                check(all(len(batch[k])==len(batch['form']) for k in FIELDS),'索引列')
                for j,form in enumerate(batch['form']):
                    if not applicable(form):continue
                    forms.add(form)
                    hit=batch['filingDate'][j]
                    for key,day in items:
                        if not old[key]['start']<=hit<=old[key]['stop']:continue
                        check(-30<=(date.fromisoformat(hit)-day).days<=14,'日期')
                        row=dict(cik=cik,ordinal=j,member=name,**{k:batch[k][j] for k in FIELDS})
                        acc=cik+'-'+row['accessionNumber']
                        check(tasks.setdefault(acc,row)==row,'申报键')
                        matches[key].append(acc)
                        freq[key.split('/')[0]+' '+form]+=1
    extra=defaultdict(list)
    for key,case in old.items():
        prior=(prices if key.startswith('price') else routine)['tasks']
        prev={k for k in case['files'] if applicable(prior[k]['form'])}
        check(prev<=set(matches[key]) and all(prior[k]==tasks[k] for k in prev),'原范围')
        for acc in set(matches[key])-prev:extra[acc].append(key)
    ref=verify_package()
    previous,links,absent=rebuild(archive,windows,forms)
    check(not absent and len(extra)==8,'新增数或索引缺件')
    for k,items in extra.items():
        check(k in previous and all(previous[k][f]==tasks[k][f] for f in FIELDS)
              and set(items)=={u for u,v in links.items() if k in v},'旧版核对 '+k)
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,prior=ref,archive=prices['archive'],
        symbol=sha(regular),price=sha(PRICE),forms=sorted(forms),counts=dict(freq),matches=matches,additional=dict(extra),
        tasks={k:tasks[k] for k in sorted(extra)},earlier={k:previous[k] for k in sorted(extra)},eligible=False)
def run(limit):
    guard(OUT,4<<30)
    cfg=freeze()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCOPE,cfg)
    print(cfg['counts'],cfg['additional'],flush=True)
    refs={};started=0
    for k,row in cfg['tasks'].items():
        f=path(row)
        if not f.exists():
            if started>=limit:continue
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists() and
                not list(OUT.glob(k+'-failed-*')) and 2000<row['size']<30000000,'断点')
            time.sleep(1.1);started+=1
            try:fetch(str(f.relative_to(RAW)))
            except Exception as e:
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=binding,
                    error=type(e).__name__,code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
        refs[k]=accepted(row)
        check(refs[k]['same_length'],'文件大小')
    if len(refs)==len(cfg['tasks']):
        print(save_new(REPORT,dict(binding=binding,files=refs,eligible=False)))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit
    check(0<=n<=8,'请求数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
