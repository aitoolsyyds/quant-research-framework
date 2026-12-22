"""Retain public Nasdaq Security Status Updates, with bounded requests and exact page checks."""
import argparse,html,re,time
from collections import Counter
from datetime import date,datetime,timedelta
from pathlib import Path
from urllib.error import HTTPError,URLError
from urllib.parse import urlencode
from center import O,M,V,check,guard,now,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from issuer_basis import public
from symbol_claims import POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'交易所证券状态'/sha(SCRIPT)[:16]
RAW=O/'01_原始数据源/交易所官方数据'
PAGE='https://www.nasdaqtrader.com/Trader.aspx?'
ID='nasdaq-security-status-updates'
SCOPE=[('2026-11-01','2026-12-11'),('2026-01-01','2026-10-31'),('2025-01-01','2025-12-31'),('2024-01-01','2024-12-31')]
FIELDS=['Effective Date','Symbol','Company Name','Issue Event','Downgrade Reason','Old Financial Status','New Financial Status']
POLICY=dict(BASE,目标='从纳斯达克公开证券变动表恢复交易所公布的事件和生效日。保留完整页、原始顺序和定位。',
    范围='官方表单最早日 2024-01-01 至冻结股票报价末日。分年，另拆最近区间，不按代码过滤。不外推到此前。',
    业务边界='证券状态表的名称和代码变动可能仅列新名。删除与暂停不视为届时已知的退市，不推算交易资格或完整主档。',
    输入='Nasdaq Trader Security Status Updates 官网分页、时间范围、采集时刻和原件摘要。',
    判断规则='逐页验证实际页码、终页、表头、日期范围和跨页时间顺序。保存完全重复的行。对照独立 HTML 解析和差异样本。',
    核验依据=PAGE+'id='+ID,容差='日期、页码、原文和条数零容差。公开窗口可能有事后修订。',
    输出='分区范围、原页信息、每行的页面和序号、交易所生效日。缺件不签发窗口回执。',
    异常分类='缺页、拒绝、网络问题、页漂移、字段变化、窗口外日期、无键、重行或无对应供应商引用。',
    修复方法='按原始页和独立公告追查，重读原件。已保存页遇变化保留旧版重开。',
    修复边界='不添加空缺日，不按同名合并，不授权自动改写资格或价格。',
    关联影响='Q02、Q03、Q04、Q09、Q14、Q19、Q21、Q22 及按用途的历史证券池。',
    独立验收='从原始表格独立重读全部七列，复核首尾页、缺页、错页、残行、代码复用和同日多事件。',
    失败恢复='无参仅核已有资料。限定新增页数并逐一请求。拒绝与限流不重试。先查异常回执与原件，再确定恢复范围。',
    完成条件='仅可确认绑定范围的可见表格。实际交易、标的连续性、首次可知、覆盖外历史及用途资格须分别验收。')
def locate(lo,hi,k):
    a,b=[date.fromisoformat(z).strftime('%m/%d/%Y') for z in (lo,hi)]
    return RAW/('NasdaqStatus-'+a.replace('/','')+'-'+b.replace('/','')+'-'+str(k)+'.html'),PAGE+urlencode({'id':ID,'from':a,'to':b,'page':k})
def parse(v,lo,hi,k,last):
    check(v.count('id="ResultsGrid"')==1 and 'min="2024-01-01"' in v,'公式或日期选择范围发生变化')
    root=v.split('id="ResultsGrid"')[1]
    body,rest=root.split('</table>',1)
    check(re.findall(r'<th\b[^>]*>(.*?)</th>',body,re.S)==FIELDS,'标题')
    page,=re.findall(r'pgntn-crrnt">\s*(\d+)\s*</span>',rest)
    end=re.findall(r'page=(\d+)"\s+class="pgntn-ctrl">\s*Last',rest)
    check(int(page)==k and len(end)<=1,'页码')
    n=int(end[0]) if end else k
    check((last is None or n==last) and 1<=k<=n and bool(end)==(k<n),'末页变化')
    check(('Next ›' in rest) and (k<n or re.search(r'<span[^>]*>\s*Next',rest)),'末页标记')
    tr=re.findall(r'<tr\b[^>]*>(.*?)</tr>',body,re.S)
    check(len(tr)==body.count('<tr')==body.count('</tr>') and body.count('<td')==7*(len(tr)-1),'不完整行')
    out=[]
    for num,row in enumerate(tr[1:],1):
        cells=[html.unescape(x).strip() for x in re.findall(r'<td[^>]*>(.*?)</td>',row,re.S)]
        check(len(cells)==7 and all('<' not in x or not re.search(r'<[a-zA-Z][^>]*>',x) for x in cells),'字段格式')
        day=date.fromisoformat(cells[0]).isoformat()
        check(cells[0]==day and lo<=day<=hi and cells[1] and cells[3],'范围或空键')
        out.append([k,num]+cells)
    check((len(out)==50 if k<n else 0<len(out)<=50),'页大小')
    return n,out
def run(limit,take):
    guard(OUT,4<<30)
    check(0<=limit and 1<=take<=len(SCOPE),'范围')
    OUT.mkdir(parents=True,exist_ok=True)
    p=RAW/'NasdaqStatus-20261214-page1.html'
    check('min="2024-01-01"' in p.read_text() and sha(p)==read(p.with_suffix('.json'))['sha256'],'表单')
    binding=save_new(OUT/'规则.json',dict(script=sha(SCRIPT),plan=sha(PLAN),rule=RULE,snapshot=V,policy=POLICY,
      fields=FIELDS,windows=[list(a) for a in SCOPE],entry=sha(p),entry_source=sha(p.with_suffix('.json'))))
    remaining=limit
    refs={}
    for lo,hi in SCOPE[:take]:
        last=None
        k=1
        pages=[]
        rows=[]
        while last is None or k<=last:
            guard(OUT,4<<30)
            f,url=locate(lo,hi,k)
            info=f.with_suffix('.json')
            if not f.is_file():
                if remaining<1:
                    print('未取',lo,k,last,flush=True)
                    return
                check(not info.exists() and not f.with_suffix('.part').exists(),'缺少原件')
                check(not list(RAW.glob(f.stem+'-failed-*.json')),'先核失败记录')
                time.sleep(1.25)
                try:public(f.name,url)
                except (URLError,TimeoutError,ConnectionError,ValueError,RuntimeError) as exc:
                    path=RAW/(f.stem+'-failed-'+str(time.time_ns())+'.json')
                    save_new(path,dict(url=url,at=now(),error=type(exc).__name__,status=getattr(exc,'code',None),
                        wait=exc.headers.get('Retry-After') if isinstance(exc,HTTPError) else None))
                    raise
                remaining-=1
            r=read(info)
            check(r['path']==str(f) and r['url']==url and r['sha256']==sha(f),'页面来源')
            last,lines=parse(f.read_text(encoding='utf-8-sig'),lo,hi,k,last)
            pages.append(dict(page=k,file=str(f),sha256=r['sha256'],proof=sha(info),fetched=r['at'],rows=len(lines)))
            rows.extend(lines)
            if k==1 or k%20==0:print(lo,k,last,len(rows),flush=True)
            k+=1
        check(len(pages)==last and all(x[2]<=y[2] for x,y in zip(rows,rows[1:])),'连续页')
        stats=Counter(v[5] for v in rows)
        refs[lo]=save_new(OUT/(lo+'.json'),dict(binding=binding,pages=pages,start=lo,stop=hi,stats=stats,records=rows,eligible=False))
        print(lo,len(rows),stats,refs[lo],flush=True)
    if take==len(SCOPE):
        check(all(date.fromisoformat(SCOPE[i+1][1])+timedelta(days=1)==date.fromisoformat(lo)
                  for i,(lo,_) in enumerate(SCOPE[:-1])) and sha(SCRIPT)[:16]==OUT.name,'区间或脚本变化')
        f=OUT/'窗口汇总.json'
        print(f,save_new(f,dict(binding=binding,refs=refs,eligible=False)))
if __name__=='__main__':
    a=argparse.ArgumentParser()
    a.add_argument('--fetch-limit',type=int,default=0)
    a.add_argument('--windows',type=int,default=len(SCOPE))
    args=a.parse_args()
    with external_output_lock(M/'证券状态取证.lock'):run(args.fetch_limit,args.windows)
