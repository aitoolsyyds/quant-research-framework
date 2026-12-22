"""Refresh the original provider for all independently recorded additions on a missing observation, with next-day controls."""
from pathlib import Path
import argparse,json,hashlib,time
from urllib import parse,request,error
from center import M,V,A,check,guard,read,sha,external_output_lock,now
from governance import PLAN,RULE,WORK,SNAP
from evidence import save_new
from first_price_aliases import REPORT,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'实际新增首价供应商复查'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='复查所有交易所实际新增与模型缺价同日的报价，次一交易日作同码对照。只访问当前套餐已有 stocks。',
 范围='仅交易所日表内当日实际新增，含独立行情未见和无覆盖的对照组，按历史代码和快照代码各查一次。',
 输入='固定的 1672 个边界、2024 和 2025 年 Nasdaq 日表、历史和当前代码。仅请求观察日至次日。',
 输出='每个查询按非敏感参数记录、抓取时刻和原回复摘要。空结果与请求异常分开，严禁把旧回执挪作当前。',
 失败恢复='只读、本地受保护调用，默认离线。重核既有记录，限额、拒绝、传输错误保留状态并停止该路。',
 判断规则='单一供应商当次查询不能作独立核验。两天均无和仅首日无分别列出，防止将代码未知当作缺日。')
def jobs():
    check(sha(REPORT)=='5ad4ffb9fda23748609304dad08202547e7a588e361548b3ae575844404a51b6','队列来源')
    result={}
    for r in read(REPORT)['data']:
        if not any(a[5]=='Security Additions' for a in r['day_evidence'][r['symbol']]['nasdaq'] or []):continue
        for code in sorted({r['symbol'],r['current']}):
            name=str(r['id'])+'-'+code
            check(name not in result and code.isalnum() and code.isascii(),'查询键')
            result[name]={'ticker':code,'from':r['day'],'to':r['first'],'format':'json'}
    check(len(result)==22 and len({k.split('-')[0] for k in result})==19,'目标总数')
    return result
def fetch(params):
    key=(Path.home()/'.config/quant-research/sharadar.key').read_text().strip()
    check(bool(key),'未配置当前凭据')
    url=A+'data/stocks?'+parse.urlencode(dict(params,api_key=key))
    with request.urlopen(url,timeout=35) as response:
        b=response.read(1000000)
        check(response.status==200 and response.geturl()==url and len(b)<1000000 and key.encode() not in b,'响应异常')
        data=json.loads(b)
    return dict(at=now(),rows=data['data'],count=data['count'],digest=hashlib.sha256(b).hexdigest())
def run(limit):
    guard(OUT,3<<30)
    targets=jobs()
    (OUT/'范围回读').mkdir(exist_ok=True,parents=True)
    fields=read(SNAP)['stocks']['fields']
    mark=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
        policy=POLICY,targets=targets,endpoint='stocks',fields=fields,source=sha(REPORT),eligible=False))
    refs={};counts=[]
    for task,params in targets.items():
        p=OUT/'范围回读'/(task+'.json')
        guard(p,2<<30)
        if not p.exists():
            if limit<=0:print('下项',task,len(refs));return
            check(not list(OUT.glob(task+'-failure-*')),'需先诊断原错误')
            try:
                time.sleep(1.3)
                data=fetch(params)
            except Exception as e:
                retry=e.headers.get('Retry-After') if isinstance(e,error.HTTPError) else None
                save_new(OUT/(task+'-failure-'+str(time.time_ns())+'.json'),dict(at=now(),binding=mark,
                    request=task,error=type(e).__name__,status=getattr(e,'code',None),retry=retry))
                raise SystemExit(type(e).__name__+' '+str(getattr(e,'code',None))) from None
            check(len(data['rows'])==data['count'] and all(set(r)==set(fields) for r in data['rows']),'字段')
            save_new(p,dict(binding=mark,params=params,**data))
            limit-=1
        entry=read(p)
        days=sorted(r['date'] for r in entry['rows'])
        check(entry['binding']==mark and entry['params']==params and len(days)==len(set(days))==entry['count']
          and all(set(r)==set(fields) and r['ticker']==params['ticker'] and r['date'] in (params['from'],params['to'])
            for r in entry['rows']),'回读 '+task)
        counts.append([task,params['from'] in days,params['to'] in days])
        refs[task]=sha(p)
    f=OUT/'供应商对照.json'
    print(f,save_new(f,dict(binding=mark,files=refs,counts=counts,corrected=0,eligible=False)),counts,flush=True)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'日历.lock'):
        run(parser.parse_args().fetch_limit)
