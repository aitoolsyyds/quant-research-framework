"""Replay all three independent quote formats and distinguish an addition from an actual transaction."""
import re,sys
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import V,M,guard,check,read,sha,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from first_price_aliases import REPORT as ALIAS
from first_price_tape import OUT as TAPE
from first_price_query import OUT as API,POLICY as BASE
from first_price_review import PLAN_ID,OUT as INDEP
from key_clock_price_check import OUT as QUOTES
from nasdaq_status_check import Grid
from nasdaq_status import OUT as NS
from event_tape import ROOT,URL
from kibot_reference import LEDGER,inventory,BRANCH
from security_timeline import FILES

SCRIPT=Path(__file__)
OUT=WORK/'历史首价多源判定'/sha(SCRIPT)[:16]
REPORT=OUT/'核验.json'
POLICY=dict(BASE,目标='对所有旧版与新版共同缺价的首个边界，按当期代码、交易所实录、独立报价及监管报送判定可信度。区分缺行和缺日证据。',
    判断规则='辨别预告、实际新增、首笔公开成交报送、外部日线。实际新增、主体及普通股匹配、当日正量报送和独立正量原始行情均具备时列应有行。价格调整和复权仍须独立确认。',
    输入='旧原包和新版观察差，主档与历史代码，交易所原网页、监管报送原文件，三套独立行情口径、同日和后日供应商查询。',
    独立验收='重读所有历史代码价格文件，物理行号定位三种口径，重解析证券原始网页。监管日报、身份及供应商后日作对照，不将相同来源当成互证。',
    修复边界='不以交易所新增或当前代码反推存在成交，不以交易量子集、次日价格、档案缺席或相近数值生成更正。')
def replay_prices(items,cache):
    targets=defaultdict(set)
    for v in items:
        for s in (v['symbol'],v['old'],v['current']):
            for d in (v['day'],v['first']):targets[s].add(d)
    expected=inventory()
    output=Counter()
    for mode,values in cache.items():
        check(set(values)==set(expected[mode])&set(targets),'报价范围')
        for s,ref in values.items():
            f=BRANCH/'raw/kibot'/mode/(s+'.csv')
            check(f==Path(ref['path']) and sha(f)==ref['digest']==expected[mode][s]['sha256'],'原件绑定')
            days={d[5:7]+'/'+d[8:]+'/'+d[:4]:d for d in targets[s]}
            seen=set()
            for i,b in enumerate(f.read_bytes().splitlines(),1):
                date=b[:10].decode('ascii')
                if date not in days:continue
                d=days[date]
                n,fields,mask=ref['values'][d]
                check(d not in seen and n==i and b.decode('ascii').split(',')==[date,*fields],'行情独立回查')
                a,h,l,c,q=map(Decimal,fields)
                check((mask&7==0)==(min(a,l,h,c)>0 and l<=min(a,c)<=max(a,c)<=h and q>=0),'价格边界')
                seen.add(d)
            check(seen==set(ref['values']),'缺席日期')
            output[mode]+=len(seen)
    return dict(output)

def official(items):
    notices=defaultdict(list)
    target={(r['day'],r['symbol']) for r in items}|{(r['first'],r['symbol']) for r in items}
    for y in ('2024','2025'):
        page=read(NS/(y+'-01-01.json'))['pages']
        for ix,row in enumerate(page,1):
            f=Path(row['file'])
            check(sha(f)==row['sha256'],'源页')
            grid=Grid()
            grid.feed(f.read_text(encoding='utf-8-sig'))
            grid.close()
            check(grid.validate(ix,len(page)),'页面边界')
            for n,cells in enumerate(grid.data[1:],1):
                d,s=cells[:2]
                if (d,s) in target:notices[d,s].append([ix,n,*cells])
    return notices

def feed(d,s):
    f=ROOT/('CNMSshvol'+d.replace('-','')+'.txt')
    m=read(f.with_suffix('.json'))
    check(m['url']==URL+f.name and m['sha256']==sha(f) and Path(m['path'])==f,'监管文件')
    lines=f.read_bytes().splitlines()
    check(lines[0].startswith(b'Date|Symbol|') and int(lines[-1])==len(lines)-2,'报送范围')
    rows=[]
    for i,line in enumerate(lines[1:-1],2):
        day,name,sv,ex,v,venue=line.decode('ascii').split('|')
        check(day==d.replace('-','') and venue!='O','监管日期')
        if name==s:rows.append([i,v,venue])
    check(len(rows)<=1,'报送重复')
    return dict(source=m,exact=rows,positive=bool(rows and Decimal(rows[0][1])>0))

def issuer(name):
    v=re.sub(' class a| common stock| common shares','',name.lower())
    return re.sub('[^a-z0-9]','',v.replace('corporation','corp'))

def run():
    guard(OUT,4<<30)
    f=API/'供应商对照.json'
    check(sha(f)=='c85ce79d39ba73c54d923e7a1bec3f575714676eb7a17c8a7a5d86546b83b06b' and
         read(f)['binding']==sha(API/'范围.json') and sha(ALIAS)=='5ad4ffb9fda23748609304dad08202547e7a588e361548b3ae575844404a51b6'
         and sha(TAPE/'计划.json')==PLAN_ID,'比对范围')
    cfg=read(ALIAS.parent/'来源.json')
    source=read(ALIAS)
    cache=ALIAS.parent/'独立报价位置.json'
    check(sha(ALIAS.parent/'来源.json')==source['binding'] and sha(cache)==source['quotes'] and cfg['ledger']==sha(LEDGER)
          and cfg['index']==sha(FILES/'区间.json') and sha(FILES/'periods.parquet')==read(FILES/'区间.json')['files']['periods.parquet'],'基础证据')
    quotes=read(cache)['quotes']
    items=source['data']
    independent=replay_prices(items,quotes)
    notices=official(items)
    check(len(items)==1672 and {v['id'] for v in items}=={v[0] for v in read(TAPE/'计划.json')['boundary']},'证券')
    docs={};summary=Counter();result=[]
    for task,h in read(f)['files'].items():
        p=API/'范围回读'/(task+'.json')
        data=read(p)
        check(sha(p)==h and data['binding']==read(f)['binding'] and data['params']==read(API/'范围.json')['targets'][task],'接口回读')
        docs[task]=data
    tapes=read(QUOTES/'范围.json')['files']
    with connect() as db:
        for t,files in tapes.items():
            check(all(sha(Path(p))==h for p,h in files.items()),'分区')
            db.read_parquet(list(files),hive_partitioning=False).create_view(t)
        byid={int(i):(s,n,c) for i,s,n,c in db.execute("""select permaticker,ticker,name,category from tickers where "table"='stocks'""").fetchall()}
        periods=defaultdict(list)
        for i,t,lo,hi in db.execute('select security_id,symbol_hint,valid_from,valid_to from read_parquet(?)',[str(FILES/'periods.parquet')]).fetchall():
            periods[i].append((t,lo,hi))
        prices={r[:2]:r[2:] for r in db.execute("""select ticker,date,open,high,low,close,volume,closeadj,closeunadj
             from stocks where ticker in (select unnest(?)) and date between '2024-01-01' and '2025-12-31'""",
             [[a['params']['ticker'] for a in docs.values()]]).fetchall()}
    for x in items:
        n,t,s,d,e=x['id'],x['current'],x['symbol'],x['day'],x['first']
        key='SHARADAR:'+str(n)
        check([name for name,lo,hi in periods[key] if lo<=e<hi]==[s] and not any(lo<=d<hi for _,lo,hi in periods[key]),'历史候选')
        for role in ('day','first'):
            when=x[role]
            v=x[role+'_evidence'][s]
            check(v['nasdaq']==(notices[when,s] if when>='2024' else None),'交易所')
            for mode,b in quotes.items():
                row=b.get(s,{}).get('values',{}).get(when)
                state=('NO_ARCHIVE' if s not in b else 'NO_DAY' if not row else 'INVALID' if row[2]&7
                       else 'POSITIVE' if Decimal(row[1][4])>0 else 'NO_VOLUME')
                check(state==v['kibot'][mode],'原行情标记')
        add=[a for a in notices[d,s] if a[5]=='Security Additions']
        if not add:continue
        check(len(add)==1,'同码多条新增')
        api=docs[str(n)+'-'+t]
        check(api['count']==1 and api['rows'][0]['date']==e and (t,d) not in prices,'缺首日')
        observed=api['rows'][0]
        compare=prices[t,e]
        check(all(Decimal(str(observed[k]))==Decimal(u) for k,u in zip(
          ['open','high','low','close','volume','closeadj','closeunadj'],compare,strict=True)),'次日价格版本')
        tape=feed(d,s)
        code,name,category=byid[n]
        same=issuer(name)==issuer(add[0][4]) and s==code==t and 'Common Stock' in category and not x['prior_intervals']
        independent_quote=x['day_evidence'][s]['kibot']['raw']=='POSITIVE'
        next_quote=quotes['raw'].get(s,{}).get('values',{}).get(e)
        next_exact=Decimal(next_quote[1][3])==Decimal(compare[-1]) if next_quote else None
        label='G' if same and tape['positive'] and independent_quote else 'D'
        summary[label]+=1
        result.append(dict(id=n,date=d,exchange=add[0],symbol=s,issuer=name,classification=label,identity=same,
            first=e,next_close_exact=next_exact,regulatory=tape,independent=independent_quote,reference=x['day_evidence'][s],
            api=[str(n)+'-'+u for u in sorted({t,s})]))
    check(len(result)==19 and len(docs)==22 and sum(summary.values())==19,'完整对照组')
    OUT.mkdir(exist_ok=True,parents=True)
    r=dict(program=sha(SCRIPT),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),source=sha(ALIAS),provider=sha(f),
           inputs=sha(QUOTES/'范围.json'),independent=independent,summary=dict(summary),result=result,eligible=False,corrected=0)
    print(REPORT,save_new(REPORT,r),independent,dict(summary),[(v['symbol'],v['next_close_exact']) for v in result if v['classification']=='G'])
if __name__=='__main__':
    with external_output_lock(M/'历史首价独立复查.lock'):
        run()
