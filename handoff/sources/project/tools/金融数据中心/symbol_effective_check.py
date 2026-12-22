"""Replay official alerts against the raw actions archive. Only adjust the derived venue symbol date."""
from collections import Counter
from datetime import date,datetime,timedelta
from html.parser import HTMLParser
from pathlib import Path
import csv,io,re,zipfile
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import acquisition,save_new
from governance import WORK,PLAN,RULE,SNAP
from nasdaq_status import RAW,OUT as NS
from nasdaq_status_check import OUT as CHECK
from symbol_effective import OUT as SOURCE,POLICY as BASE
from symbol_claims import FILES
from normalize import connect,quote
from field_lookup import Review
SCRIPT=Path(__file__)
OUT=WORK/'交易代码生效日更正层'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='重新提取市场公告中旧新证券及市场日期。建立单独的历史代码生效日更正层，不改供应商原始动作。',
    判断规则='以同一标的两端代码、公告标识、CUSIP、明确的市场日期与状态表对照，核对供应商动作和历史边界。跨版本或缺公告保留原问题。',
    输入='官方网页、交易所日表、发行人证据、公司行动原始 ZIP、已核键索引和原始边界。',
    输出='只读更正增量、相邻有效区间、原件版本、回退锚点及相关键。缺首次可知时刻一律不具有按时点使用资格。',
    独立验收='第二套 HTML 解析重建公告要素。原始行动 CSV 独立回查。对比改前、改后、回退、邻日及跨证券试例。',
    完成条件='只核实交易所代码边界。身份连续性、其他字段和实际可用时刻不随之核准。')
class Alert(HTMLParser):
    def __init__(self):
        super().__init__();self.words=[]
    def handle_data(self,s):
        self.words.extend(s.split())
def check_digit(s):
    if not s:return False
    if not re.fullmatch('[0-9A-Z]{8}[0-9]',s):return False
    return sum(int(c) for i,k in enumerate(s) for c in str(int(k,36)*(2 if i%2 else 1)))%10==0
def official(item):
    notice=item['notice']
    name=notice['alert']
    f=RAW/(name+'.html')
    info=f.with_suffix('.json')
    obj=read(info)
    check(sha(info)==notice['proof'] and obj==notice['original'] and sha(f)==obj['sha256'] and
         obj['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+name,'来源')
    a=Alert();a.feed(f.read_text(encoding='utf-8-sig'));a.close()
    t=' '.join(a.words)
    date_label=r'([A-Za-z]+ \d{1,2}, 2026)'
    day,=re.findall(date_label+r' Equity Corporate Actions Alert #2026 - '+name[-3:],t)
    check(datetime.strptime(day,'%B %d, %Y').date().isoformat()==notice['date_on_notice'],'日期')
    old=item['from_symbol'];new=item['to_symbol']
    if name=='ECA2026-873':
        m=re.search(r'PowerBank Corporation \((\w+)\) will effect .+?symbol change to (\w+)\. The reverse stock split and symbol change will become effective on \w+, '+date_label+r'\..+?CUSIP number will change to (\w+)\.',t)
        b,c,e,right=m.groups();left=None
    else:
        pairlist=re.findall(r'(?:(?:Current CUSIP: (\w+) New )?CUSIP: (\w+)) Current Symbol: (\w+) New Symbol: (\w+) (?:.{1,195}? )?Marketplace Effective Date: (?:\w+, )?'+date_label,t)
        pairs=[z for z in pairlist if z[2]==old and z[3]==new]
        check(len(pairs)==1,name+' 证券类别')
        left,right,b,c,e=pairs[0]
        if not left:
            check('CUSIP number will remain the same' in t,'无更换依据')
            left=right
    check(check_digit(right) and (not left or check_digit(left)) and
          (old,new,notice['old_cusip'],notice['new_cusip'])==(b,c,left,right),'证券')
    return datetime.strptime(e,'%B %d, %Y').date().isoformat()
def lookup(periods,day):
    matched=[z[1] for z in periods if z[2]<=day<z[3]]
    check(len(matched)==1,'重叠或遗漏')
    return matched[0]
def edges(periods,start,stop):
    a,b=[list(z) for z in periods]
    check(a[0]==b[0] and a[2]<stop<b[3] and a[3]==start==b[2] and a[1]!=b[1],'边界')
    a[3]=b[2]=stop
    return [a,b]
def controls():
    check(check_digit('037833100') and not check_digit('037833101'),'校验位')
    rows=[['id','OLD','01','03'],['id','NEW','03','06']]
    for broken in [[rows[0],['other','NEW','03','06']],[rows[0],['id','NEW','04','06']]]:
        try:edges(broken,'03','04')
        except (ValueError,AssertionError,RuntimeError):continue
        raise ValueError('混合主体或断点未检出')
    check(lookup(edges(rows,'03','04'),'03')=='OLD' and lookup(rows,'03')=='NEW' and lookup(rows,'02')=='OLD','控制组')
    return 5
def run():
    guard(OUT,4<<30)
    anchor=SOURCE/'生效日核对.json'
    cover=read(anchor)
    cfg=read(SOURCE/'范围.json')
    check(sha(anchor)=='1f88e086e5a50004d6ce48df506804d0616075d7fb0df6ea18a511e85662bc82' and
       all(sha(SOURCE/k)==v for k,v in cover['refs'].items()) and cfg['script']==sha(SCRIPT.with_name('symbol_effective.py'))
       and cfg['plan']==sha(PLAN) and cfg['release']==sha(NS/'2026-11-01.json') and cfg['status']==sha(CHECK/'2026-11-01.json')
       and sha(FILES/'periods.parquet')==cfg['periods'],'来源')
    indices=read(SOURCE/'事件.json')
    fixes=read(SOURCE/'候选边界.json')
    registry=read(NS/'2026-11-01.json')['records']
    inv=read(SNAP)
    review=Review()
    refs=acquisition()['tables']
    actions=Path(inv['actions']['path'])
    check(sha(actions)==refs['actions']['sha256'],'源包')
    expected={}
    for k,v in indices.items():
        if not v['notice']:continue
        d=official(v)
        check(d==v['notice']['effective'] and sum(z[2]==d and z[3]==v['to_symbol'] and z[5]=='Name/Symbol Changes' for z in registry)==1,k)
        check((k in fixes)==(v['provider']!=d),'差异集')
        expected[v['to_symbol'],v['from_symbol'],v['provider']]=(k,d)
    rows={}
    with zipfile.ZipFile(actions) as z,z.open('actions.csv') as member:
        reader=csv.DictReader(io.TextIOWrapper(member,encoding='utf-8-sig',newline=''),strict=True)
        for i,r in enumerate(reader,1):
            key=(r['ticker'],r['contraticker'],r['date'])
            if key not in expected or r['action']!='tickerchangefrom':continue
            k,d=expected[key]
            check(k not in rows,'重复动作')
            rows[k]=dict(number=i,original=r,effective=d)
    check(len(rows)==cover['notices']==8,'公告分母')
    results={}
    for key,x in fixes.items():
        orig=x['source_periods']
        check(x['old_hint']==rows[key]['original']['date'] and x['new_hint']==rows[key]['effective'] and x['known_at'] is None,'更正依据')
        adj=edges(orig,x['old_hint'],x['new_hint'])
        check(edges(adj,x['new_hint'],x['old_hint'])==orig,'回退')
        start=date.fromisoformat(x['start'])
        stop=date.fromisoformat(x['stop'])
        check(stop-start==timedelta(days=1) and all(lookup(orig,d)==lookup(adj,d) for d in
              ((start-timedelta(days=1)).isoformat(),x['stop'])) and lookup(orig,x['start'])==x['affected_code']
              and lookup(adj,x['start'])==x['prior_code'],'差异日')
        results[key]=dict(security=x['security'],field=x['field'],old=x['old_hint'],revised=x['new_hint'],base=orig,
           adjusted=adj,reason='NASDAQ_MARKET_EFFECTIVE_DATE',document=indices[key]['notice'],status='VENUE_DATE_CHECKED',
           known_at=None,market='NASDAQ',eligible=False)
    affected=[];bound={}
    with connect() as d:
        for name,spec in inv.items():
            names=spec['pk']
            if not {'ticker','date'}<=set(names):continue
            for part,m in review.cfg['parts'].items():
                if m['table']!=name or not (part.endswith('=2026') or part.endswith('/ALL')):continue
                file=Path(m['path'])
                check(sha(file)==m['sha256'],'分区')
                bound[part]=m['sha256']
                for key,x in fixes.items():
                    symbols=[x['prior_code'],x['affected_code']]
                    cond='ticker in (?,?)'
                    args=[str(file),x['start'],*symbols]
                    if 'contraticker' in names:
                        cond+=' or contraticker in (?,?)'
                        args.extend(symbols)
                    sql='select file_row_number,'+','.join(map(quote,names))+' from read_parquet(?,file_row_number=true,hive_partitioning=false) where date=? and ('+cond+') order by 1'
                    for nr,*vals in d.execute(sql,args).fetchall():
                        pk=dict(zip(names,vals))
                        z=review.resolve(name,pk,names)
                        check(z['ordinal']==nr and z['partition']==part and not z['eligible'],'原始键')
                        affected.append(dict(event=key,table=name,partition=part,ordinal=nr,pk=pk,eligible=False))
    check(all(any(r['table']=='stocks' and r['event']==k for r in affected) for k in fixes),'行情日期')
    cfg2=dict(script=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,prior=sha(anchor),actions=sha(actions),inputs=bound,
       review=review.digest,tests=controls())
    OUT.mkdir(parents=True,exist_ok=True)
    refs={n:save_new(OUT/n,z) for n,z in [('范围.json',cfg2),('行动.json',rows),('更正.json',results),('关联键.json',affected)]}
    p=OUT/'边界复核.json'
    out=dict(refs=refs,checked=len(rows),changes=len(results),tables=Counter(v['table'] for v in affected),eligible=False)
    print(p,save_new(p,out),out['tables'])
if __name__=='__main__':
    with external_output_lock(M/'证券边界复核.lock'):run()
