"""Separate issuer narration, exchange effective day, provider events and as-of knowledge."""
import re,sys,time
from collections import Counter
from datetime import date,datetime
from pathlib import Path
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from issuer_basis import public,clean
from holding_identity import valid
from nasdaq_status import RAW,SCOPE,OUT as NS
from nasdaq_status_check import OUT as INDEP,replay
from normalize import connect
from symbol_claims import FILES,OUT as CLAIMS,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'交易所生效日与证券边界'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐事件区分生效日、法律完成日、申报时刻和供应商行动日。将可证明的市场代码时点单列为更正候选。',
    范围='前次 18 个事件全部保留，8 份变动公告和 2026-11-01 至 2026-12-11 全部公开状态行。不按近似日期选择多条同码公告。',
    业务边界='代码与有效日期只限交易所公布的标的。去向市场停牌、旧市场退市、证券资格、首笔成交和信息首次可用均分开。暂不发布。',
    输入='逐事件发行人披露判读、Nasdaq Trader 原始公告及证券状态表、证券区间、公司行动。',
    判断规则='同时核旧、新代码、公告所述交易日、变更类型及公开日表。只列状态新代码不证明对应关系。权证与普通股及多次使用的代码不得互代。',
    核验依据='https://www.nasdaqtrader.com/Trader.aspx?id=nasdaq-security-status-updates 及各 ECA 原件。',
    容差='事件日和证券标识精确相符。不把相差一天设为自动通过。',
    输出='每项原件位置、候选关系、原日期与新日期、未覆盖原因。非交易类日期字段不自动替换。',
    异常分类='缺公告、同码多次、角色变化、公告与日表不符、发行人与市场不符、日期差、仅见停牌、预期未发生。',
    修复方法='只调整候选的交易代码生效边界。母表、原始证券映射、价格与财报一律不动。复核依赖及对照后才能另行裁决。',
    修复边界='市场公告与同所状态表属同源。原件日期不推定市场开盘前已可知。衍生区间必须重验。',
    关联影响='Q03、Q04、Q09、Q14、Q20、Q21、Q22；不取代完整历史股票池。',
    独立验收='按公司行动 ZIP 原键和原始 HTML 对照公告表格并查差异日。检查同码历史、暂时换码、权证及交易场所反例。',
    失败恢复='按固定摘要离线回放。公告有更新则保留旧件并按新版本核实。未取得的公告不推测。',
    完成条件='18 个事件全部有状态。受影响的候选边界均须经独立复核，全部保留未批准。')
# (original code, issuer decision ID, Nasdaq release, destination, disclosed date, CUSIPs)
NOTICES=[
 ('LAB','195703-2026-12-08',914,'TRLN','2026-12-09','34385P207','89469J105'),
 ('OMEX','198437-2026-12-09',922,'AOMC','2026-12-10','676118300','028710101'),
 ('OMH','639847-2026-12-07',910,'OMSW','2026-12-08','G6S38M131','G6S44B103'),
 ('PBK','641631-2026-11-30',873,'POWB','2026-11-30',None,'73933V209'),
 ('BKHA','641563-2026-11-23',857,'VESI','2026-11-23','G1148A101','925370108'),
 ('MACI','641950-2026-11-23',858,'EVRL','2026-11-23','G6004G100','30036W104'),
 ('CCHH','645353-2026-12-04',893,'FDVS','2026-12-04','G1993F114','G36179102'),
 ('SLE','111335-2026-12-03',897,'SUPA','2026-12-03','86804F509','86804F509')]
def bulletin(old,n,new,d,left,right,fetch):
    filename='ECA2026-'+str(n)
    path=RAW/(filename+'.html')
    url='https://www.nasdaqtrader.com/TraderNews.aspx?id='+filename
    if not path.exists():
        check(fetch and not path.with_suffix('.json').exists(),'缺件 '+filename)
        time.sleep(1.25)
        public(path.name,url)
    meta=path.with_suffix('.json')
    r=read(meta)
    check(sha(path)==r['sha256'] and r['url']==url and Path(r['path'])==path,'公告绑定')
    text=clean(path.read_text(errors='replace'))
    title='Equity Corporate Actions Alert #2026 - '+str(n)
    check(title in text and valid(right) and (not left or valid(left)),'标题或标识')
    label=re.search(r'(\w+ \d{1,2}, \d{4}) '+title,text)[1]
    day=datetime.strptime(label,'%B %d, %Y').date().isoformat()
    s=text.split('Category:',1)[1].split('If you would',1)[0]
    dstr=date.fromisoformat(d).strftime('%B %-d, %Y')
    if n==873:
        check('PowerBank Corporation (PBK)' in s and 'symbol change to POWB' in s and
             'become effective on Monday, '+dstr in s and 'CUSIP number will change to '+right in s,'叙述公告')
    else:
        marker='Current Symbol: '+old+' New Symbol: '+new+' '
        check(s.count(marker)==1,'股票与权证分离')
        before,after=s.split(marker)
        check(re.search('Marketplace Effective Date: (?:[a-zA-Z]+, )?'+dstr,after) and
              (('Current CUSIP: '+left+' New CUSIP: '+right) in before if left!=right else ('CUSIP: '+left in before and 'remain the same' in s)),'生效日及标识')
    return dict(original=r,proof=sha(meta),date_on_notice=day,old_cusip=left,new_cusip=right,effective=d,alert=filename)
def run(fetch=False):
    guard(OUT)
    original=CLAIMS/'逐项核对.json'
    check(sha(original)=='c43aebcb2968075516fecbce14ba6e9b19536b4f58ebefbbfd395fd89b3df9fc' and
          sha(CLAIMS/'事件.json')==read(original)['refs']['事件.json'],'旧判读')
    cases=read(CLAIMS/'事件.json')
    history=replay(*SCOPE[0])
    alerts={}
    for old,k,n,new,d,left,right in NOTICES:
        check([cases[k][c] for c in ('from_symbol','to_symbol')]==[old,new] and k not in alerts,'对照身份')
        alerts[k]=bulletin(old,n,new,d,left,right,fetch)
    scope=dict(version=RULE,snapshot=V,plan=sha(PLAN),script=sha(SCRIPT),policy=POLICY,issuer=sha(original),
           release=sha(NS/'2026-11-01.json'),status=sha(INDEP/'2026-11-01.json'),
           edges=sha(FILES/'edges.parquet'),periods=sha(FILES/'periods.parquet'))
    rows={};changes={}
    with connect() as db:
        for key,x in cases.items():
            old,new=x['from_symbol'],x['to_symbol']
            event=x['provider_event']
            candidate='SHARADAR:'+key.split('-')[0]
            active=SCOPE[0][0]<=event<=SCOPE[0][1]
            selected=[z for z in history if z[3] in (old,new)] if active else []
            days=[z[2] for z in selected if z[3]==new and z[5]=='Name/Symbol Changes']
            halted=[z[2] for z in selected if z[3]==old and z[5]=='Issue Suspensions']
            link=alerts.get(key)
            cls='OUTSIDE_WINDOW' if not active else ('SUSPENSION_ONLY' if halted else 'NAME_OR_SYMBOL_ONLY' if days else 'OTHER' if selected else 'NO_STATUS_LINK')
            if link:
                d=link['effective']
                check(days.count(d)==1 and link['date_on_notice']<=d,'日表')
                check((x.get('reported_day') or x.get('scheduled_day') or d)==d,'发行人指向其他日期')
                matched=db.execute("""select security_id from read_parquet(?) where ticker=? and action='tickerchangefrom'
                                and date=? and contraticker=?""",[str(FILES/'edges.parquet'),new,event,old]).fetchall()
                check(matched==[(candidate,)],'供应商原键 '+key)
                periods=db.execute("""select security_id,symbol_hint,valid_from,valid_to,known_from,eligible from read_parquet(?)
                   where ticker=? and (valid_from=? or valid_to=?) order by valid_from""",[str(FILES/'periods.parquet'),new,event,event]).fetchall()
                check(len(periods)==2 and all(r[0]==candidate and r[-1]=='NO' for r in periods) and
                     [r[1] for r in periods]==[old,new] and periods[0][2]<d<periods[1][3],'两侧区间')
                cls='DAY_AGREES' if event==d else 'BOUNDARY_DIFFERENCE'
                if event!=d:
                    changes[key]=dict(source=key,security=candidate,field='exchange_symbol_effective_day',old_hint=event,new_hint=d,
                       source_periods=[list(z) for z in periods],start=min(event,d),stop=max(event,d),affected_code=new,prior_code=old,
                       issuer_status=x['status'],known_at=None,status='CANDIDATE',eligible=False)
            rows[key]=dict(from_symbol=old,to_symbol=new,provider=event,issuer=x,classification=cls,
                status_candidates=selected,name_or_code_dates=days,suspension=halted,notice=link,eligible=False)
    check(len(rows)==18 and set(changes)=={'195703-2026-12-08','198437-2026-12-09','639847-2026-12-07'}
          and rows['198437-2003-11-18']['notice'] is None and rows['198422-2026-12-03']['suspension']==['2026-12-02'],'控制')
    OUT.mkdir(exist_ok=True,parents=True)
    refs={n:save_new(OUT/n,z) for n,z in [('范围.json',scope),('事件.json',rows),('候选边界.json',changes)]}
    result=dict(refs=refs,states=Counter(x['classification'] for x in rows.values()),notices=len(alerts),eligible=False)
    p=OUT/'生效日核对.json'
    print(p,save_new(p,result),result['states'])
if __name__=='__main__':
    with external_output_lock(M/'交易所公告核对.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'选项')
        run(bool(sys.argv[1:]))
