"""Read-only review of the frozen inputs. Never serves an accepted prediction dataset."""
import json,sys
from catalog import get_version,check_eligibility
from field_lookup import Review
from research_sibling_lookup import lookup as prior,load,PINS,COMP,PROOF,VOL,VINTAGE
from research_usage_coverage import REPORT,DOCS,DEP,SCOPE,LANES,V,sha,check,read,connect,Path,guard
from research_panel import RESULT,SRC
COVERAGE='be6105cb34578c7b4c331c134ae684c05fb201da270c043b2a74a5c8d227657f'
PIN={p:h for p,h,_ in DOCS}
TERMINAL_HASH='5dc69484f574de9e2215d6668971254ddf09d9bda19ec98534a1bb3a7ee166e7'
VOLUME_WINDOWS='fe877eb572088da2f3d550a4d6d855f3eddb0133ce4cee2d3c2b6dcb5afb0328'
VOLUME_SCALE='169a818f4f04dfbcd804224e960b2cfa6fbc1ebcabe3a1e28b140c417f46f382'
def fetch(db,sql,args):
    c=db.execute(sql,args)
    keys=[col[0] for col in c.description]
    return [dict(zip(keys,row)) for row in c.fetchall()]
def get_quality(dataset,key,fields=None,*,snapshot=V):
    a=Review().resolve(dataset,key,fields,snapshot=snapshot)
    if dataset in ('stocks','funds') and a['status']=='AUDIT_ONLY' and 'volume' in a['fields']:
        from volume_modes_windows import VERIFIED,PROOF as mode_hash
        with connect() as db:
            load(db,VERIFIED,mode_hash,'异常和对照','volumes')
            hits=fetch(db,'select * from volumes where product=? and ticker=? and date=?',[dataset,key['ticker'],key['date']])
            if hits:
                r,=hits
                check(r['volume']==a['fields']['volume']['raw'] and not r['eligible'],'源值')
                sources={str(VERIFIED):mode_hash}
                if r['vendor_conflict']:
                    from volume_modes_scale import REPORT as SCALE
                    load(db,SCALE,VOLUME_SCALE,'差异原因','scales')
                    sources[str(SCALE)]=VOLUME_SCALE
                    r['scale_test'],=fetch(db,'select outcome,scale0,control_n,counter_n from scales where ticker=? and d=? and permaticker=?',
                        [key['ticker'],key['date'],r['permaticker']])
                a['retrospective_only']=True
                a['volume_review']=dict(detail=r,sources=sources,applied=0,eligible=False,mode_order=['raw','split','full'])
    if dataset!='stocks' or a['status']=='UNOBSERVED':return a
    from venue_history_lookup import EXIT,EXIT_HASH
    from venue_exit_check import REPLAY,RP_HASH
    with connect() as db:
        if 'open' in a['fields']:
            from terminal_open_gate import REPORT as GATE
            load(db,GATE,TERMINAL_HASH,'常规开盘例外','halt')
            hit=fetch(db,'select * from halt where ticker=? and terminal_date=?',[key['ticker'],key['date']])
            if hit:
                rec,=hit
                check(not rec['regular_open_allowed'] and not rec['eligible'],'停牌保护')
                a['retrospective_only']=True
                a['regular_open_exception']=dict(**rec,sources={str(GATE):TERMINAL_HASH},applied=0)
        if set(a['fields']).intersection({'open','high','low','close','closeadj','closeunadj','volume'}):
            load(db,REPLAY,RP_HASH,'优先复核','ep')
            load(db,EXIT,EXIT_HASH,'末端冲突','tail_risk')
            review=fetch(db,"""select e.security_id,e.confirmed,e.prior_day,e.line0,e.prior_line,
                r.d observation,r.asof_day,r.adjustment,r.issue,r.risk,r.adsh,r.removal,
                r.issuer_later,r.exchange_later from ep e left join tail_risk r
                on e.security_id='SHARADAR:'||r.id and e.ticker=r.ticker and e.dt=r.dt
                where e.ticker=? and e.dt=? order by e.security_id,r.d""",[key['ticker'],key['date']])
            if review:
                a['retrospective_only']=True
                a['terminal_price_review']=dict(detail=review,scope='END_OF_SERIES_DIAGNOSTIC_ONLY',
                    applied=0,eligible=False,sources={str(REPLAY):RP_HASH,str(EXIT):EXIT_HASH})
        for f,k,t in [(COMP,'双开盘分层','c'),(PROOF,'实际范围','p'),(VOL,'旧诊断替代','v'),(VINTAGE,'两版影响','h')]:
            load(db,f,PINS[f],k,t)
        data=fetch(db,"""select c.id,c.new_line,c.old_line,c.event_line,c.vintage,c.pos,
           v.false_zero,v.original,v.new_volume,v.prior_day,v.new_day,h.old_key,h.open_changed,
           exists(select 1 from p where p.id=c.id and p.dt=c.dt and p.review_state='E') prior_open_conflict
           from c left join v using(id,dt) left join h using(id,dt)
           where c.ticker=? and c.dt=?""",[key['ticker'],key['date']])
    check(len(data)<=1,'ambiguous evidence')
    if data:
        hit=data[0]
        if 'volume' not in a['fields']:
            for k in ['false_zero','original','new_volume','prior_day','new_day']:hit.pop(k)
        if 'open' not in a['fields']:
            for k in ['open_changed','prior_open_conflict']:hit.pop(k)
        a['retrospective_only']=True
        a['dual_listing_review']=dict(detail=hit,scope='OLD_DIAGNOSTIC_ONLY',applied=0,
            sources={str(f):PINS[f] for f in (COMP,PROOF,VOL,VINTAGE)})
    return a

def lookup(purpose,snapshot,security_id,day,frequency):
    check(snapshot==V and frequency in ('day','month') and purpose in (*LANES.values(),'RETURN_LABELS'),'查询范围')
    check(purpose=='RETURN_LABELS' or (frequency=='month')==(purpose in ('MOM12_1','GP_AT')),'频率')
    from venue_history_lookup import venue
    a=prior(purpose,snapshot,security_id,day,frequency)
    v=venue(snapshot,security_id,day,frequency)
    if v['state']!='NOT_IN_REVIEW_SCOPE':
        check(v['outside_old_pool']==(a['state']=='OUTSIDE_OLD_PANEL'),'一致范围')
        if not v['outside_old_pool']:check(v['decision_day']==a['asof_day'],'交易场所截止')
    a['venue_review']=v
    check(a['review_only'] and not a['eligible'] and not a['applied'],'只读')
    args=[int(security_id.split(':')[1]),day,frequency=='month']
    proof={str(REPORT):COVERAGE}
    a.update(usage_receipts=proof,formal_version=get_version(),formal_use=check_eligibility(purpose),retrospective_only=True)
    with connect() as db:
        if a['state']=='OUTSIDE_OLD_PANEL':
            load(db,REPORT,COVERAGE,'池外待核','uk')
            a['outside_review']=fetch(db,'select * from uk where id=? and d=? and monthly=?',args)
            return a
        guard(REPORT)
        check(sha(REPORT)==COVERAGE,'覆盖版本')
        pins=read(REPORT)['source']
        def pin(p):
            check(pins[str(p)]==sha(p),'原输入')
            proof[str(p)]=pins[str(p)]
            return str(p)
        db.read_parquet(pin(RESULT.parent/day[:4]/'输入状态.parquet'),hive_partitioning=False).create_view('b')
        rec,=fetch(db,"select identity_hint,known_from,asof_day,cutoff_utc from b where id=? and d=? and monthly=?",args)
        check(rec['asof_day']==a['asof_day'] and rec['known_from'] is None,'资格时钟')
        a['historical_venue']=rec
        if purpose=='RETURN_LABELS':
            from research_usage_coverage import LAB
            load(db,LAB,PIN[LAB],'端点核查','lab');proof[str(LAB)]=PIN[LAB]
            a['label_schedule'],=fetch(db,'select * from lab where id=? and d=? and monthly=?',args)
            check(a['label_schedule']['entry']>rec['asof_day'],'标签日期')
            from terminal_open_gate import REPORT as GATE
            load(db,GATE,TERMINAL_HASH,'窗口限制','limits0')
            proof[str(GATE)]=TERMINAL_HASH
            records=fetch(db,'select * from limits0 where id=? and d=? and monthly=?',args)
            if records:
                item,=records
                check(all(item[k]==a['label_schedule'][k] for k in ['entry','exit_day'])
                    and not item['eligible'] and item['confirmed_payment'] is None,'终止窗口')
                check(item['within0'] or not any(item[k] for k in
                    ['terminal_date','verdict','merger_notice','redemption_notice','exclude_regular_entry','exclude_regular_exit']),'窗口外')
                a['terminal_label_review']=item
            return a
        lane,=[l for l,v in LANES.items() if v==purpose]
        scope=read(Path(pin(SRC/'范围.json')))['files']
        part,=[r for r in scope.values() if r['lane']==lane and r['month']==day[:7]]
        db.read_parquet(pin(Path(part['output']['path'])),hive_partitioning=False).create_view('orig')
        col='numerical_state' if lane=='fiscal' else 'numerical_status'
        s,=fetch(db,'select cutoff_utc,release_state,'+col+' numerical from orig where security_id=? and observation_date=?',[security_id,day])
        check(s['cutoff_utc']==rec['cutoff_utc'] and s['release_state']=='HELD_CLOCK','限制')
        a['historical_input']=s
        if purpose=='GP_AT':
            load(db,SCOPE,PIN[SCOPE],'全观察限制','gp');proof[str(SCOPE)]=PIN[SCOPE]
            a['financial_review'],=fetch(db,'select phase,amount_state,route,has_late,versions,revisions,issuer_question,ambiguous,eligible from gp where security_id=? and d=?',[security_id,day])
        else:
            from volume_modes_windows import REPORT as VW
            load(db,VW,VOLUME_WINDOWS,'用途窗口','volume_windows')
            proof[str(VW)]=VOLUME_WINDOWS
            hits=fetch(db,'select * from volume_windows where id=? and d=? and purpose=?',args[:2]+[purpose])
            if hits:
                r,=hits
                check(not r['eligible'] and r['last_day']<=day,'量差范围')
                r['reasons']=[v for b,v in read(VW)['bits'].items() if int(b)&r['bits0']]
                a['volume_review']=dict(detail=r,applied=0,eligible=False,scope='REVIEW_ONLY_NOT_AN_INPUT')
            load(db,REPORT,COVERAGE,'旧缺口','mi')
            load(db,DEP,PIN[DEP],'复验并集','i');proof[str(DEP)]=PIN[DEP]
            a['missing_inputs']=fetch(db,'select dt,ticker,has_now,issue from mi where id=? and d=? and purpose=? order by dt',args[:2]+[purpose])
            impact=fetch(db,'select * from i where id=? and d=? and purpose=?',args[:2]+[purpose])
            check(len(impact)<=1,'唯一引用')
            if impact:
                row=impact[0]
                row['diagnostic_only_addition']=not row['in_old'] and not row['price_any'] and not row['gap0']
                a['impact']=row
        return a

def test():
    def key(p,n,d,f='day'):
        a=lookup(p,V,'SHARADAR:'+str(n),d,f)
        check(not a['eligible'] and not a['applied'] and not a['formal_use']['eligible'],'资格')
        if p!='RETURN_LABELS':check(not any(x in a for x in ['label_schedule','label_review','sibling_review','terminal_label_review']),'隔离')
        return a
    x=key('ROC10',645208,'2025-09-25')
    check(x['missing_inputs'][0]['dt']=='2025-09-11' and x['missing_inputs'][0]['issue']=='FIRST_SESSION','FIGR')
    x=key('MOM12_1',641563,'2025-03-31','month')
    check(len(x['missing_inputs'])==12 and x['missing_inputs'][0]['issue']=='BEFORE_SEPARATION','更名')
    check(key('NATR14',644416,'2025-06-06')['historical_input']['release_state']=='HELD_CLOCK','时钟')
    check(not key('GP_AT',644725,'2025-07-31','month')['financial_review']['eligible'],'财报')
    x=key('RETURN_LABELS',644951,'2025-09-30','month')
    check(x['label_schedule']['exit_day'] and x['sibling_review']['endpoints'][0]['change0']=='REVISED_OPEN','标签')
    check(key('RETURN_LABELS',642017,'2024-09-11')['label_schedule']['exit_day'] is None,'日频')
    def field(t,d,name):
        x=get_quality('stocks',dict(ticker=t,date=d),[name])
        check(not x['eligible'],'字段')
        return x['dual_listing_review']['detail']
    check(field('CDT','2022-03-29','volume')['false_zero'],'精度')
    check(field('NN','2020-11-04','open')['prior_open_conflict'],'开盘')
    check('prior_open_conflict' not in field('NN','2020-11-04','close'),'字段隔离')
    check(get_quality('stocks',dict(ticker='FIGR',date='2025-09-10'),['close'])['status']=='UNOBSERVED','上市前')
    for ticker,day,reason in [('CVII','2024-08-19','E'),('VMGA','2023-05-15','D'),('CVIIU','2024-08-19',None)]:
        a=get_quality('stocks',dict(ticker=ticker,date=day),['volume'])
        r,=a['terminal_price_review']['detail']
        check(not a['eligible'] and not a['terminal_price_review']['applied'] and r['risk']==reason,'尾端')
    check('terminal_price_review' not in get_quality('stocks',dict(ticker='CVII',date='2024-08-16'),['close']),'非尾端')
    check('terminal_price_review' not in get_quality('stocks',dict(ticker='CVII',date='2024-08-19'),['lastupdated']),'非行情字段')
    for n,d,f,reason in [(194273,'2022-03-31','month','NO_REGULAR_ENTRY'),
        (198106,'2024-06-28','day','NO_REGULAR_ENTRY'),(632671,'2022-07-29','month','NO_REGULAR_TRADE_ON_TERMINAL_DATE'),
        (633591,'2024-08-15','day','UNCONFIRMED_ENTRY'),(636689,'2023-05-11','day','UNCONFIRMED_ENTRY')]:
        item=key('RETURN_LABELS',n,d,f)['terminal_label_review']
        check(item['restriction']==reason and not item['confirmed_payment'],'终止日')
    old=key('RETURN_LABELS',632671,'2021-09-30','month')['terminal_label_review']
    check(not old['within0'] and not old['terminal_date'] and not old['adsh'],'隔离未来退市')
    check(key('RETURN_LABELS',179780,'2025-07-31','month')['terminal_label_review']['claim0']=='CASH_AND_DAP','附带权益')
    key('GP_AT',194273,'2022-03-31','month')
    for day,field0,expected in [('2022-04-04','open',True),('2022-04-01','open',False),('2022-04-04','volume',False)]:
        out=get_quality('stocks',dict(ticker='PBCT',date=day),[field0])
        check(('regular_open_exception' in out)==expected,'日与字段隔离')
    for t,d,why in [('PARA','2021-03-01','ROUNDING_COMPATIBLE'),('OUST','2020-10-21','MODE_PATTERN_DIFFERS')]:
        v=get_quality('stocks',dict(ticker=t,date=d),['volume'])['volume_review']
        check(not v['eligible'] and v['detail']['scale_test']['outcome']==why,'同源口径')
    check('volume_review' not in get_quality('stocks',dict(ticker='PARA',date='2021-03-01'),['close']),'字段')
    check(get_quality('funds',dict(ticker='HERZ',date='1998-01-13'),['volume'])['volume_review']['detail']['new_signal'],'产品')
    for k,i,d,f in [('ROC10',119272,'2018-09-14','day'),('NATR14',119272,'2018-09-14','day'),('MOM12_1',119846,'2018-09-28','month')]:
        v=key(k,i,d,f)['volume_review']['detail']
        check(v['bits0']&1 and v['old_risk']&32 and v['purpose']==k,'窗口')
    for k in ('GP_AT','RETURN_LABELS'):
        check('volume_review' not in key(k,119846,'2018-09-28','month'),'用途隔离')
    return 35
if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:
        mode,*args=sys.argv[1:]
        check(mode in ('field','usage','venue'),'mode')
        if mode=='venue':
            from venue_history_lookup import venue
            res=venue(*args)
        elif mode=='usage':res=lookup(*args)
        else:res=get_quality(args[0],json.loads(args[1]),args[2:] or None)
        print(json.dumps(res,ensure_ascii=False,default=str))
