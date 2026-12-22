"""Real local records only. Re-check content and receiver-side attribution, without granting a new permission."""
from issuer_v1.amended import *
from issuer_v1.counter_pair import TOKEN
from health02 import Recheck,signature
ANOMALY='8e9eb51d87bf205d11585d26749af682260e520b7038fd8f0db47b198fade3e8'
EXT={PUBLIC:PUBLIC_SHA,MATCH:PAIR,KIND:ANOMALY}
COUNTERS={PUBLIC:('readback-issuer-01.json','428e466b39c92d1db5b44410c443b97e9eb57a8ff824eb512470744b7a490ed6'),
    MATCH:('readback-issuer-pair-01.json','2886a0a959557e1015c0b1970272a93bd230838349ee6fd636a5de69f49a9705')}
def restrictions(m):
    require(m['schema']=='02-purpose/1' and m['quality']=='C' and m['status']=='diagnostic_only' and
           m['real_data'] is True and m['withdrawn_at'] is None and m['signal_available_at'] is None and all(v is False for v in m['permissions'].values()),'invalid grant')
    require(m['summary']['limits']==LIMITS and m['purpose'] in EXT,'diagnostic use')
def attribution(body,receipt):
    def digest_record(v):
        return dict(record=sha(encode(v)),daily=sha(encode(v['daily_basis'])),events=sha(encode(v['actions'])),
               long=sha(encode(v['lanes']['long'])),short=sha(encode(v['lanes']['short'])))
    keys=sorted([digest_record(v) for v in body['records']],key=lambda v:v['record'])
    require(len(keys)==2 and keys==receipt['owners'] and body['totals']==receipt['totals'],'receiver attribution')
def audit_flags(body,prior,web):
    require(body['limits']==LIMITS and body['regulator']==prior['regulator'] and len(body['regulator'])==15,'FINRA inventory')
    rows=body['cells']
    require(reconcile(prior,web,body['registry'])==rows,'changed event basis')
    require(len(rows)==len({(q['id_sha256'],q['day'],q['lane']) for q in rows})==84,'duplicate keys')
    require(Counter((q['lane'],q['flag'],q['finra_status']) for q in rows)=={('short','below_one','positive_off_exchange'):74,
            ('long','below_one','positive_off_exchange'):4,('short','zero','no_symbol_row'):6},'preserve denominator')
    for item in rows:
        require(item['day'].replace('-','') in body['regulator'] and (item['finra_line_sha256'] is None)==(item['flag']=='zero'),'report date')
        require(item['correction'] is item['halt_or_no_trade'] is item['independent_tape_volume'] is item['tradeability'] is None and
           item['actual_unadjusted_volume'] is None and item['eligible_for_scoring'] is False and item['qualified_for_use'] is False,'zero or permission escalation')
        require(body['registry'][item['prior_filing']]['filed']<item['day'],'filing order')
    for lane in ('long','short'):
        sub=[x for x in rows if x['lane']==lane]
        require(body['counts'][lane]==dict(cells=len(sub),security_keys=len({x['id_sha256'] for x in sub}),flags=dict(Counter(x['flag'] for x in sub)),
            cover_basis=dict(Counter(x['corroboration'] for x in sub)),same_day_filing=sum(bool(x['other_filings_dated_same_day']) for x in sub),
            multiple_securities=sum(x['securities_for_cik']>1 for x in sub),positive_off_exchange=sum(x['finra_status']=='positive_off_exchange' for x in sub),
            qualified=0,consolidated_volume_verified=0),'summary')
def receive(role,obj,rec,payload):
    require(rec['manifest']==EXT[role] and rec['batch']==obj['batch_id'] and rec['signal_received'] is False and not rec['eligible_for_B05'],'wrong purpose or manifest')
    if role==PUBLIC:
        require(rec['receiver']==REQ and payload['task']==rec['task'],'public receipt')
        f,a=[json.loads((BASE/'releases'/obj['batch_id']/q).read_bytes())['records'] for q in ['filings.json','actions.json']]
        require(bind_lines(payload,f,a)==rec['owner_and_date_rows_sha256'],'issuer rows')
        require(len(rec['manual_refreshes'])==2 and sorted(rec['manual_refreshes'])==payload['checks'],'manual times')
    if role==MATCH:
        require(rec['receiver']==TOKEN and payload['task']==h01([payload['program'],payload['review']])==rec['task'],'pair task')
        require(len(rec['checks'])==2 and rec['checks']==payload['checks'] and rec['owners']==payload['review']['owners'],'pair time')
        attribution(json.loads((DATA/MATCH/'releases'/obj['batch_id']/'checks.json').read_bytes()),rec)
def extended(agent,role,rec=None):
    base=DATA/role
    pin=EXT[role]
    agent.purpose(role,pin)
    ptr=agent.load(base/'current.json',digest(base/'current.json'))
    path=base/ptr['manifest']
    m=agent.load(path,pin)
    restrictions(m)
    if role in (MATCH,KIND):
        permit(agent.load(DATA/'personal-scope.json',PLAN),agent.load(DATA/'entitlement-personal.json',RIGHTS))
        body=agent.load(path.with_name('checks.json'),m['files']['checks.json'])
        require(body['limits']==LIMITS,'signal purpose')
        if role==KIND:
            first=agent.load(BASE/'flag-corroboration.json',RAW)
            web=agent.load(BASE/'supplemental-fields.json',FIELDS)
            audit_flags(body,first,web)
    if rec is not None:
        proof=agent.load(DATA/rec[0],rec[1])
        agent.dependencies(proof['inputs'])
        prefix='01-issuer-receipt-' if role==PUBLIC else '01-issuer-pair-receipt-'
        raw=agent.load(F/(prefix+proof['receiver'][:16]+'.json'),proof['receiver'])
        receive(role,m,proof,raw)
    require(ptr==json.loads((base/'current.json').read_bytes()),'moved pointer')
def independent_groups(agent,more=None):
    states={}
    jobs={'公开申报和权益日期':(PUBLIC,None),'本人订阅的股数对账':(MATCH,None),'小数股与零量线索':(KIND,None),
        '01 申报逐行回执':(PUBLIC,COUNTERS[PUBLIC]),'01 本机对账回执':(MATCH,COUNTERS[MATCH])}
    for label,args in jobs.items():
        agent.group=label
        agent.groups[label]=set()
        try:
            extended(agent,*args)
            states[label]='一致'
        except (ValueError,KeyError,TypeError,AttributeError,IndexError,OSError,ArithmeticError) as exc:
            states[label]='未核通过，检查缺件、撤回或版本 ('+type(exc).__name__+')'
    if more:more(states,agent)
    return states
def verify_snapshot(agent,checks):
    for label,paths in agent.groups.items():
        try:
            if any(signature(p)!=agent.refs[p] or p.resolve()!=p for p in paths):checks[label]='核查期间变化'
        except OSError:checks[label]='核查期间失去访问'
