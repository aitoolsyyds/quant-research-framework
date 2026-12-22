"""Rebuild controls with a different path, validate legacy full keys, and total every field."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
import sys
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,RULE,PLAN,SNAP,QUEUE,FIELDS,QDIR
from normalize import connect,quote
from evidence import save_new,commit
from field_state import OUT as PRIMARY,POLICY as BASE
from source_lineage import OUT as SOURCE
from fx_joint import OUT as JOINT

SCRIPT=Path(__file__)
OUT=WORK/'字段状态逐键回读'/sha(SCRIPT)[:16]
PRIORITY='FEGPDBCA'
POLICY=dict(BASE,目标='从每个物理分区还原例外所在位置的完整主键。逐键验证初筛传承及字段例外。',
 判断规则='逐分区恢复原始行，按业务条件独立计算标记。旧索引按主键和原原因投影双向比对。对每个字段计算状态交集和主状态。',
 核验依据='逐笔读取交易代码、交易明细和余额，复核无交易日。按申报引用与源列回查财报。报价回查旧标记和精确复算表。',
 失败恢复='每年单独签收。重跑先核输入、规则和产物哈希，原文件及旧核验保留。',
 独立验收='使用不同表达和已绑定的参考件复原规则，测试重叠、无命中、字段不外溢、键漂移、位图损坏及漏行。',
 完成条件='原有命中与全部原字段分母闭合，未审项不放行。仍须独立应有集、经济证据、许可、用途与发布审查。')

def fetch(p,h):
    check(sha(p)==h,'drift '+str(p))
    return read(p)
def dataset():
    p=PRIMARY/'全表.json'
    doc=read(p)
    cfg=fetch(PRIMARY/'范围.json',doc['binding'])
    check(cfg['program']==sha(SCRIPT.with_name('field_state.py')) and cfg['plan']==sha(PLAN)
         and cfg['order']==PRIORITY and cfg['defaults']=='P' and not cfg['eligible'],'base')
    data={k:fetch(Path(v['path']),v['digest']) for k,v in cfg['inputs'].items() if k!='queue'}
    check(data['snapshot']==read(SNAP) and data['fields']==read(FIELDS) and cfg['inputs']['queue']['digest']==sha(QUEUE),'snapshot')
    tasks=fetch(SOURCE/'逐项证据来源.json',data['B06']['index'])
    check(set(cfg['parts'])==set(doc['parts']) and len(doc['parts'])==read(PLAN)['partitions'],'complete scope')
    todo=[]
    for part in cfg['parts'].values():
        for task in part['tasks']:
            row=tasks[task]
            check(row['dataset']==part['table'] and row['input']==part['path'] and row['digest']==part['sha256'],'scope')
            todo.append(task)
    check(len(todo)==len(set(todo))==len(tasks),'jobs')
    return doc,cfg,data

def classify(rules,fields,hist,n):
    byfield={k:Counter(P=n) for k in fields}
    row=Counter(P=n)
    causes=Counter()
    bits={v['bit']:name for name,v in rules.items()}
    check(len(bits)==len(rules) and all(v>0 and not v&(v-1) for v in bits),'bad bit')
    for mask,count in hist:
        check(mask>0 and count>0,'empty mask')
        selected=defaultdict(set)
        while mask:
            bit=mask&-mask
            check(bit in bits,'unrecognized mask')
            code=bits[bit]
            rule=rules[code]
            check(rule['label'] in {'P','E','C'},'new label requires review')
            causes[code]+=count
            for field in rule['fields']:selected[field].add(rule['label'])
            mask-=bit
        all_tags=set()
        for name in fields:
            labels=selected.get(name,set()) or {'P'}
            if 'E' in labels:labels=labels|{'P'}
            all_tags.update(labels)
            byfield[name]['P']-=count
            byfield[name][''.join(c for c in PRIORITY if c in labels)]+=count
        code=''.join(c for c in PRIORITY if c in all_tags)
        row['P']-=count
        row[code]+=count
    for group in [row,*byfield.values()]:
        check(min(group.values())>=0 and sum(group.values())==n,'field counter')
    return {k:dict(+v) for k,v in byfield.items()},dict(+row),dict(causes)
def fixture():
    test={'OK':dict(bit=1,fields=['trade'],label='C'),'RISK':dict(bit=2,fields=['value'],label='E')}
    fields,rows,_=classify(test,['id','value','trade'],[(1,1),(3,1)],3)
    check(fields=={'id':{'P':3},'value':{'P':2,'EP':1},'trade':{'P':1,'C':2}} and
          rows=={'P':1,'PC':1,'EPC':1},'leakage')
    check(classify({},['x'],[],5)[0]=={'x':{'P':5}},'all pending')
    for err in [[(4,1)],[(1,6)],[(0,1)]]:
        try:classify(test,['id','value','trade'],err,4)
        except ValueError:pass
        else:raise ValueError('counter failed to detect mutation')
    return 5
def special(data):
    facts=defaultdict(set)
    filed=data['候选逐字段核验']
    amount=fetch(SOURCE/'候选同源归集.json',data['B06']['financial'])
    for group in amount:
        for u in group['uses']:
            target=facts[tuple(u['key'])]
            target.add('CANDIDATE')
            if u['assessment']=='DISPLAY_TAG_CONFLICT':target.add('DISPLAY_'+group['field'])
            if u['assessment']=='ORIGINAL_TAG_MATCH':target.add('ORIGINAL_'+group['field'])
    for row in filed['amended_separate']:facts[tuple(row[:4])].add('AMENDED_'+row[4])
    kr=data['原件对照及隔离更正']
    for row in kr['changes']:
        check(row['old']!=row['new'] and not row['enabled'],'incorrect KRSL scope')
        facts[tuple(row['key'])].add('DIRECT_'+row['field'])
    for row in kr['dependencies']:
        k=tuple(row['row'][c] for c in data['snapshot']['fundamentals']['pk'])
        facts[k].add('DEPENDENCY')
        if row['status']=='E':facts[k].add('BRIDGE')
    conf=read(JOINT/'绑定.json')
    from fx_replay import OUT as FX
    ref=fetch(FX/'汇率分区.json',conf['input'])
    for name,h in ref['parts'].items():
        for r in fetch(FX/name,h)['keys']:facts[tuple(r[:4])].add('FX')
    for name,h in data['FX']['parts'].items():
        for r in fetch(JOINT/name,h)['cases']:
            if r['status']=='HIDDEN':facts[tuple(r['key'])].add('FX_HIDDEN')
    return facts

def original(p,info):
    src=Path(info['path'])
    check(src.is_file() and sha(src)==info['sha256'],'file '+str(src))
    root=PRIMARY/p
    return root,src

def keyed(db,t,keys,old,part,rules):
    mask=[]
    prior=defaultdict(int)
    for x in rules.values():
        if x['prior']:prior[x['prior']]|=x['bit']
    year=part['year']
    condition="true" if year=='ALL' else "date[:4]='"+year[5:]+"'"
    if not prior:
        check(not old['alerts'] and db.sql('select count(*) from previous').fetchall()==[(0,)],'nonempty')
        return 0
    for k,bits in prior.items():
        mask.append(f"if((flags & {bits})<>0,{old['bits'][k]},0)")
    cols=','.join(map(quote,keys))
    db.execute("create or replace temp table recovered as select "+cols+','+'+'.join(mask)+" as mask from observed where flags>0")
    mismatch=db.sql(f"""with a as (select * from recovered where mask>0),b as
        (select {cols},mask from previous where {condition})
        select count(*),count(*) filter(where a.mask is distinct from b.mask)
        from a full outer join b using({cols})""").fetchall()[0]
    check(mismatch[1]==0,'prior key mismatch '+t+year)
    return mismatch[0]

def verify_logic(db,t,keys,info,rules,required,cfg,data):
    if not rules:return
    checks={}
    further=''
    if t=='descriptions':checks={'TITLE':"trim(description)=''"}
    if t in ('stocks','funds'):
        checks['ZERO']="volume::decimal(38,19)=0"
        checks['ZERO_MOVING']='b.zero_moving'
        if t=='stocks':
            checks.update(GAP='b.old_hit',DECIMAL='b.decimal_screen',FLOAT_ONLY='b.old_hit and not b.decimal_screen')
        name=t+'-'+info['year'][5:]+'.json'
        base=Path(cfg['inputs']['行情交叉范围']['path']).parent
        r=fetch(base/name,data['行情交叉范围']['partitions'][name])
        check(sha(Path(r['file']))==r['sha256'] and r['input']==info['sha256'],'price proof')
        db.read_parquet(r['file'],hive_partitioning=False).create_view('quotes',replace=True)
        further=' join quotes b using(ticker,date)'
    if t=='insiders':
        nt="""securityadcode in ('D','N') and concat(transactiondate,transactioncode,transactionpricepershare,transactionvalue)=''
             and transactionshares='0' and sharesownedfollowingtransaction=sharesownedbeforetransaction"""
        checks=dict(NO_TRADE=f"({nt}) and sharesownedfollowingtransaction<>''",
           NO_TRADE_UNKNOWN=f"({nt}) and sharesownedfollowingtransaction=''",
           DATE_LATE="transactiondate>date and securityadcode in ('NA','ND','DA','DD')",
           NO_TRADE_CONFLICT=f"securityadcode in ('D','N') and not ({nt})",
           UNIT="transactionvalue not in ('','0')",NEGATIVE="left(transactionpricepershare,1)='-' and nullif(transactionpricepershare,'')::decimal(38,12)<>0",
           REVISION="formtype like '%RESTATED%'",NO_CODE="length(transactiondate)>0 and length(transactioncode)=0",
           FORM3="right(formtype,1)='3' and length(transactiondate)>0")
    if t=='fundamentals':
        n=data['等式及日期核验']
        db.read_parquet(n['file'],hive_partitioning=False).create_view('eqs',replace=True)
        checks.update(GP='abs(b.gross_gap)>1',OP='abs(b.operating_gap)>1')
        further=" join (select * from eqs where date[:4]='"+info['year'][5:]+"') b using(ticker,dimension,date,reportperiod)"
        cols=','.join(keys)
        exclude=rules['GP']['bit']+rules['OP']['bit']
        want={k:v for k,v in required.items() if k[2][:4]==info['year'][5:]}
        for r in db.sql(f'select {cols},flags from observed where flags>0 and (flags|{exclude})<>{exclude}').fetchall():
            observed={k for k,v in rules.items() if r[4]&v['bit'] and k not in ('GP','OP')}
            check(observed==want.pop(r[:4],None),'target overlay mismatch')
        check(not want,'missing exception')
    scope=sum(rules[k]['bit'] for k in checks)
    formula='+'.join(f"if(({s}),{rules[k]['bit']},0)" for k,s in checks.items())
    n,bad=db.sql(f"""select count(*),countif((a.flags & {scope})<>({formula}))
        from observed a {further}""").fetchall()[0]
    check(n==info['rows'] and not bad,'independent '+t+' '+info['year']+' '+str(bad))

def review(d,k,cfg,doc,data,specials):
    part=cfg['parts'][k]
    t=part['table']
    folder,f=original(k,part)
    report=fetch(folder/'分区.json',doc['parts'][k])
    check(report['binding']==doc['binding'] and report['key']==k and report['rows']==part['rows'],'part reference')
    inv=data['snapshot'][t]
    fields=inv['fields']
    pk=inv['pk']
    family=cfg['rules'].get(t,{})
    p=folder/'标记.parquet'
    digest=sha(p) if p.exists() else None
    check(digest==report['digest'],'index')
    ref=OUT/(k.replace('/','-')+'.json')
    primary=sha(folder/'分区.json')
    if ref.exists():
        result=read(ref)
        check(result['bound']==primary and result['part']==k and result['program']==sha(SCRIPT),'cached result')
        return result,sha(ref)
    d.execute("create or replace temp view physical as select * from read_parquet('"+str(f).replace("'","''")+"',file_row_number=true,hive_partitioning=false)")
    check([k for k in d.sql('select * from physical limit 0').columns if k!='file_row_number']==fields,'column drift')
    if digest:
        d.read_parquet(str(p),hive_partitioning=False).create_view('exceptions',replace=True)
        d.execute('create or replace temp view observed as select a.*,coalesce(b.mask,0)::ubigint flags from physical a left join exceptions b on a.file_row_number=b.ordinal')
        count,unique,lo,hi=d.sql('select count(*),count(distinct ordinal),min(ordinal),max(ordinal) from exceptions').fetchall()[0]
        check(count==unique and 0<=lo<=hi<part['rows'],'ordinal')
    else:
        d.execute('create or replace temp view observed as select *,0::ubigint flags from physical')
        count=0
    hist=[list(x) for x in d.sql('select flags,count(*) from observed group by 1 order by 1').fetchall()]
    marked=[v for v in hist if v[0]]
    check(marked==report['hist'] and sum(n for _,n in hist)==part['rows'] and sum(n for _,n in marked)==count,'coverage')
    legacy=keyed(d,t,pk,data['screen']['tables'][t],part,family)
    verify_logic(d,t,pk,part,family,specials,cfg,data)
    fc,rows,events=classify(family,fields,marked,part['rows'])
    check(events==report['flags'],'independent causes')
    result=dict(part=k,bound=primary,program=sha(SCRIPT),legacy=legacy,events=events,rows=rows,fields=fc,sparse=count)
    return result,save_new(ref,result)

def run(tables,trial,register):
    guard(OUT,3<<30)
    doc,cfg,data=dataset()
    check(len(POLICY)==16,'policy')
    tests=fixture()
    cases=special(data)
    OUT.mkdir(parents=True,exist_ok=True)
    s=data['等式及日期核验']
    check(sha(Path(s['file']))==s['sha256'],'statement')
    binding=save_new(OUT/'范围.json',dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=POLICY,
         population=sha(PRIMARY/'全表.json'),fields=sha(FIELDS),tests=tests))
    refs={}
    legacy=0
    cells=Counter()
    records=Counter()
    sparse=0
    check(set(tables)<=set(data['snapshot']),'unknown dataset')
    with connect() as d:
        for t in tables or data['snapshot']:
            prior=data['screen']['tables'][t]
            check(sha(Path(prior['file']))==prior['sha256'],'prior flags')
            d.read_parquet(prior['file'],hive_partitioning=False).create_view('previous',replace=True)
            orig=d.sql('select count(*) from previous').fetchall()[0][0]
            check(orig==prior['alerts'],'legacy cardinality')
            selection=[k for k in doc['parts'] if cfg['parts'][k]['table']==t]
            if trial:selection=sorted({selection[0],selection[-1],*[k for k in selection if k.endswith(('2003','2008','2024'))]})
            found=0
            events=Counter()
            for k in selection:
                guard(OUT,2<<30)
                item,refs[k]=review(d,k,cfg,doc,data,cases)
                sparse+=item['sparse']
                found+=item['legacy']
                records.update(item['rows'])
                events.update(item['events'])
                for field in item['fields'].values():cells.update(field)
            print(t,len(selection),found,flush=True)
            if not trial:
                check(found==orig and events==doc['summary'][t]['flags'],'key coverage '+t)
                if t=='insiders':
                    total=data['日期适用性复核']['totals']
                    for label,key in {'NO_TRADE':'no_trade','NO_TRADE_UNKNOWN':'no_trade_balance_unknown','DATE_LATE':'after_filing',
                        'NO_TRADE_CONFLICT':'conflict','NEGATIVE':'negative_price','NO_CODE':'dated_without_code','FORM3':'form3_dated'}.items():
                        check(events[label]==total[key],key)
                    check(events['UNIT']==data['B05']['unit_issue']['nonzero_amount'],'amount issue')
                if t in ('stocks','funds'):
                    cases_t=data['行情交叉范围']['totals'][t]
                    check(events['ZERO']==cases_t['zero'] and events['ZERO_MOVING']==cases_t['zero_moving'],'volume')
                    if t=='stocks':
                        check(events['DECIMAL']==cases_t['decimal'] and events['FLOAT_ONLY']==cases_t['legacy_only'],'precision')
                if t=='fundamentals':
                    check(events['FX']==sum(v for k,v in data['FX']['states'].items() if k in ('ONE_DISPLAY','ONE_HIDDEN'))
                        and events['OP']==s['totals']['operating_larger'] and events['GP']==s['totals']['gross_larger'],'period')
            legacy+=found
    if trial or tables:
        check(not register,'partial registration')
        return
    check(len(refs)==len(cfg['parts']) and legacy==data['screen']['alerts'] and
        sum(cells.values())==cfg['totals']['positions'] and sum(records.values())==cfg['totals']['rows'],'population')
    def worst(counts):return {x:sum(n for k,n in counts.items() if k[0]==x) for x in PRIORITY}
    p=OUT/'字段及用途边界.json'
    obj=dict(plan=sha(PLAN),snapshot=V,version=RULE,states={'B07':'PARTIAL'},binding=binding,parts=refs,
        fields=len(data['fields']),tables=len(data['snapshot']),legacy=legacy,sparse=sparse,field_labels=dict(cells),
        row_labels=dict(records),row_display=worst(records),field_display=worst(cells),eligible=False,
        limits=['候选数据。C 仅指交易日期按原字段定义不适用。身份、余额及所有用途另审。',
           '逐行已建索引。P 仍未核实。缺整行与未接入的核验结果另列。未应用修正，未发布。'])
    h=save_new(p,obj)
    if register:commit({'B07':('PARTIAL',p)})
    print(p,h,legacy,sparse,dict(records),dict(cells))
if __name__=='__main__':
    with external_output_lock(M/'字段状态验收.lock'):
        run([a for a in sys.argv[1:] if not a.startswith('--')],'--trial' in sys.argv,'--register' in sys.argv)
