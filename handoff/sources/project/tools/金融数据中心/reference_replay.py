"""Replay reference expectations from exact vendor CSV rows. No name-only issuer resolution."""
import argparse
import csv
from collections import Counter,defaultdict
import io
import json
from pathlib import Path
import sqlite3
import zipfile

from center import M,V,read,guard,check,sha,external_output_lock
from evidence import save_new,commit
from governance import RULE,PLAN,WORK,SNAP,DB
from normalize import connect
from reference_keys import OUT as REF,POLICY as PRIOR,config

SCRIPT=Path(__file__)
OUT=WORK/'整行应有独立复核'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='从供应商原 CSV 独立重演应有键。用完整反向主键检查收购、分拆和合并的多候选。',
    判断规则='先对照上次只按证券代码和日期的候选数。然后只对互换角色的行动按完整主键交换名称与代码，最后独立比较未参与匹配的金额。',
    业务边界='精确反向行只证明本包自洽。占位符与公司名不证明身份。变动前后的字段本应不同，不套用交换规则。',
    独立验收='原 ZIP 使用 CSV 逐行读取，分开检查主档、全部来源边界、代码引用数与两种配对。保留一对多、缺行和金额不同的反例。',
    输出='完整应有集和原始引用统计，缺项和冲突原行。修正前后数量，保留旧处理供回退，无法支持的研究范围不变。')
RULES={'acquisitionby':'acquisitionof','mergerto':'mergerfrom','spinoff':'spunofffrom'}
RULES.update({v:k for k,v in RULES.items()})
SIMPLE={a+s:a+t for a in ('exchange','namechange','sicchange','tickerchange') for s,t in [('to','from'),('from','to')]}

def context():
    cfg=config()
    ref=REF/'逐键/回读.json'
    data=read(ref)
    check(read(REF/'范围.json')==cfg and data['binding']==sha(REF/'范围.json') and
          all(sha(ref.parent/n)==h for n,h in data['files'].items()),'reference walk')
    proof=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,
               inputs=sha(REF/'范围.json'),result=sha(ref),decoder=sha(SNAP))
    return cfg,proof

def original(name,cfg):
    p=Path(read(SNAP)[name]['path'])
    spec=cfg['tables'][name]
    check(sha(p)==spec['sha256'],'raw '+name)
    with zipfile.ZipFile(p) as z:
        check(len(z.namelist())==1,'member')
        with z.open(z.namelist()[0]) as raw,io.TextIOWrapper(raw,encoding='utf-8-sig',newline='') as stream:
            rows=csv.reader(stream,strict=True)
            schema=next(rows)
            check(schema==cfg['headers'][name],'raw header')
            n=0
            for n,r in enumerate(rows,1):
                if len(r)!=len(schema):
                    raise ValueError((name,n,'width'))
                yield r
            check(n==spec['rows'],'record count '+name)

def source_map(t,cfg,binding):
    path=OUT/(t+'.json')
    if not path.exists():
        fields=cfg['headers'][t]
        rows={}
        if t=='events':
            i=fields.index('eventcodes')
            counts=Counter()
            for r in original(t,cfg):
                counts.update(r[i].split('|'))
            rows=dict(counts)
        else:
            i=fields.index('investorid' if t=='holdings_investor' else 'ticker')
            k=fields.index('date')
            for r in original(t,cfg):
                key=r[i]
                day=r[k]
                rec=rows.get(key)
                if rec is None:
                    rows[key]=[1,day,day]
                else:
                    rec[0]+=1
                    if day<rec[1]:
                        rec[1]=day
                    if day>rec[2]:
                        rec[2]=day
        guard(OUT,2<<30)
        check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'script drift')
        save_new(path,dict(binding=binding,table=t,rows=cfg['tables'][t]['rows'],summary=rows))
    doc=read(path)
    check(doc['binding']==binding and doc['table']==t and doc['rows']==cfg['tables'][t]['rows'],'reference binding')
    return doc['summary']

def dictionary(d,cfg,used,kinds):
    raw={}
    expected=Counter()
    for t,h in cfg['headers'].items():
        expected['TABLE-DESCRIPTIONS',t]+=1
        for k in h:
            expected[t,k]+=1
    for label,values in [('actiontypes',kinds),('eventcodes',used)]:
        expected.update({(label,k):n for k,n in values.items()})
    for t,k,flt,pk,title,note,unit in original('descriptions',cfg):
        check((t,k) not in raw,'duplicated definition')
        raw[t,k]=(title,note,unit,flt,pk)
    unresolved=[]
    seen=set()
    for t,k,n,*vals,flag in d.table('dictionary').fetchall():
        key=(t,k)
        check(key not in seen and raw.get(key,(None,)*5)==tuple(vals) and expected.get(key)==n,'definition')
        seen.add(key)
        reason=('UNDEFINED' if key not in raw else 'NOT_REFERENCED' if key not in expected else
                'TEXT_GAP' if not all(vals[:2]) else 'PRESENT')
        check(flag==reason,'classification')
        if flag!='PRESENT':
            unresolved.append([t,k,flag])
    check(seen==set(raw)|set(expected),'definition union')
    return dict(rows=len(raw),covered=len(seen),expected=len(expected),issues=sorted(unresolved))

def securities(d,cfg,populations):
    raw={}
    codes,ids=Counter(),Counter()
    for r in original('tickers',cfg):
        s=dict(zip(cfg['headers']['tickers'],r))
        key=s['table'],s['ticker'],s['permaticker']
        check(key not in raw,'master duplicate')
        raw[key]=[s[k] for k in ('firstadded','lastupdated','firstpricedate','lastpricedate')]
        codes[key[:2]]+=1
        ids[key[0],key[2]]+=1
    issues=[]
    sources=set()
    for t,k,perm,n,start,end,first,updated,a,b,ns,ni,flag in d.table('subjects').fetchall():
        key=t,k,perm
        ref=populations[t].get(k)
        check(ref==([n,start,end] if n else None),'source dates')
        if n:
            sources.add((t,k))
        if perm is not None:
            check(raw.pop(key)==[first,updated,a,b] and codes[t,k]==ns and ids[t,perm]==ni,'master')
        status=('NO_MASTER' if perm is None else 'AMBIGUOUS' if ns!=1 or ni!=1 else 'NO_ROWS' if not n else
             'PRICE_WINDOW_REVIEW' if t in ('stocks','funds') and (start,end)!=(a,b) else 'LINK_ONLY')
        check(status==flag,'security status')
        if status!='LINK_ONLY':
            issues.append([t,k,perm,n,start,end,a,b,status])
    check(not raw and sources=={(t,k) for t,src in populations.items() for k in src},'coverage')
    return dict(rows=cfg['tables']['tickers']['rows'],keys=len(sources),issues=sorted(issues),
        source_rows={t:sum(r[0] for r in pop.values()) for t,pop in populations.items()})

def inverse(key,amount,lookup):
    day,action,code,name,peer,other=key
    back=day,RULES[action],peer,other,code,name
    if back not in lookup:
        return 'NO_REVERSE_ROW'
    return 'MATCHED' if lookup[back]==amount else 'DIFFERENT_VALUE'

def tests():
    key=('2000-01-01','acquisitionby','A','Issuer','N/A','Other')
    mirror=('2000-01-01','acquisitionof','N/A','Other','A','Issuer')
    check(inverse(key,'3',{mirror:'3'})=='MATCHED' and inverse(key,'4',{mirror:'3'})=='DIFFERENT_VALUE' and
        inverse(key,'3',{mirror[:3]+('Separate','A','Issuer'):'3'})=='NO_REVERSE_ROW','counterexamples')

def actions(d,cfg):
    check(cfg['headers']['actions']==['date','action','ticker','name','value','contraticker','contraname'],'schema')
    raw={}
    counts=Counter()
    kinds=Counter()
    aligned={}
    for day,act,t,name,val,u,other in original('actions',cfg):
        key=(day,act,t,name,u,other)
        check(key not in raw,'duplicate action')
        kinds[act]+=1
        raw[key]=val
        if act in RULES or act in SIMPLE:
            counts[day,act,t,u if act in RULES else '']+=1
            aligned[key]=val
    transitions=Counter()
    issues=[]
    scan=d.execute('select * from pairs')
    while group:=scan.fetchmany(8192):
        for day,act,t,name,val,u,other,pair,swapped,x,y,n,m,flag in group:
            key=(day,act,t,name,u,other)
            check(raw.pop(key)==val,'original value')
            if act not in RULES and act not in SIMPLE:
                check(flag=='NO_PAIR_RULE' and pair is None,'outside scope')
                transitions['NO_PAIR_RULE']+=1
                continue
            reverse=act in RULES
            partner=RULES.get(act,SIMPLE.get(act))
            who=(u,t) if reverse else (t,'')
            a=counts[day,act,t,u if reverse else '']
            b=counts[day,partner,*who]
            check((swapped,pair,x,y,n,m)==(reverse,partner,*who,a,b or None),'counterpart')
            if not reverse:
                check(flag=='PAIRED' and a==b==1,'from-to count')
                transitions['SAME_SECURITY_FROM_TO']+=1
                continue
            state=inverse(key,val,aligned)
            expected='MISSING_PAIR' if not b else 'AMBIGUOUS' if max(a,b)>1 else 'PAIRED' if state=='MATCHED' else 'REVERSED_FIELDS_REVIEW'
            check(expected==flag,'lookup')
            transitions[flag+'_'+state]+=1
            if state!='MATCHED':
                issues.append([list(key),val,state])
    check(not raw and sum(transitions.values())==cfg['tables']['actions']['rows'],'action population')
    return dict(counts=dict(transitions),issues=sorted(issues),kinds=dict(kinds))

def run(register):
    tests()
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg,r=context()
    binding=save_new(OUT/'范围.json',r)
    files={}
    names=['events','holdings_investor','fundamentals','insiders','funds','stocks']
    pops={}
    for t in names:
        pops[t]=source_map(t,cfg,binding)
        files[t]=sha(OUT/(t+'.json'))
    with connect() as d:
        for name in ['subjects','dictionary','pairs']:
            d.read_parquet(str(REF/'逐键'/(name+'.parquet'))).create_view(name)
        paired=actions(d,cfg)
        terms=dictionary(d,cfg,pops.pop('events'),paired['kinds'])
        master=securities(d,cfg,pops)
    check(sha(SCRIPT)==r['program'],'script binding')
    states={s['id']:'PARTIAL' for s in cfg['tasks']}
    states['B02']='PARTIAL'
    record=OUT/'原包应有复核.json'
    result=dict(binding=binding,files=files,plan=sha(PLAN),snapshot=V,version=RULE,states=states,
        dictionary=terms,master=master,actions=paired,published=False,eligible=False,
        limits=['仅快照内部和程序回读。缺独立历史应有集，无法确认共同缺失。名称与占位代码不建立证券关系。',
        '对换角色完整主键单列于本回执。保留旧分组、原始值和未解决的反例，不更改主档或供应商记录。'])
    tag=save_new(record,result)
    if register:
        commit({k:(v,record) for k,v in states.items()})
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        stored={k:(s,json.loads(p)) for k,s,p in db.execute('select id,state,evidence from work_units where version=?',(RULE,))
                    if k in states and p}
        if register or stored:
            check(stored=={k:(v,dict(path=str(record),sha256=tag)) for k,v in states.items()},'registration')
    print(tag,len(stored),len(states),terms['expected'],len(master['issues']),paired['counts'],len(paired['issues']))

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--register',action='store_true')
    with external_output_lock(M/'主档应有原包重演.lock'):
        run(p.parse_args().register)
