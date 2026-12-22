"""Rebuild each candidate hypothesis using public original XML, fixed-width lists and raw vendor positions."""
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M, guard, check, read, sha, external_output_lock
from evidence import save_new
from governance import WORK
from normalize import connect
from form13_issuer_lines import HISTORY, original, REVIEW
from form13_axis_replay import inputs, rows
from form13_reporting_basis import REPORT, OUT as TRIAL, FINAL_OUT, FINAL, DAY, RAW, KEY, VALUES, config

SCRIPT=Path(__file__)
OUT=WORK/'机构候选口径原包重算'/sha(SCRIPT)[:16]/TRIAL.parent.name
PROOF=OUT/'独立复算.json'

def outcome(cash,qty):
    gap=max(abs(cash),abs(qty)*1000)
    return 'INSIDE' if gap<50000 else 'BOUNDARY' if gap==50000 else 'OUTSIDE'

def security_list(classes):
    lines=(RAW/(KEY+'.txt')).read_text(encoding='ascii').splitlines()
    counts=Counter(x[:9] for x in lines)
    check(len(lines)==25789,'官方行数')
    result={}
    for i,x in enumerate(lines,1):
        code=x[:9]
        if counts[code]!=1 or x[67:70]=='*D*': continue
        title=x[40:67].strip()
        result[code]=(i,x[10:40].strip(),title,'COMMON' if title in classes else 'UNIT' if title.startswith('UNIT ') else 'OTHER')
    return result

def replay(db,cfg):
    q=db.execute
    cohort={(i,t,k):(f,c,d) for i,t,k,f,c,d in q("""select investorid,ticker,securitytype,filing,candidate_id,amount_check
        from read_parquet(?) where rationale='CANDIDATE'""",[str(FINAL/'unmatched.parquet')]).fetchall()}
    check(len(cohort)==1378,'受检分母')
    ids={v[0] for v in cohort.values()}
    controls=defaultdict(list)
    q('select accession_number,investorid,ticker,cusip,k,usd from read_parquet(?)',[str(VALUES/'checks.parquet')])
    while block:=db.fetchmany(32768):
        for f,i,t,c,k,d in block:
            if f in ids: controls[f,i].append((t,c,k,d))
    history=read(HISTORY)
    revised=read(REVIEW/'异动申报.json')
    history.update(revised)
    directory=security_list(cfg['classes'])
    lines=defaultdict(dict)
    n=0
    for f in sorted(ids):
        children=ET.fromstring(original(history[f],revised))
        check(len(children)==history[f]['count'],'申报件行数')
        n+=len(children)
        for item in children:
            def field(tag):
                return (item.findtext('.//{*}'+tag) or '').strip()
            if field('sshPrnamtType')!='SH' or field('putCall'): continue
            v=lines[f].setdefault(field('cusip'),[0,0,0,0])
            v[0]+=1
            v[1]+=int(field('value'))
            v[2]+=int(field('sshPrnamt'))
            v[3]+=bool(field('otherManager'))
    print('原件逐行',len(ids),n,flush=True)
    claims=Counter()
    choices=defaultdict(list)
    for (i,t,k),(f,c,_) in cohort.items():
        if c not in directory or directory[c][3]!='COMMON' or k!='SHR': continue
        for code,v in lines[f].items():
            if code==c or code[:6]!=c[:6] or code not in directory: continue
            j,issuer,title,role=directory[code]
            if issuer!=directory[c][1] or role not in ('COMMON','UNIT'): continue
            choices[i,t,k].append((code,title,j,role,*v))
            claims[i,code]+=1
    used={(i,c) for (i,t,k),(f,c,_) in cohort.items()}
    q("select investorid,prior_id,securitytype from read_parquet(?)",[str(FINAL/'peers.parquet')])
    while group:=db.fetchmany(32768):
        for i,c,k in group:
            if (i,c) in claims and k not in ('CLL','PUT','DBT'): used.add((i,c))
    positions={}
    inv,_=inputs()
    for t,i,k,d,v,u in rows('holdings',inv):
        key=i,t,k
        if key in cohort:
            check(d==DAY and key not in positions,'原件键')
            positions[key]=(Decimal(v)*1000000,Decimal(u)*1000)
    check(set(positions)==set(cohort),'原始范围')
    variants={}
    options=Counter()
    for key in db.read_parquet(str(FINAL_OUT/'options.parquet')).fetchall():
        options[tuple(key)]+=1
    for row in db.read_parquet(str(FINAL_OUT/'variants.parquet')).fetchall():
        variants[(*row[:3],row[14])]=row
    check(len(variants)==4*len(cohort),'试验键')
    matrix=Counter()
    reasons=defaultdict(list)
    k_checks=defaultdict(list)
    alternate=Counter()
    for (i,t,k),(f,c,old) in cohort.items():
        cash,qty=positions[i,t,k]
        count,amount,units,shared=lines[f][c]
        check(not shared and old==outcome(amount-cash,units-qty),'原始差异')
        line,issuer,_,cl=directory.get(c,(None,None,None,None))
        relevant=[(a,b) for tick,sec,a,b in controls[f,i] if t!=tick and c!=sec]
        tests=(len(relevant),sum(a and not b for a,b in relevant),sum(b and not a for a,b in relevant)) if relevant else (None,)*3
        extra=defaultdict(list)
        for x in choices[i,t,k]:
            code,title,j,role,m,v,u,h=x
            z=claims[i,code]
            why='OCCUPIED' if (i,code) in used else 'AMBIGUOUS' if z!=1 else 'SHARED' if h else 'TRIAL'
            opt=(i,t,f,c,*x,z,why)
            check(options.pop(opt)==1,'同发行人对边')
            extra[role].append((why,v,u))
            alternate[role,why]+=1
        hits=[]
        for mode in ('BASE','K','COMMON','UNIT'):
            trial=extra[mode]
            if mode in ('BASE','K'):
                dv=amount*(1000 if mode=='K' else 1)-cash
                du=units-qty
            elif trial and all(b[0]=='TRIAL' for b in trial):
                dv=amount+sum(s[1] for s in trial)-cash
                du=units+sum(s[2] for s in trial)-qty
            else: dv=du=None
            status=outcome(dv,du) if dv is not None else 'UNAVAILABLE'
            compare=(i,t,k,f,c,count,amount-cash,units-qty,old,cash,qty,line,issuer,cl,mode,line,len(trial) or None,*tests,dv,du,status)
            check(variants.pop((i,t,k,mode))==compare,'逐键差异 '+mode+' '+t)
            matrix[mode,old,status]+=1
            if old=='OUTSIDE' and status in ('INSIDE','BOUNDARY'):
                hits.append(mode)
                if mode=='K':
                    total,kk,usd=tests
                    label='NO_CONTROLS' if not total else 'MIXED' if kk and usd else 'ALL_K' if kk==total else 'SOME_K' if kk else 'NO_K'
                    k_checks[label].append(f)
        if old=='OUTSIDE': reasons['+'.join(sorted(hits)) or 'UNEXPLAINED'].append(t)
    check(not variants and not options,'余项')
    def aggregate(items): return [[k,len(v),len(set(v))] for k,v in sorted(items.items())]
    stats=dict(matrix=[[*k,v] for k,v in sorted(matrix.items())],candidates=[[*k,v] for k,v in sorted(alternate.items())],
               causes=aggregate(reasons),k_controls=aggregate(k_checks))
    check(stats==read(REPORT)['stats'],'全量比较')
    return dict(forms=len(ids),lines=n,keys=len(positions),stats=stats)

def run():
    guard(OUT,4<<30)
    cfg,_,_=config()
    check(sha(REPORT)=='c12c7ea5ba1d7c48316fd3e699e8b86bd4db8db64cbd3a229578173ca86845b5'
          and read(REPORT)['binding']==sha(TRIAL/'假设.json') and read(TRIAL/'假设.json')==cfg
          and all(sha(FINAL_OUT/k)==h for k,h in read(REPORT)['files'].items()),'假设变化')
    with connect() as db:
        result=replay(db,cfg)
    OUT.mkdir(parents=True,exist_ok=True)
    print(PROOF,save_new(PROOF,dict(program=sha(SCRIPT),binding=sha(REPORT),observed=result,eligible=False,corrected=0)),
          result['stats']['causes'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'机构口径独立复算.lock'):
        run()
