"""Reconstruct vendor ranges independently from ZIPs and evaluate every frozen key for identity risk."""
from collections import Counter,defaultdict
import csv
from datetime import date,timedelta
import io
from pathlib import Path
import sys
import tempfile
import zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new,acquisition,commit
from governance import WORK,PLAN,RULE,SNAP,QUEUE
from quote_check import checked_manifest
from normalize import connect
from security_timeline import OUT as TL,FILES,BREAKS
from issuer_conflicts import ROOT as REVIEW,OUT as CONFLICT
from issuer_scope import OUT as ADD
from issuer_evidence import OUT as ISSUER
from security_sources import OUT as SEC
from version_delta import OLD,OUT as CHANGES

SCRIPT=Path(__file__)
OUT=WORK/'证券身份逐键复核'/sha(SCRIPT)[:16]
TABLES=('tickers','actions','events','stocks','funds','metrics','fundamentals','daily')
POLICY={
'目标':'独立核查所有主档和变更链，逐分区识别行键适用性、退市边界、身份冲突、历史不足和主档看不到的证券。',
'范围':'冻结 Q03、Q04 的八表未查键及主档和行动 Q22。发行人、投资机构、证券和会计主体分离。',
'业务边界':'查询时仅作候选标识，业务区间可查不等于历史可用。关联异常不推断所有历史记录真实错误。',
'输入':'主档与行动原始 ZIP、两个历史版本、SEC 原始申报头与主体线索、数据库分区、候选区间与证据列表。',
'输出':'原件重建检查、证券及日期覆盖、各分区互斥限制原因、全部代码重叠、主档变更和查询控制。',
'判断规则':'数据源主键精确到表与证券编号。按日期半开区间查覆盖。主档多版本变化不转接。无业务日期的角色只验标识和时点缺证。',
'核验依据':'独立按供应商原始行重建主档和成对变更，逐个比对新旧标识、日期覆盖及原件。外部来源只供可追溯候选。',
'容差':'原始行、主键、日期、覆盖数量和分母完全一致。不能用价格首末日替代上市生效依据。',
'异常分类':'管理人独立、缺主档、未报价、超出观察区间、证券身份疑点、合并边界、历史时点未证和股类冲突。',
'修复方法':'以历史披露原件和交易所生效记录定位实际类别和可用时间，逐项再验证跨表依赖。',
'修复边界':'缺口不补录。禁止按代码或相同发行人跨期拼接，合并前后不得默认会计连续。',
'关联影响':'B03、Q03、Q04、Q22，正式库和历史用途保持限制。',
'独立验收':'从原始 ZIP 独立核对分段边界、代码和交易所。逐表分区核全部分母，使用同日复用、多类股、合并、退市、缺起点和缺已知时刻反例。',
'失败恢复':'绑定原始及标准分区摘要，按实际文件回读恢复，原始证据与旧验收只读。',
'完成条件':'范围及证据对账完成后仅部分登记；历史权益、发行人、已知时点和用途仍需独立证明。',
'持续维护':'每次重验新资料，以及被变更标识关联的历史和下游记录，查询不可回退到无资格数据。'}

def scope():
    proof=acquisition()['tables']
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset'] in TABLES and (r['parent'] in ('Q03','Q04') or
          (r['parent']=='Q22' and r['dataset'] in ('tickers','actions')))]
    paths={t:checked_manifest(t,proof) for t in TABLES}
    for t in TABLES:
        for g in ('Q03','Q04','Q22'):
            if (g=='Q04' and t not in TABLES[:5]) or (g=='Q22' and t not in TABLES[:2]):
                continue
            check({j['input']:j['expected_sha256'] for j in jobs if j['dataset']==t and j['parent']==g}==paths[t],'queue coverage '+g+t)
    docs=[FILES/'区间.json',REVIEW/'独立核对.json',ADD/'合并范围.json',SEC/'原始键/来源核对.json',ISSUER/'发行人索引.json']
    t,r,a,s,e=map(read,docs)
    for name,k,n in ((TL,'范围.json',t['binding']),(CONFLICT,'范围.json',r['rule']),
                     (ADD,'范围.json',a['rule']),(SEC,'规则.json',s['rule']),(ISSUER,'规则.json',e['rule'])):
        check(sha(name/k)==n and read(name/k)['plan']==sha(PLAN),'frozen scope')
    check(read(CONFLICT/'范围.json')['master']==sha(docs[0]) and read(ADD/'范围.json')['audit']==sha(docs[1])
       and read(ADD/'范围.json')['index']==sha(docs[4]) and read(TL/'范围.json')['source']==sha(docs[3]),'sources')
    check(not a['same_scope_missing'] and not a['extra_in_legacy'] and not a['unexpected_legacy'],'scope overlap')
    for p in docs:
        for k,h in read(p).get('files',{}).items():
            check(sha(p.parent/k)==h,'artifact')
        for k,h in read(p).get('parts',{}).items():
            part=p.parent/k/'回读.json'
            check(sha(part)==h and all(sha(part.parent/n)==v for n,v in read(part)['files'].items()),'issuer shard')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,program=sha(SCRIPT),paths=paths,
        jobs=[r['id'] for r in jobs],dependencies={str(p):sha(p) for p in docs},old=sha(OLD),
        source={t:proof[t]['sha256'] for t in TABLES},counts={t:proof[t]['rows'] for t in TABLES})

def raw(p,h):
    check(sha(p)==h,'original hash')
    with zipfile.ZipFile(p) as z,z.open(z.namelist()[0]) as f:
        yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)

def tables(db):
    for f in [*FILES.glob('*.parquet'),REVIEW/'risk.parquet',REVIEW/'conflicts.parquet']:
        db.read_parquet(str(f),hive_partitioning=False).create_view(f.stem)

def raw_replay(db,scope):
    master={}
    by_symbol={}
    raw_roles={}
    for r in raw(Path(read(SNAP)['tickers']['path']),scope['source']['tickers']):
        t,sid=r['ticker'],'SHARADAR:'+r['permaticker']
        role=r['table']
        key=(role,r['permaticker'],t)
        check(key not in raw_roles,'duplicate master')
        raw_roles[key]=r
        if role!='holdings_investor':
            check(master.setdefault(sid,t)==t and by_symbol.setdefault(t,sid)==sid,'vendor security ambiguity')
    fields=read(SNAP)['tickers']['fields']
    materialized=db.sql('select '+','.join('"'+k+'"' for k in fields)+' from roles').fetchall()
    check(len(materialized)==len(raw_roles) and all(raw_roles[x[:3]]==dict(zip(fields,x)) for x in materialized),'original roles')
    check(set(db.sql('select security_id,ticker from master').fetchall())==set(master.items()),'master population')
    recorded=Counter(db.sql('select date,action,ticker,name,value,contraticker,contraname from edges').fetchall())
    changes=defaultdict(lambda:defaultdict(dict))
    starts={}
    stops={}
    for r in raw(Path(read(SNAP)['actions']['path']),scope['source']['actions']):
        d,k,t,n,v,c,y=key=tuple(r.values())
        check(recorded.pop(key,None)==1,'action relation')
        if t not in by_symbol:
            continue
        if k in ('initiated','listed'):
            check(t not in starts,'multiple starts')
            starts[t]=(k,d,c)
        if k=='delisted':
            check(t not in stops,'multiple delist')
            stops[t]=d
        if k.startswith(('tickerchange','exchange')) or k in BREAKS:
            changes[t][d][k]=c if k.startswith('tickerchange') else y
    check(not recorded and set(starts)==set(by_symbol),'all starts')
    actual=defaultdict(list)
    for sid,s,e,code,venue,k,term,flag,epoch,gap,vgap,anchor in db.sql("""select security_id,valid_from,valid_to,
          symbol_hint,exchange_hint,known_from,known_to,transition,segment,symbol_gap,market_gap,eligible
          from periods order by security_id,valid_from""").fetchall():
        check(not k and not term and anchor=='NO' and s<e,'future access')
        actual[sid].append((s,e,code,venue,flag,int(epoch),int(gap),int(vgap)))
    count=Counter()
    for t,sid in by_symbol.items():
        role=next((raw_roles[(k,sid[9:],t)] for k in ('stocks','funds') if (k,sid[9:],t) in raw_roles),None)
        if not role:
            check(sid not in actual,'unpriced extension')
            count['no_quote']+=1
            continue
        k,lo,symbol=starts[t]
        hi=role['lastpricedate']
        check(lo==role['firstpricedate'] and ((t in stops and stops[t]==hi and role['isdelisted']=='Y') or
           (t not in stops and role['isdelisted']=='N')),'trading window')
        count[k]+=1
        count['delisted']+=int(t in stops)
        z=sorted([(d,r) for d,r in changes[t].items() if lo<=d<=hi])
        market=next((r['exchangefrom'] for d,r in z if 'exchangefrom' in r),'')
        current=lo
        cls=bad=venue_bad=0
        chunks=[]
        flag=''
        for d,r in z:
            if d>current:
                chunks.append((current,d,symbol,market,flag,cls,bad,venue_bad))
            if 'exchangefrom' in r:
                venue_bad|=int(market!=r['exchangefrom'])
                market=r['exchangeto']
            if 'tickerchangefrom' in r:
                bad|=int(symbol!=r['tickerchangefrom'] and (lo!=d or symbol!=r['tickerchangeto']))
                symbol=r['tickerchangeto']
            flag='|'.join(sorted(k for k in r if k in BREAKS))
            cls+=int(bool(flag))
            current=d
        end=(date.fromisoformat(hi)+timedelta(days=1)).isoformat()
        chunks.append((current,end,symbol,market,flag,cls,bad,venue_bad))
        check(actual.pop(sid)==chunks,'span differences '+t)
        count['segments']+=len(chunks)
        count['venue_breaks']+=venue_bad
        count['ticker_breaks']+=bad
    check(not actual,'unmatched segment')
    history={}
    for k,info in read(OLD).items():
        if not k.endswith('/tickers.zip'):
            continue
        ref=CHANGES/'tickers'/info['sha256']/'版本差异.json'
        check(sha(ref)==read(CHANGES/'tickers/历史对账.json')['pairs'][k],'history source')
        before={(r['table'],r['permaticker']):r for r in raw(Path(k),info['sha256'])}
        after={(role,perm):r for (role,perm,t),r in raw_roles.items()}
        check(len(before)==read(ref)['old'] and len(after)==len(raw_roles),'old and new identity')
        common=before.keys()&after.keys()
        changes_per_field={name:sum(before[x][name]!=after[x][name] for x in common) for name in
                       ('ticker','exchange','category','secfilings','cusips','figi','isdelisted')}
        history[k]=dict(old_only=len(before.keys()-after.keys()),new_only=len(after.keys()-before.keys()),
           common=len(common),changes=changes_per_field)
    return dict(rows=len(materialized),identities=len(master),ranges=dict(count),history=history)

def controls(db):
    # Exact known-time evidence is deliberately absent for these candidate spans.
    check(not db.sql("""select 1 from periods where try_cast(known_from as timestamptz)<=timestamptz '2026-12-11 23:59:59+00'
           and (known_to='' or try_cast(known_to as timestamptz)>timestamptz '2026-12-11 23:59:59+00') limit 1""").fetchall(),'unknown time leaks')
    check(db.sql("""select count(distinct security_id) from periods where symbol_hint='PROX'
           and valid_from<='2002-03-26' and valid_to>'2002-03-26'""").fetchall()==[(2,)],'collision test')
    check(db.sql("""select count(*) from periods where ticker='CNTM' and valid_from<='2025-05-08'
         and valid_to>'2025-05-08'""").fetchall()==[(0,)],'end date')
    check(db.sql("""select count(*) from periods where ticker in ('ASBP','CNTM') and transition='spacmerger'
          and accounting_entity_id='' and eligible='NO'""").fetchall()==[(2,)],'predecessor test')
    check(db.sql("""select count(*) from risk where link_state='E' and ticker in ('KEGX','TFSA','TPTA','EZT','QVCDQ')""").fetchall()==[(5,)],'identity tests')
    check(db.sql("""select count(*) from conflicts where company_symbol='ANSS' and not replace_allowed""").fetchall()==[(1,)],'reuse')
    check(not db.sql("select * from master where start_kind='initiated' and listing_claim is not null limit 1").fetchall(),'coverage anchor')
    return ['unknown_time','same_day_code','end_exclusive','spac','venue_and_classes','reuse','initial_coverage']

def measure(db,t,path):
    db.read_parquet(path,hive_partitioning=False).create_view('batch',replace=True)
    n=db.sql('select count(*) from batch').fetchall()[0][0]
    if t=='tickers':
        groups=dict(db.sql("""select case when "table"='holdings_investor' then 'INVESTOR_ROLE'
                    when r.security_id is null then 'NO_MASTER' when r.link_state='E' then 'DISPUTED'
                    else 'PROFILE_ONLY' end state,count(*) from batch b left join risk r on b.ticker=r.ticker
                 and b.permaticker=r.permaticker and b."table"<>'holdings_investor' group by 1""").fetchall())
    else:
        groups=dict(db.sql("""select case when r.security_id is null then 'NO_MASTER'
                when r.link_state='E' then 'DISPUTED'
                when r.no_price_history then 'NO_QUOTES'
                when b.date<m.start_at then 'PRE_START'
                when b.date>m.hi then 'AFTER_LAST'
                when r.breaks>0 then 'HAS_TRANSITION'
                else 'TIME_OR_CLASS_OPEN' end state,count(*)
             from batch b left join risk r on b.ticker=r.ticker
             left join master m on m.security_id=r.security_id group by 1""").fetchall())
    check(sum(groups.values())==n,'partition coverage')
    return groups

def run(mode):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=scope()
    rule=save_new(OUT/'范围.json',cfg)
    with connect() as db:
        tables(db)
        report=OUT/'原始区间.json'
        if not report.exists():
            tests=controls(db)
            replay=raw_replay(db,cfg)
            save_new(report,dict(binding=rule,controls=tests,**replay))
        check(read(report)['binding']==rule,'originals')
        print(sha(report),read(report)['ranges'],flush=True)
        totals={}
        parts={}
        for t in TABLES:
            total=Counter()
            inputs=sorted(cfg['paths'][t])
            for file in ([inputs[-1]] if mode=='--trial' else inputs):
                target=OUT/(t+'-'+cfg['paths'][t][file][:24]+'.json')
                if not target.exists():
                    guard(OUT,3<<30)
                    save_new(target,dict(rule=rule,file=file,groups=measure(db,t,file)))
                item=read(target)
                check(item['rule']==rule and item['file']==file,'partition evidence')
                parts[target.name]=sha(target)
                total.update(item['groups'])
            print(t,dict(total),flush=True)
            if mode!='--trial':
                check(sum(total.values())==cfg['counts'][t],'actual denominator')
            totals[t]=dict(total)
        if mode=='--trial':
            return
        check(len(parts)==sum(map(len,cfg['paths'].values())) and sha(SCRIPT)==cfg['program'],'partitions')
        states={key:'PARTIAL' for key in ['B03',*cfg['jobs']]}
        cert=OUT/'证券历史核验.json'
        print(save_new(cert,dict(plan=sha(PLAN),snapshot=V,version=RULE,rule=rule,states=states,replay=sha(report),
            parts=parts,totals=totals,eligible=False,corrections=0,
            limits='按原证券标识和事件边界核技术覆盖。移除通知、合并前身、历史连续性、可用时间、交易资格未完全证实。')),len(states))
    if mode=='--register':
        commit({k:(v,cert) for k,v in states.items()})

if __name__=='__main__':
    with external_output_lock(M/'证券身份逐键复核.lock'):
        check(sys.argv[1:] in ([],['--trial'],['--register']),'mode')
        run(sys.argv[1] if len(sys.argv)>1 else '')
