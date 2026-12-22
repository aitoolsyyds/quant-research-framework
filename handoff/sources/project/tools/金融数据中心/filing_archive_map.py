"""Recover permanent-ID comparisons from underlying masters and validate old/new raw ordinals with a second reader."""
import csv,io,zipfile,tempfile,shutil
from collections import Counter
from pathlib import Path
from center import M,V,guard,sha,check,read,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from evidence import save_new
from normalize import connect
from symbol_sources import archives
from filing_case_sources import REPORT,OUT as SOURCE,REF,POLICY as BASE
from gp_history_check import OUT as PRIOR
SCRIPT=Path(__file__)
OUT=WORK/'财报历史身份与原行复核'/sha(SCRIPT)[:16]
PROOF=OUT/'原包复验.json'
POLICY=dict(BASE,目标='对全部旧记录独立核实清洗行到原始CSV行的顺序，诊断未找到的原始代码和四键及字段变动。',
 输入='主档和两版供应商原始财报、公司行动、试算输入及已完成的独立旧版映射。',
 判断规则='按同一财报主档永久编号分开读取两版代码。外包按原始顺序独立解析，不采用当前代码反向替代。仅以完整日期、期间与维度比较候选。保留全部更名事件和同一代码多次使用情况。',
 独立验收='从临时解压原CSV按单线程重建位置，以旧序号和归档四键双向比较全部原始键。提供原代码、永久号映射和四个输入数值差异。改名事件不等于历史资格证明。')
def onezip(ref):
    p=Path(ref['path'])
    check(sha(p)==ref['digest'],'包摘要')
    with zipfile.ZipFile(p) as z,io.TextIOWrapper(z.open(p.stem+'.csv'),encoding='utf-8-sig',newline='') as f:
        yield from csv.DictReader(f,strict=True)
def run():
    guard(OUT,12<<30)
    cfg=read(SOURCE/'范围.json');report=read(REPORT);s=read(PRIOR/'归档核对.json')
    check(sha(REPORT)=='a797904bf758b587be3b7ef748ed0b34b64a92e4ef52c474199406cf15ef44b5'
       and report['binding']==sha(SOURCE/'范围.json') and cfg['ref']==sha(REF) and cfg['plan']==sha(PLAN)
       and sha(PRIOR/'归档核对.json')=='c33f98f88a4a672eb91c39bb3ce1e4bb06177cf137ec013dd143484735c9188d'
       and sha(PRIOR/'差异逐键.json')==s['refs']['差异逐键.json'],'来源')
    legacy={x['ordinal']:x for x in read(PRIOR/'差异逐键.json')}
    links={};ticks=archives('tickers');actions=archives('actions')['snapshot']
    for name in ('base','snapshot'):
        m={}
        for n,row in enumerate(onezip(ticks[name])):
            if row['table']!='fundamentals':continue
            k='SHARADAR:'+row['permaticker']
            check(k not in m,'永久号')
            m[k]=[row['ticker'],n,row['secfilings']]
        links[name]=m
    cols=cfg['columns']
    fact=Path(cfg['fact']['path'])
    check(sha(fact)==cfg['fact']['sha256'],'旧版输入')
    OUT.mkdir(exist_ok=True,parents=True)
    status={};flags={};mapping={}
    with connect() as db:
        sql=db.execute
        sql("set threads=1");sql("set preserve_insertion_order=true")
        sql("create temp table a as select * from read_parquet(?)",[str(fact)])
        sql('create temp table ids(security_id varchar,before_code varchar,after_code varchar)')
        sql('insert into ids select unnest(?),unnest(?),unnest(?)',[list(links['base']),[v[0] for v in links['base'].values()],
            [links['snapshot'].get(k,[None])[0] for k in links['base']]])
        check(sql('select count(*),countif(ticker=before_code and after_code is not null) from a join ids using(security_id)').fetchone()==(327788,327788),'历史主档')
        for name in ('base','snapshot'):
            p=SOURCE/(name+'.json')
            check(sha(p)==report['base' if name=='base' else 'current'],'引用')
            doc=read(p);ref=cfg['files'][name]
            src=Path(ref['path'])
            check(sha(src)==ref['digest']==doc['digest'],'原始财报')
            sql("create or replace temp table loc as select unnest(?)::bigint as ordinal,unnest(?)::bigint as rawrow",
                [list(map(int,doc['raw_positions'])),list(doc['raw_positions'].values())])
            with tempfile.TemporaryDirectory(dir=OUT) as td,zipfile.ZipFile(src) as z:
                member=z.getinfo('fundamentals.csv')
                guard(OUT,member.file_size*2)
                f=Path(td)/'source.csv'
                with z.open(member) as a,f.open('xb') as b:shutil.copyfileobj(a,b,1<<22)
                check(f.stat().st_size==member.file_size,'解压')
                sql("""create or replace temp table r as select row_number() over ()-1 as pos,"""+','.join(cols)+"""
                  from read_csv(?,header=true,all_varchar=true,parallel=false,nullstr='__NO_NULL_TOKEN_ALLOWED_IN_THIS_ARCHIVE__',delim=',',quote='"',escape='"',strict_mode=true)""",[str(f)])
                check(sql('select count(*),countif('+' or '.join(k+' is null' for k in cols)+') from r').fetchone()==(doc['rows'],0),'行数和文本空位')
            if name=='base':
                check(sql("select countif(gp='' or assets='' or cor='' or revenue='') from r join loc on rawrow=pos").fetchone()==(5294,),'原始空白')
            test=' or '.join(f'a.{k} is distinct from r.{k}' for k in cols)
            matches=sql("""select count(*),countif(a.ticker=r.ticker and a.date=r.date and a.dimension=r.dimension
                and a.reportperiod=r.reportperiod),countif("""+test+""") from a join loc using(ordinal) join r on rawrow=pos""").fetchone()
            check(matches[0]==matches[1]==doc['matched'] and (name!='base' or matches[2]==0),'原包行 '+str(matches))
            status[name]=list(matches)
            if name=='base':continue
            financial=['assets','gp','revenue','cor']
            delta=' or '.join(f'a.{k} is distinct from r.{k}' for k in financial)
            pairs=','.join('a.'+k+',r.'+k for k in financial)
            sql("""create temp table diff as select a.ordinal,a.security_id,a.ticker,after_code,a.dimension,a.date,a.reportperiod,r.pos,
                case when r.pos is null then 'NO_KEY' when a.ticker<>after_code then 'SYMBOL' else 'FIELD' end as reason,
                """+pairs+""" from a join ids using(security_id) left join r on r.ticker=after_code and a.date=r.date and
                a.reportperiod=r.reportperiod and a.dimension=r.dimension where r.pos is null or a.ticker<>after_code or """+delta)
            for oid,sid,t,new,dim,day,end,pos,state,*vals in sql('select * from diff order by ordinal').fetchall():
                x=legacy.pop(oid)
                check([sid,t,new,dim,day,end,state]==[x[n] for n in ['security_id','ticker','latest','dimension','date','reportperiod','category']]
                   and vals==[x[k+suffix] for k in financial for suffix in ('','_new')],'四字段 '+str(oid))
                if state=='SYMBOL':
                    check(vals[::2]==vals[1::2],'更名数值变动')
                    mapping[t,new]=[]
                flags[str(oid)]=dict(identity=sid,ticker=t,candidate=new,ordinal=pos,state=state)
            check(not legacy and set(doc['absent'])=={int(i) for i,item in flags.items() if item['state']!='FIELD'}
              and set(doc['actual_changes'])=={i for i,item in flags.items() if item['state']=='FIELD'},'差异覆盖')
    for n,row in enumerate(onezip(actions)):
        if row['action']=='tickerchangefrom' and (row['contraticker'],row['ticker']) in mapping:
            mapping[row['contraticker'],row['ticker']].append([n,row['date']])
    check(all(mapping.values()) and sorted((t,n,d) for (t,n),lst in mapping.items() for _,d in lst)==
       sorted((x['contraticker'],x['ticker'],x['date']) for x in s['summary']['actions']),'更名')
    item=dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,source=sha(REPORT),prior=sha(PRIOR/'归档核对.json'),
       masters=ticks,actions=actions,stats=status,diff=flags,counts=dict(Counter(x['state'] for x in flags.values())),
       symbols=[[t,n,v] for (t,n),v in sorted(mapping.items())],corrected=0,eligible=False)
    print(save_new(PROOF,item),status,item['counts'],flush=True)
    check(read(PROOF)==item,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
