"""Replay formula dependencies and distinguish numerical support from usable data."""
from collections import defaultdict,Counter
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from research_gp_exposure import REPORT as SCOPE,DEST as E,VERSION,D,FIND,I,ISS,F,ROLES,B,BRIDGE,L,LINK,POLICY as BASE
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'反向独立验收'
REPORT=DEST/'按用途核对.json'
POLICY=dict(BASE,目标='重新按每条被读取的原行核对金额警报和按月影响。核对正例、反例、无数据和重叠。',
 判断规则='同金额证据不等于同口径，直接资料与差额互相矛盾时一律保留冲突。另追踪负收入、负成本、其他申报主体和时间差。计数仅供复核，不发布。',
 输入='现存真实分支及原始申报行号、原始期间和累计核查、金额及身份线索。',
 输出='逐行关系回查、实际依赖数、主证据差异、风险来源、受影响键与需复核顺序。零值和负值单独列出。',
 独立验收='Python按全部原始引用反查原行，重新求金额差额，反向统计异动次数，逐键比对SQL结果。校验身份期末、主体和接收日期与候选集合。',
 完成条件='受影响范围完整，所有预期与实际观察一致。缺证和原始分歧均留存。')
def setup(db):
    check(sha(SCOPE)=='511f9abe7e8640d7e9b431a143c8bdbe16e552496f4729a2c50df977d9963d14','风险证据')
    refs={str(SCOPE):sha(SCOPE),**read(SCOPE)['source']}
    for root,doc,pairs in [(D,FIND,{'s':'原行分组','cp':'成本收入分项','bank':'净利息与非息','chg':'字段与列报'}),
          (E,SCOPE,{'ex':'全观察限制','act':'逐行作用'}),(F,ROLES,{'trace':'逐月字段','fields':'字段与申报'}),
          (I,ISS,{'ident':'身份核查','links':'申报候选'}),(B,BRIDGE,{'bridge':'逐月补充证据'}),
          (L,LINK,{'obs':'观察与限制'})]:
        check(sha(doc)==refs[str(doc)],'回执变动')
        for name,filename in pairs.items():
            p=root/(filename+'.parquet')
            refs[str(p)]=read(doc)['files'][p.name]
            db.read_parquet(str(p)).create_view(name)
    check(all(sha(Path(k))==v for k,v in refs.items()),'证据漂移')
    return refs
def verify(db):
    q=lambda s:db.execute(s).fetchall()
    delta={}
    for idx,role,raw,val in q("""select idx,component,original,value from fields where total_candidate and same_unit and same_context
            qualify count(*) over(partition by idx,component)=1"""):
        if raw and val and Decimal(raw)!=Decimal(val):delta[idx,role]=Decimal(raw)-Decimal(val)
    check(len(delta)==3888 and len({k[0] for k in delta})==3772,'差异范围')
    marked={(i,k):d for i,k,d in q('select idx,component,delta from chg')}
    check(marked==delta,'差异值')
    positive=negative=0
    named=Counter()
    for i,k,extra,matched,number in q('select idx,component,extra_value,identical,multiplicity from cp'):
        check((delta[i,k]==extra)==matched,'同报表差额')
        if number!=1:continue
        if matched:
            positive+=1;named[i,k]+=1
        else:negative+=1
    check(positive>0 and negative>0,'对照缺失')
    bank=defaultdict(list)
    for i,n,t,a,b,c,r in q('select idx,n,tags,post_interest,other_income,net_interest,revenue from bank'):
        bank[i].append(n==t and bool(b) and r!=0 and ((bool(a) and a+b==r) or (bool(c) and c+b==r)))
    rows={};counter=Counter()
    for idx,risk,amount,conflict,sd,cd,ns,nc,uses,rev,cost,reported,cc,dimension in q("""select idx,gp_check,gp,gross_conflict,
       sales_diff,cost_diff,named_sales,named_cost,used_count,revenue,cor,statement_gp,gp_labels,dimension from s"""):
        check((sd,cd)==((idx,'revenue') in delta,(idx,'cor') in delta),'差异键')
        check((ns,nc)==(sd and (bank[idx]==[True] or named[idx,'revenue']==1),cd and named[idx,'cor']==1),'关系重放')
        check(conflict==(cc==1 and reported is not None and reported!=amount),'毛利比较')
        rows[idx]=(risk=='DIFFERENT',conflict,sd or cd,uses,rev<0,cost<0,dimension)
        counter['relations']+=int(ns or nc)
    linked=defaultdict(list)
    for i,adsh,cik,issuer,day,raw,period,rp,ddate,end,receipt,cut in q("""select idx,adsh,cik,issuer,filed,raw_day,
         reportperiod,raw_period,ddate,period,received,first_used from links"""):
        if day==raw and period==rp and ddate==end and receipt and cut and receipt<=cut:linked[i].append((adsh,cik!=issuer))
    for i,kind,n in q('select idx,category,used_count from ident'):
        if not n:continue
        candidates=set(linked[i])
        check((kind=='OTHER_ID_EXACT_DATES')==(len(candidates)==1 and all(x[1] for x in candidates)),'跨主体线索')
        check((kind=='MULTIPLE_EXACT')==(len(candidates)>1),'多主体')
    direct=set(q("select security_id,d from trace where direct_match"))
    bridge=set(q("select security_id,d from bridge where extra"))
    check(not direct.intersection(bridge),'重复')
    check(not q("""select security_id,d,ids,phase from obs where phase!='ALTERNATIVE' except all
       select security_id,d,ids,phase from ex limit 1"""),'原观察键')
    tally=Counter();use=Counter()
    cur=db.execute("select security_id,d,phase,ids,amount_state,eligible from ex")
    while batch:=cur.fetchmany(2048):
        for sid,d,phase,ids,status,allow in batch:
            check(not allow,'用途')
            if phase!='FINITE':
                check(status=='NOT_USED','原状态')
                continue
            key=(sid,d);use.update(ids)
            values=[rows[k] for k in ids]
            if any(v[0] for v in values):
                expected='BRIDGE_CONFLICT' if key in bridge else 'DIRECT_GP_DIFFERENCE'
            elif any(v[2] for v in values):expected='FLOW_DIFFERENCE'
            elif key in direct:expected='DIRECT_AMOUNTS'
            elif key in bridge:expected='BRIDGE_AMOUNTS'
            else:expected='MORE_EVIDENCE'
            check(expected==status,'金额分类')
            tally[expected]+=1
            counter['negative_sales']+=any(v[4] for v in values)
            counter['negative_cost']+=any(v[5] for v in values)
    check(len(rows)==len(use)==142487 and all(use[k]==v[3] for k,v in rows.items()),'引用次数')
    check(sum(tally.values())==210700 and tally['BRIDGE_CONFLICT']==196,'有效分支数')
    return dict(amounts=dict(tally),counts=dict(counter),components_equal=positive,components_different=negative)
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=setup(db);checked=verify(db)
        q=db.execute
        q("""create temp table followup as with impacts as (
            select security_id,d,countif(revenue<0) neg_sales,countif(cor<0) neg_cost,
              countif(gp_difference) disputed_amounts,countif(cost_diff or sales_diff) different_lines,
              countif(gp_difference or cost_diff or sales_diff) conflict_rows
              from act group by 1,2)
            select e.security_id,e.d,e.phase,e.amount_state,e.cutoff,e.ids,i.* exclude(security_id,d),
              e.issuer_question,e.has_late,e.disputed,e.versions,e.revisions,e.ambiguous,e.gp_statement,
              e.input_mask,e.venue_hold, false eligible
              from ex e left join impacts i using(security_id,d)""")
        status=[list(r) for r in q("""select amount_state,count(*),countif(neg_cost>0),countif(neg_sales>0),
          countif(neg_cost>0 or neg_sales>0 or disputed_amounts>0 or different_lines>0 or issuer_question>0
             or has_late>0 or disputed>0 or versions>0 or revisions>0 or ambiguous>0 or input_mask is not null or venue_hold is not null)
          from followup group by 1 order by 1""").fetchall()]
        check(sum(r[1] for r in status)==346942,'完整性')
        files=persist(db,Path(tmp),[('逐月交叠风险','followup','security_id,d')])
        doc=dict(program=sha(SCRIPT),manual=VERSION,version=RULE,plan=sha(PLAN),snapshot=V,source=refs,policy=POLICY,files=files,
            checked=checked,columns=['amount_state','positions','negative_cost','negative_sales','any_listed_alert'],stats=status,applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),checked,status)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
