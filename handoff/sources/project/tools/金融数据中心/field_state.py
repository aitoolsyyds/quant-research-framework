"""B07 fixed snapshot. Sparse field exceptions by immutable partition and physical row ordinal."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
import json,sys,tempfile
from center import O,M,V,check,guard,read,sha,external_output_lock
from governance import RULE,WORK,PLAN,QUEUE,FIELDS,SNAP,QDIR
from evidence import acquisition,save_new
from normalize import connect,quote
from source_lineage import OUT as SOURCE
from precision_units import OUT as UNITS
from precision_scan import OUT as SCAN
from fx_joint import OUT as FX
from insider_dates import CASE as DATE_RULE

SCRIPT=Path(__file__)
OUT=WORK/'字段质量索引'/sha(SCRIPT)[:16]
ORDER='FEGPDBCA'
POLICY={
'目标':'让每个已有主键和字段都能找到适用的质量状态、原始定位、检查限制及例外。保持正式查询关闭。',
'范围':'冻结快照全部表、字段、分区和旧初筛。另覆盖日期适用性、零量、报价阈值、财报候选、KRSL、汇率及报表勾稽。未接入规则留 P。',
'业务边界':'每个未核字段默认 P。例外按原业务字段叠加，同一行其他字段不继承。C 仅描述无交易的日期不适用。缺整行需单独的应有集。',
'输入':'原包、标准分区、原初筛、冻结任务、逐项来源、单位约束、独立日期及核对回执、财报申报、候选和修订。',
'输出':'每分区行数、字段数、主键、物理行号和例外位图。按字段默认状态、覆盖数和全部标签还原，保留回查原件的完整路径。',
'判断规则':'按 F E G P D B C A 顺序展示，不丢较低优先标签。空值、未报警和未匹配都不默认通过。原始冲突保留，不自动推广到重述。',
'核验依据':'通过分区和原件摘要、原行号、全主键、证据编号定位。逐键复读旧初筛与后续判据，年度与总体分别对账。',
'容差':'摘要、键、字段、标记和记录计数零容差。金额和时间口径按相应证据，不自行放宽。',
'异常分类':'旧初筛按原因拆到字段。额外关注无交易代码矛盾、单位争议、旧浮点阈值、季度金额差异及衍生窗口。',
'修复方法':'定位精确原始键和关联原件，按披露版本、计量单位及历史时点核原始证据。重新验证受影响字段及依赖。',
'修复边界':'只记录诊断状态，原件、旧标记与候选值不改写。未经正式验收，禁止作为修正数据、合资格数据或研究输入。',
'关联影响':'全部 Q 任务和用途。P、D、E、F、G 有关范围不可用。C 的用途适用性还需单独裁定。',
'独立验收':'从压缩例外重建行键及字段状态，对照独立原始命中、标签交集、日期反例及原件。检查损坏、空分区、未找到和跨版本拒绝。',
'失败恢复':'每个分区核对后整体原子落盘。绑定程序或输入发生变化时不复用旧分区。已有独立引用只读。',
'完成条件':'所有物理记录和字段可还原，例外按主键闭合。缺口、剩余业务核验、来源与许可未闭合时 B07 保持部分。',
'持续维护':'按固定版本和分区重新绑定。后续新增证据只在新索引反映，旧版保留。不得将未知改为已通过。'}

def rules():
    out=defaultdict(dict)
    def add(t,k,fields,label,reason,proof,prior=None):
        family=out[t]
        check(k not in family and label in ORDER and len(family)<60,'rule')
        family[k]=dict(bit=1<<len(family),fields=fields.split(),label=label,reason=reason,proof=proof,prior=prior)
    add('descriptions','TITLE','description','P','缺正文，仅标题','B05','Q19_DESCRIPTION')
    for t in ('stocks','funds'):
        add(t,'ZERO','volume','P','零成交量。须核停牌、价格变化和原始成交','行情交叉范围','Q07_NO_VOLUME')
        add(t,'ZERO_MOVING','volume open high low close','P','零量且价格变动，待核量价口径','行情交叉范围')
    add('stocks','GAP','close','P','旧版报价差异，须核身份和调整基准','行情交叉范围','Q06_COMPARE')
    add('stocks','DECIMAL','close','P','精确十进制复算仍触发','行情交叉范围')
    add('stocks','FLOAT_ONLY','close','P','仅旧浮点比较触发，不能据此认定行情错误','行情交叉范围')
    for k,detail in [('NO_TRADE','无交易且前后余额相同'),('NO_TRADE_UNKNOWN','无交易，余额均空，余额仍待核')]:
        add('insiders',k,'transactiondate','C',detail,'日期适用性复核','Q17_DATE')
    add('insiders','DATE_LATE','transactiondate date','P','交易日期晚于登记日，核对申报号及修订','日期适用性复核','Q17_DATE')
    add('insiders','NO_TRADE_CONFLICT','transactiondate securityadcode','E','明示无交易却出现交易信息','日期适用性复核')
    add('insiders','NEGATIVE','transactionpricepershare','P','价格为负，核原件脚注及交易口径','日期适用性复核','Q17_PRICE')
    add('insiders','UNIT','transactionvalue','P','非零金额单位待裁决，禁止自动放大','B05')
    add('insiders','REVISION','formtype','P','RESTATED 不能直接映射 /A','版本影响')
    add('insiders','NO_CODE','transactioncode','P','有交易日期但交易代码为空','日期适用性复核')
    add('insiders','FORM3','transactiondate formtype','P','初始持有申报出现交易日','日期适用性复核')
    def money(k,cols,label,reason,proof='候选逐字段核验',prior=None):
        add('fundamentals',k,cols,label,reason,proof,prior)
    money('CANDIDATE','assets liabilities equity','P','原 44 条候选，逐项归属另查','候选逐字段核验','Q21_AMOUNT')
    money('GP','gp cor revenue','P','毛利关系超过旧初筛阈值，按列核对','等式及日期核验','Q12_GP')
    money('OP','opinc opex gp','P','营业利润关系超出原有整数差额','等式及日期核验')
    money('FX','fxusd','P','显示汇率为一，至少一对金额不一致','FX')
    money('FX_HIDDEN','fxusd','P','共同区间需要未显示精度','FX')
    for field in ('assets','liabilities','equity'):
        money('ORIGINAL_'+field,field,'E','候选值与原件标签一致，当前值与之冲突，缺可用时点')
        money('DISPLAY_'+field,field,'E','同一披露的展示与标签冲突')
        money('AMENDED_'+field,field,'P','修订另列。不得套用原始版本')
    for field in ('cor','gp','opex','opinc'):
        money('DIRECT_'+field,field,'E','KRSL 原始当季核对冲突，修正未发布','原件对照及隔离更正')
    money('BRIDGE','cor','E','KRSL 后续期间成本与推导冲突','原件对照及隔离更正')
    money('DEPENDENCY','cor gp opex opinc grossmargin','P','KRSL 窗口关联待核','原件对照及隔离更正')
    return dict(out)

def pinned(p,h):
    check(sha(p)==h,'digest '+str(p))
    return read(p)
def load_scope():
    proof=acquisition()['tables']
    inv=read(SNAP)
    orig=QDIR/'Q19_row_review.json'
    screen=read(orig)
    a=UNITS/'单位验收.json'
    b=SOURCE/'来源验收.json'
    c=FX/'共用区间.json'
    constraints=read(a)
    previous=read(b)
    check(constraints['plan']==previous['plan']==sha(PLAN) and read(PLAN)['binding']['catalog_db']==screen['catalog'],'scope')
    cards=pinned(UNITS/'字段精度约束.json',constraints['fields'])
    links=pinned(SOURCE/'逐项证据来源.json',previous['index'])
    lookup=defaultdict(set)
    ptr={}
    proofmap={}
    for i,meta in links.items():
        p=Path(meta['proof']['path'])
        ptr[str(p)]=meta['proof']['sha256']
        lookup[p.stem].add(p)
        proofmap.setdefault(meta['input'],[]).append(i)
    for k,h in ptr.items():check(sha(Path(k))==h,'evidence '+k)
    origins={'B05':a,'B06':b,'FX':c,'screen':orig,'fields':FIELDS,'queue':QUEUE,'snapshot':SNAP}
    family=rules()
    for mapping in family.values():
        for name,rule in mapping.items():
            label=rule['proof']
            if label not in origins:
                p,=lookup[label]
                origins[label]=p
    check(read(origins['日期适用性复核'].parent/'规则与范围.json')['sql']==DATE_RULE,'date logic')
    check(all(read(origins[n])['plan']==sha(PLAN) for n in ('候选逐字段核验','原件对照及隔离更正','行情交叉范围')),'lineage')
    checks=Counter()
    parts={}
    for t,r in inv.items():
        meta=proof[t]
        old=screen['tables'][t]
        spec=pinned(O/'02_标准化数据'/t/V/'manifest.json',meta['manifest'])
        check(old==read(QDIR/'逐条检查'/(t+'.json')) and old['rows']==meta['rows']==spec['unique_rows']
            and old['binding']['pk']==r['pk']==spec['primary_key'] and old['binding']['manifest']==meta['manifest']
            and sha(Path(old['file']))==old['sha256'],'screen '+t)
        check([f['field'] for f in cards if f['table']==t]==r['fields'],'fields')
        known={s['prior'] for s in family.get(t,{}).values() if s['prior']}
        check(all(k in known or not n for k,n in old['counts'].items()),'unmapped prior rule')
        for obj in family.get(t,{}).values():
            check(set(obj['fields'])<=set(r['fields']),'unknown field')
        for path,h in sorted(spec['files'].items()):
            tasks=proofmap[path]
            check(len(tasks)==len(set(tasks)) and all(links[k]['digest']==h for k in tasks),'task pointers')
            year=Path(path).parent.name if len(spec['files'])>1 else 'ALL'
            key=t+'/'+year
            count_ref=SCAN/t/(year+'.json')
            idx=pinned(count_ref,read(SCAN/t/'全表.json')['parts'][count_ref.name])
            check(key not in parts and idx['digest']==h and idx['source']==path,'part collision')
            parts[key]=dict(table=t,year=year,path=path,sha256=h,rows=idx['rows'],tasks=sorted(tasks))
            checks.update(rows=idx['rows'],positions=idx['rows']*len(r['fields']),units=len(tasks))
    check(checks['rows']==screen['rows'] and checks['positions']==constraints['scan']['positions'] and
         checks['units']==len(links) and set(proofmap)=={s['path'] for s in parts.values()},'denominator')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,order=ORDER,
        inputs={k:dict(path=str(p),digest=sha(p)) for k,p in origins.items()},defaults='P',rules=family,
        tasks=len(links),totals=dict(checks),parts=parts,eligible=False)

def proof(cfg,name):
    meta=cfg['inputs'][name]
    return pinned(Path(meta['path']),meta['digest'])

def targeted(cfg):
    rows=defaultdict(list)
    def note(keys,flag,field=None,value=None):
        rows[tuple(keys)].append((flag,field,value))
    amend=proof(cfg,'候选逐字段核验')
    for f in amend['fields']:
        code={'ORIGINAL_TAG_MATCH':'ORIGINAL_','DISPLAY_TAG_CONFLICT':'DISPLAY_'}.get(f['recheck'])
        note(f['key'],'CANDIDATE')
        if code:note(f['key'],code+f['field'],f['field'],f['old'])
    for row in amend['amended_separate']:note(row[:4],'AMENDED_'+row[4],row[4],row[5])
    kr=proof(cfg,'原件对照及隔离更正')
    for f in kr['changes']:
        check(f['status']=='E' and not f['enabled'],'KRSL scope')
        note(f['key'],'DIRECT_'+f['field'],f['field'],f['old'])
    for f in kr['dependencies']:
        pk=[f['row'][k] for k in ('ticker','dimension','date','reportperiod')]
        note(pk,'DEPENDENCY')
        if f['status']=='E':note(pk,'BRIDGE','cor',f['row']['cor'])
    fx=proof(cfg,'FX')
    for part,h in fx['parts'].items():
        data=pinned(FX/part,h)
        for f in data['cases']:
            check(Decimal(f['rate'])==1 and f['status'] in ('DISPLAY','HIDDEN'),'reassess FX exceptions')
            note(f['key'],'FX','fxusd',f['rate'])
            if f['status']=='HIDDEN':note(f['key'],'FX_HIDDEN')
    return rows

def derived(db,cfg,part,targets):
    t,year=part['table'],part['year']
    ruleset=cfg['rules'].get(t,{})
    def flag(k,expr):return f"if(({expr}),{ruleset[k]['bit']}::ubigint,0::ubigint)"
    if t=='descriptions':
        return "select file_row_number idx,"+flag('TITLE',"trim(description)=''")+" mask from src"
    if t in ('stocks','funds'):
        x=proof(cfg,'行情交叉范围')
        name=t+'-'+year[5:]+'.json'
        folder=Path(cfg['inputs']['行情交叉范围']['path']).parent
        r=pinned(folder/name,x['partitions'][name])
        check(r['input']==part['sha256'] and sha(Path(r['file']))==r['sha256'] and r['counts']['rows']==part['rows'],'cross evidence')
        db.read_parquet(r['file'],hive_partitioning=False).create_view('pair',replace=True)
        expr=[flag('ZERO','primary_zero'),flag('ZERO_MOVING','zero_moving')]
        if t=='stocks':
            expr.extend([flag('GAP','legacy_screen'),flag('DECIMAL','decimal_screen'),flag('FLOAT_ONLY','legacy_screen and not decimal_screen')])
        return "select file_row_number idx,"+'+'.join(expr)+" mask from src join pair using(ticker,date)"
    if t=='insiders':
        expr=[flag('NO_TRADE',"reason='no_trade'"),flag('NO_TRADE_UNKNOWN',"reason='no_trade_balance_unknown'"),
              flag('DATE_LATE',"reason='after_filing'"),flag('NO_TRADE_CONFLICT',"reason='conflict'"),
              flag('UNIT',"nullif(transactionvalue,'')::hugeint<>0"),
              flag('NEGATIVE',"nullif(transactionpricepershare,'')::decimal(38,12)<0"),
              flag('REVISION',"contains(formtype,'RESTATED')"),flag('NO_CODE',"transactiondate<>'' and transactioncode=''"),
              flag('FORM3',"formtype like '%3' and transactiondate<>''")]
        return 'select file_row_number idx,'+'+'.join(expr)+' mask from (select *, '+DATE_RULE+' reason from src)'
    if t=='fundamentals':
        db.execute('create or replace temp table active(ticker varchar,dimension varchar,date varchar,reportperiod varchar,tag ubigint)')
        matches=[]
        for pk,hits in targets.items():
            if pk[2][:4]!=year[5:]:continue
            m=0
            for k,c,v in hits:m|=ruleset[k]['bit']
            matches.append([*pk,m])
        if matches:db.executemany('insert into active values(?,?,?,?,?)',matches)
        got=db.sql("""select ticker,dimension,date,reportperiod,assets,liabilities,equity,cor,gp,opex,opinc,fxusd
             from active join src using(ticker,dimension,date,reportperiod)""").fetchall()
        check(len(got)==len(matches),'target keys')
        for row in got:
            values=dict(zip(('assets','liabilities','equity','cor','gp','opex','opinc','fxusd'),row[4:]))
            for k,c,v in targets[row[:4]]:
                if c:check(Decimal(values[c])==Decimal(v),'original drift '+k)
        expr=[flag('GP',"abs(nullif(gp,'')::hugeint-nullif(revenue,'')::hugeint+nullif(cor,'')::hugeint)>1"),
              flag('OP',"abs(nullif(opinc,'')::hugeint-nullif(gp,'')::hugeint+nullif(opex,'')::hugeint)>1")]
        return 'select file_row_number idx,coalesce(tag,0::ubigint)+'+'+'.join(expr)+' mask from src left join active using(ticker,dimension,date,reportperiod)'
    check(not ruleset,'missing handler')
    return None

def labels(family,mask):
    result=defaultdict(list)
    for name,item in family.items():
        if item['bit']&mask:
            for c in item['fields']:result[c].append((name,item['label']))
    return dict(result)
def summarize(family,counts):
    flags,prior=Counter(),Counter()
    field_states=Counter()
    by_row=Counter()
    for mask,n in counts:
        check(0<mask<=sum(f['bit'] for f in family.values()) and n>0,'unknown mask')
        tags=labels(family,mask)
        row={'P'}
        for c,items in tags.items():
            codes={code for k,code in items}
            if codes!={'C'}:codes.add('P')
            for tag in codes:row.add(tag)
            ordered=''.join(x for x in ORDER if x in codes)
            field_states[c+'|'+ordered]+=n
        by_row[next(k for k in ORDER if k in row)]+=n
        for name,item in family.items():
            if item['bit']&mask:
                flags[name]+=n
                if item['prior']:prior[item['prior']]+=n
    return dict(flags=dict(flags),legacy=dict(prior),affected_fields=dict(field_states),affected_rows=dict(by_row))

def part_file(d,folder,binding,key,cfg,targets):
    part=cfg['parts'][key]
    src=Path(part['path'])
    guard(folder,2<<30)
    check(sha(src)==part['sha256'],'hash '+key)
    ref=folder/'分区.json'
    if not folder.exists():
        folder.parent.mkdir(exist_ok=True,parents=True)
        with tempfile.TemporaryDirectory(dir=folder.parent) as w:
            target=Path(w)
            d.execute('create or replace temp view src as select * from read_parquet(?,file_row_number=true,hive_partitioning=false)'.replace('?',"'"+str(src).replace("'","''")+"'"))
            n=part['rows']
            pk=read(SNAP)[part['table']]['pk']
            cols=','.join(quote(c) for c in pk)
            check(d.sql('select count(*),min(file_row_number),max(file_row_number),count(distinct row('+cols+')) from src').fetchall()==[(n,0,n-1,n)],'row coverage '+key)
            sql=derived(d,cfg,part,targets)
            hist=[]
            h=None
            if sql:
                d.execute('create or replace temp table scores as '+sql)
                check(d.sql('select count(*),count(distinct idx),count(mask) from scores').fetchall()==[(n,n,n)],'scored scope')
                hist=[list(row) for row in d.sql('select mask,count(*) from scores where mask>0 group by 1 order by 1').fetchall()]
                if hist:
                    dst=target/'标记.parquet'
                    d.execute("copy (select idx::uinteger ordinal,mask from scores where mask>0 order by idx) to ? (format parquet,compression zstd)",[str(dst)])
                    d.read_parquet(str(dst),hive_partitioning=False).create_view('saved',replace=True)
                    check(not d.sql('''select * from (select idx,mask from scores where mask>0) a
                      full join saved b on a.idx=b.ordinal where a.mask is distinct from b.mask limit 1''').fetchall(),'encoding')
                    h=sha(dst)
                d.execute('drop table scores')
            computed=summarize(cfg['rules'].get(part['table'],{}),hist)
            check(sha(src)==part['sha256'] and sha(SCRIPT)==cfg['program'],'drift')
            save_new(target/'分区.json',dict(binding=binding,key=key,rows=n,hist=hist,digest=h,**computed))
            guard(folder)
            check(not folder.exists(),'race')
            target.rename(folder)
    result=read(ref)
    p=folder/'标记.parquet'
    check(result['binding']==binding and result['key']==key and result['rows']==part['rows']
          and result['digest']==(sha(p) if p.exists() else None),'restart '+key)
    return result

def run(tables,trial):
    guard(OUT,4<<30)
    cfg=load_scope()
    OUT.mkdir(parents=True,exist_ok=True)
    check(len(cfg['policy'])==16 and set(tables)<=set(read(SNAP)),'selection')
    binding=save_new(OUT/'范围.json',cfg)
    targets=targeted(cfg)
    refs={}
    summary={}
    with connect() as db:
        for t,meta in read(SNAP).items():
            if tables and t not in tables:continue
            files=[k for k,p in cfg['parts'].items() if p['table']==t]
            if trial:files=sorted(set([files[0],files[-1]]+[k for k in files if k.endswith(('2002','2008','2024'))]))
            totals=Counter()
            groups=defaultdict(Counter)
            for k in files:
                folder=OUT/k
                data=part_file(db,folder,binding,k,cfg,targets)
                refs[k]=sha(folder/'分区.json')
                totals.update(rows=data['rows'],cells=data['rows']*len(meta['fields']),sparse=sum(n for mask,n in data['hist']))
                for cat in ('flags','legacy','affected_fields','affected_rows'):groups[cat].update(data[cat])
            summary[t]=dict(**totals,**{k:dict(c) for k,c in groups.items()})
            print(t,len(files),dict(totals),flush=True)
            if not trial:
                orig=proof(cfg,'screen')['tables'][t]
                prior=orig['counts']
                if any(v is None for v in prior.values()):
                    n,=db.execute("select count(*) from read_parquet(?)",[orig['file']]).fetchall()[0]
                    check(n==orig['alerts']==0 and all(v is None for v in prior.values()),'unexplained missing counts')
                    prior={k:0 for k in prior}
                check(totals['rows']==orig['rows'] and groups['legacy']==Counter(prior),'legacy totals '+t)
    if not trial and not tables:
        check(set(refs)==set(cfg['parts']),'missing partition')
        print(save_new(OUT/'全表.json',dict(binding=binding,parts=refs,summary=summary,eligible=False)))

if __name__=='__main__':
    with external_output_lock(M/'字段状态生成.lock'):
        run([a for a in sys.argv[1:] if a!='--trial'],'--trial' in sys.argv)
