"""Profile the exact incoming field lexemes before any rounding or economic interpretation."""
from collections import Counter
from pathlib import Path
from datetime import date
from decimal import Decimal
import re,sys

from center import V,M,guard,sha,read,check,external_output_lock
from governance import PLAN,RULE,FIELDS,SNAP,WORK
from normalize import connect,quote
from evidence import acquisition,save_new
from quote_check import checked_manifest
from field_archive import annotate

SCRIPT=Path(__file__)
OUT=WORK/'字段原始精度'/sha(SCRIPT)[:16]
POLICY={
 '目标':'先对完整快照逐字段测量数值的文本精度、数据类型和原定义偏差，再评估单位和允许误差。',
 '范围':'全部冻结表、所有标准分区及全部字段。每个单元含空值，单列字段位置总数和记录总数。',
 '业务边界':'文本小数位、声明展示单位、底层原值精度和实际舍入方法分别管理。形式无误不表示业务已核实。',
 '输入':'冻结字段、原始字段说明、DDL、已核验分区、无损原包与计划版本。',
 '输出':'逐字段和分区空白、非空格式、正负及零、实际小数位、指数计数，保留原字符串和回查依据。',
 '判断规则':'按原文计算带指数的十进制末位与非零值所需最少小数位。零值显示位数保留。标识按文本，日期严格校历。',
 '核验依据':'按包和分区绑定哈希，匹配字段顺序。未给出量纲、舍入或容忍度不推定。',
 '容差':'标识和日期精确一致。字符完整性、整数及十进制的可表示性均零容差。声明小数位只核查显示约束。',
 '异常分类':'非空无效、整数含非整值、声明小数位不兼容、真实空白、零、负数和科学计数分别登记。',
 '修复方法':'先从 ZIP 重读原值和说明，对照申报原件、报告币种、成交类别或计量分母。处理错误按新版本修复再复算。',
 '修复边界':'不覆盖文本，不按整数类型强制转换，不由观察到的小数位猜舍入，不以初筛值设通过阈值。',
 '关联影响':'B01、B05、B06、B07、Q02、Q06 至 Q22。金额、复权、汇率、数量、比例、计数及各自派生关系。',
 '独立验收':'代表性小表和跨期分区用独立十进制实现核所有字段。原包另路核数字符和零空分布，全部位置与分区对账。',
 '失败恢复':'分区完成后按摘要保存，规则、数据或程序变化则重验相关范围，保留此前产物和未核项。',
 '完成条件':'每个表和字段的分母、类型、差异、单位依据和精度限制均有记录。原件核验、舍入规则与用途缺口不得算通过。',
 '持续维护':'新增字段、类型或原始精度变化按表重新冻结。按来源版本保留原判别与复核记录。'}
NUMBER=r'[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([Ee][+-]?[0-9]{1,3})?'
ZERO=r'[+-]?(0+(\.0*)?|\.0+)([Ee][+-]?[0-9]{1,3})?'
FLAGS=['blank','bad','negative','zeros','scientific','nonintegral','above_declared']

def definitions():
    meta=read(FIELDS)
    schema=read(SNAP)
    check(sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name] and
        [(f['table'],f['field']) for f in meta]==[(t,c) for t,item in schema.items() for c in item['fields']],'schema order')
    out={t:[] for t in schema}
    for field in meta:
        ref=annotate(field)
        unit=ref['unit']
        kind='number' if unit!='text' and ref['sql'].split()[0] in ('INTEGER','REAL') else (
            'date' if unit=='date (YYYY-MM-DD)' else 'flag' if unit=='Y/N' else 'text')
        out[field['table']].append(dict(name=field['field'],kind=kind,unit=unit,sql=ref['sql'],
            places=ref['reported_decimals'],pk=field['key'],title=ref['zh']))
    return out

def setup():
    guard(OUT,4<<30)
    tables=acquisition()['tables']
    schema=definitions()
    check(set(schema)==set(tables),'tables')
    cfg=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,
          inputs=tables,fields=sha(FIELDS),typed=schema,reader=sha(SCRIPT.with_name('field_archive.py')),
          expected=sum(tables[t]['rows']*len(fields) for t,fields in schema.items()))
    OUT.mkdir(parents=True,exist_ok=True)
    return cfg,save_new(OUT/'范围.json',cfg)

def expr(name,kind,places):
    c=quote(name)
    if kind=='text':
        return f"countif({c}='')"
    if kind in ('date','flag'):
        valid=(f"regexp_full_match({c},'[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}') and try_cast({c} as date) is not null and left({c},4)<>'0000'"
               if kind=='date' else f"{c} in ('Y','N')")
        return f"countif({c}=''),countif({c}<>'' and not ({valid}))"
    # No conversion of an amount to float, Decimal(38,s) or any fixed-width number.
    # Negative histogram keys are reserved for empty and malformed values.
    scientific=f"contains(lower({c}),'e')"
    coefficient=f"if({scientific},split_part(lower({c}),'e',1),{c})"
    exponent=f"if({scientific},try_cast(split_part(lower({c}),'e',2) as int),0)"
    fraction=f"if(contains({coefficient},'.'),length({coefficient})-strpos({coefficient},'.'),0)"
    trailing=f"length(replace({coefficient},'.',''))-length(rtrim(replace({coefficient},'.',''),'0'))"
    effective=f'greatest(0,{fraction}-{exponent}-({trailing}))'
    limit=places if places is not None else 0
    return f"""histogram(case when {c}='' then -1 when not regexp_full_match({c},'{NUMBER}') then -2
      else 16*({fraction}-{exponent}+1000)
        +if(starts_with({c},'-'),1,0)+if({scientific},2,0)
        +case when regexp_full_match({c},'{ZERO}') then 4 when {effective}>{limit} then 12
              when {effective}>0 then 8 else 0 end end)"""

def map_stats(f,n,row):
    a=Counter({key:0 for key in FLAGS})
    scales=Counter()
    if f['kind']=='number':
        hist=next(row)
        check(sum(hist.values())==n,'null cell or counter')
        for key,count in hist.items():
            if key<0:
                a['blank' if key==-1 else 'bad']+=count
                continue
            scales[str(key//16-1000)]+=count
            if key&1 and key&12!=4:a['negative']+=count
            if key&2:a['scientific']+=count
            if key&12==4:a['zeros']+=count
            if key&8:a['nonintegral']+=count
            if key&12==12 and f['places'] is not None:a['above_declared']+=count
        check(n==sum(scales.values())+a['bad']+a['blank'],'field total')
    else:
        a['blank']=next(row)
        if f['kind']!='text':a['bad']=next(row)
    return dict(**a,scale=dict(scales))

def measure(db,fields,n):
    results={}
    for start in range(0,len(fields),12):
        batch=fields[start:start+12]
        sql=','.join(expr(f['name'],f['kind'],f['places']) for f in batch)
        row=iter(db.sql('select '+sql+' from cells').fetchall()[0])
        for f in batch:
            results[f['name']]=map_stats(f,n,row)
        check(list(row)==[],'extra fields')
    return results

def controls(db):
    cases=['','123','12.00','-1','-0.0','1.234','1e-6','-1.25E+3','1.10e-1','+0.1','0.05','10e-1','1.','-.01','0E-04',
           '100000000000000000000000000000000003.0','NaN',' 1','0x2','1e1234','--2']
    db.execute('create temp table cells(x varchar)')
    db.executemany('insert into cells values(?)',[(v,) for v in cases])
    ref=measure(db,[dict(name='x',kind='number',places=1)],len(cases))['x']
    nums=[Decimal(x) for x in cases[1:-5]]
    check(ref['scale']==dict(Counter(str(-x.as_tuple().exponent) for x in nums)) and
          ref['negative']==sum(x<0 for x in nums) and ref['zeros']==sum(x==0 for x in nums)
          and ref['nonintegral']==sum(x!=x.to_integral_value() for x in nums) and
          ref['above_declared']==sum(x!=x.to_integral_value() and x*10!=(x*10).to_integral_value() for x in nums)
          and ref['blank']==1 and ref['bad']==5 and ref['scientific']==5,'decimal controls '+str(ref))
    db.execute('drop table cells')

def parts(db,t,cfg,binding,trial):
    files=checked_manifest(t,cfg['inputs'])
    fields=cfg['typed'][t]
    folder=OUT/t
    folder.mkdir(exist_ok=True)
    keys=sorted(files)
    selected=keys if not trial else sorted({keys[0],keys[-1]})
    refs={}
    count=0
    for s in selected:
        file=Path(s)
        name=file.parent.name if len(files)>1 else 'ALL'
        target=folder/(name+'.json')
        if not target.exists():
            guard(folder,2<<30)
            rel=db.read_parquet(s,hive_partitioning=False)
            check(rel.columns==[f['name'] for f in fields] and all(str(t)=='VARCHAR' for t in rel.types),'text input')
            rel.create_view('cells',replace=True)
            n=db.sql('select count(*) from cells').fetchall()[0][0]
            stats=measure(db,fields,n)
            check(sha(file)==files[s] and sha(SCRIPT)==cfg['program'],'drift')
            save_new(target,dict(binding=binding,source=s,digest=files[s],rows=n,stats=stats))
        a=read(target)
        check(a['source']==s and a['digest']==files[s] and a['binding']==binding and
          list(a['stats'])==[f['name'] for f in fields],'precision checkpoint')
        refs[target.name]=sha(target)
        count+=a['rows']
        if len(refs)%10==0:print(t,len(refs),len(selected),count,flush=True)
    print(t,len(refs),count,'pilot' if trial else 'scan',flush=True)
    if not trial:
        check(count==cfg['inputs'][t]['rows'],'population')
        return save_new(folder/'全表.json',dict(binding=binding,parts=refs,rows=count,fields=len(fields)))

def run(tables,trial):
    cfg,binding=setup()
    check(set(tables)<=set(cfg['inputs']),'unknown')
    with connect() as db:
        controls(db)
        order=tables or sorted(cfg['typed'],key=lambda t:cfg['inputs'][t]['rows']*len(cfg['typed'][t]))
        refs={t:parts(db,t,cfg,binding,trial) for t in order}
    if not tables and not trial:
        print(save_new(OUT/'全字段.json',dict(binding=binding,parts=refs,eligible=False)))

if __name__=='__main__':
    with external_output_lock(M/'精度核查.lock'):
        run([a for a in sys.argv[1:] if a!='--trial'],'--trial' in sys.argv)
