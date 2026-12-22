"""Trace the historical monthly input rows back to original CSV positions, without evaluating any factor."""
from pathlib import Path
from collections import Counter
import csv,io,zipfile
from center import guard,sha,check,read,external_output_lock,M,V
from governance import PLAN,RULE,WORK
from evidence import save_new
from gp_lineage import gp,lib
from fiscal_amounts import LK
from symbol_sources import archives
from filing_case_basis import CASES,SCOPE,POLICY as BASE
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'财报旧试算原包行号'/sha(SCRIPT)[:16]
REPORT=OUT/'双版原行.json'
IDX=lib/'公共输入/财报/毛利资产-v1/版本索引.json'
REF=LK/'依据.json'
POLICY=dict(BASE,目标='从两版原始财报CSV及旧试算事实表重建全量输入位置，不运行因子。逐行核对受查字段的原始值和版本差异。',
 范围='全部原始记录均扫描。旧试算事实表327788行按原始行号及四键核对，期末异常391个键含7t重点65个键直接定位全部源列。',
 判断规则='原包四键严格相等才比较，标识与币种另验。旧试算序号仅指绑定的清洗分区物理位置，原始CSV另按不含表头从零起算，两者按四键和字段回查。三份物理文件按摘要区分两版，相同内容不重复计作证据。',
 失败恢复='每个原包读至CRC校验完毕才登记。完整回执重新核验后复用，失败仅重做未通过的版本。输入变化不覆盖旧证据。',
 独立验收='对照既有证券和版本回执，按实际归档分支回放逐月引用。存在数值差异和实际影响分开处理，未核验历史身份及到达时间不授权使用。')
def key(x):return tuple(x[c] for c in ('ticker','dimension','date','reportperiod'))
def inputs():
    meta=read(REF);basis=read(IDX);src=IDX.with_name('输入.json');inputs=read(src)
    check(sha(CASES)=='eb6067b254123f2aae5ae264588a75f1b8bf3e911fa4cb2832776019262a97ce'
       and sha(SCOPE)=='76a4575ce51a80578f25d7451bf60afdb3a3cfa2f7b97872c0ab237571248859'
       and sha(REF)=='b5085f2e262770d4e5655652a0e566540ab5bb77d16c384f07f2f80527893987','版本')
    pins=read(gp/'输入.json')['pins']
    check(pins[str(IDX)]==sha(IDX) and basis['inputs']==sha(src) and meta['fact']==basis['pins']['财报版本'],'引用')
    check(all(sha(Path(k))==h for k,h in {**pins,**inputs['files'],**meta['months']}.items())
          and sha(Path(meta['fact']['path']))==meta['fact']['sha256'],'冻结件')
    packages=archives('fundamentals')
    check(all(sha(Path(r['path']))==r['digest'] for r in packages.values()) and
        packages['additional']['digest']==packages['snapshot']['digest']==meta['source']['sha256']!=packages['base']['digest'],'财报版本')
    fields=read(SCOPE)['fields']
    focus=sorted({key(fields[int(i)]) for v in read(CASES)['cases'].values() for i in v['fields']})
    wanted=sorted(set(map(key,fields)))
    check(len(focus)==65 and len(wanted)==391,'覆盖')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,tracked=sha(CASES),scope=sha(SCOPE),
        ref=sha(REF),formula=sha(gp/'输入.json'),inputs=sha(src),files=packages,columns=inputs['columns'],fact=meta['fact'],
        sizes={'base':inputs['source_rows'],'snapshot':meta['source']['rows']},targets=[list(k) for k in wanted],
        priority=[list(k) for k in focus],eligible=False)
def scan(name,cfg,legacy):
    p=OUT/(name+'.json')
    src=cfg['files'][name]
    if p.exists():
        v=read(p)
        check(v['binding']==sha(OUT/'范围.json') and v['digest']==src['digest'] and v['rows']==cfg['sizes'][name],'复用')
        return v
    selected={tuple(k):i for i,k in enumerate(cfg['targets'])}
    ids={};changed={};matched=set();diff=Counter();mapped={}
    with zipfile.ZipFile(src['path']) as z,z.open('fundamentals.csv') as f:
        check(z.namelist()==['fundamentals.csv'],'包成员')
        stream=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        header=next(stream)
        check(len(header)==len(set(header))==112 and header[:5]==['ticker','dimension','calendardate','date','reportperiod'],'原始列')
        positions=[header.index(c) for c in cfg['columns']]
        for n,line in enumerate(stream):
            if len(line)!=len(header):raise ValueError('字段数 '+str(n))
            k=line[0],line[1],line[3],line[4]
            if k in selected:
                i=str(selected[k])
                check(i not in ids,'重复原始键')
                ids[i]=dict(ordinal=n,fields=dict(zip(header,line)))
            if k not in legacy:continue
            oid,cols=legacy[k]
            check(oid not in matched,'旧引用键重复')
            matched.add(oid)
            delta={field:[v,line[j]] for field,j,v in zip(cfg['columns'],positions,cols) if (v or '')!=line[j]}
            if name=='base':
                check(not delta,'原包值不符 '+str((oid,n,k,delta)))
            mapped[str(oid)]=n
            if name!='base' and delta:
                diff.update(delta.keys())
                if set(delta)-{'lastupdated'}:changed[str(oid)]=[n,delta]
    check(n+1==cfg['sizes'][name] and sha(Path(src['path']))==src['digest'],'原始记录和哈希')
    missing=sorted({x[0] for x in legacy.values()}-matched)
    check(name!='base' or not missing,'旧版遗漏')
    check(name!='snapshot' or len(ids)==391,'快照未找到')
    v=dict(binding=sha(OUT/'范围.json'),digest=src['digest'],rows=n+1,matched=len(matched),diff=dict(diff),
        raw_positions=mapped,absent=missing,actual_changes=changed,located=ids,eligible=False)
    print(name,save_new(p,v),len(ids),len(matched),len(missing),dict(diff),flush=True)
    return v
def run():
    guard(OUT,4<<30)
    cfg=inputs()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'范围.json',cfg)
    legacy={}
    with connect() as db:
        source=next(k for k in read(IDX.with_name('输入.json'))['files'] if k.endswith('fundamentals.parquet'))
        fields=','.join('a.'+k for k in cfg['columns'])
        old_fields=','.join('b.'+k for k in cfg['columns'])
        comp=db.execute(f"""select count(*),countif(({fields}) is distinct from ({old_fields}))
            from read_parquet(?) a join read_parquet(?,file_row_number=true) b on a.ordinal=b.file_row_number""",
            [cfg['fact']['path'],source]).fetchone()
        check(comp==(327788,0),'旧清洗位置或数值 '+str(comp))
        cur=db.execute("select ordinal,"+','.join(cfg['columns'])+" from read_parquet(?)",[cfg['fact']['path']])
        while batch:=cur.fetchmany(8000):
            for n,*cols in batch:legacy[(cols[0],cols[1],cols[3],cols[4])]=(n,cols)
    check(len(legacy)==327788,'旧键')
    old=scan('base',cfg,legacy);new=scan('snapshot',cfg,legacy)
    mapping={tuple(k):str(i) for i,k in enumerate(cfg['targets'])}
    for x in read(SCOPE)['fields']:
        f=new['located'][mapping[key(x)]]['fields']
        check(key(f)==key(x) and f[x['field']]==x['original'],'原始值')
    overlap={}
    for k,i in mapping.items():
        a=old['located'].get(i);b=new['located'][i]
        if a:check(key(a['fields'])==k,'旧原件')
        overlap[i]=dict(legacy=legacy[k][0] if k in legacy else None,base=a['ordinal'] if a else None,snapshot=b['ordinal'],
           changes=sorted(n for n,v in b['fields'].items() if a and v!=a['fields'][n]),focus=list(k) in cfg['priority'])
    result=dict(clean_rows=comp[0],different_raw_position=sum(int(k)!=n for k,n in old['raw_positions'].items()),
       program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,binding=binding,base=sha(OUT/'base.json'),
       current=sha(OUT/'snapshot.json'),keys=overlap,eligible=False,corrected=0)
    print(save_new(REPORT,result),Counter((v['focus'],v['legacy'] is not None,v['base'] is not None) for v in overlap.values()),flush=True)
    check(result==read(REPORT),'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
