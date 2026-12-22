"""Read every company in the archived SEC facts package, including filings absent from the old locator."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from concurrent.futures import ProcessPoolExecutor
import csv,hashlib,json,os,tempfile,zipfile,re
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import save_new
from filing_period_index import source,digest,FLOW
from filing_flow_scan import TAGS
from filing_amendment_usage import SCOPE as USAGE,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'全档公司事实三项'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'复核.json'
COLS=['cik','member_cik','ns','tag','unit','pos','start_day','end_day','acc','filed','form','raw_value','frame','fy','fp']
POLICY=dict(BASE,目标='从整包重新提取原始与修订报送中收入、成本、毛利标签，排除旧定位只挑部分申报的限制。独立于实际旧引用。',
 范围='整包所有成员和表单，包括非本次选用的币种、维度、时间和报送。仅含空对象的成员单列，不能从文件名补造主体。非空对象缺主体时另存文件名所示编号，cik 留空阻止误关联。保留既有十二个标签，每项按位置回溯。仅既定十个直接标签进入旧版覆盖增量对照。',
 判断规则='完整遍历标准标签，不提前删除重复或异值。公司事实与原件属于同源，不能独立证明准确，也不回填供应商到达时间。',
 输入='原始 ZIP、成员清单、既有三项标签表和历史引用清单。',输出='16 分区，逐成员校验和、数量及所有匹配位置。各版按完整身份与时间回查。',
 失败恢复='每分区临时输出与原始逐列双向核对成功后原子提交。中断只复用来源摘要、程序和输出一致的件。')
def freeze():
    check(sha(USAGE)=='ac8b600cd760b168a834f6ef5f0c43e58d89ffe46adc6dd7a1440d8417c7b00e'
        and digest(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','来源')
    with zipfile.ZipFile(source) as z:
        members={f.filename[3:13]:[f.file_size,f.CRC] for f in z.infolist() if re.fullmatch(r'CIK\d{10}\.json',f.filename)}
        check(len(members)==len(z.namelist())==20629 and len(FLOW)==12 and len({v for a in TAGS.values() for v in a}&set(FLOW))==10,'分母')
    return dict(policy=POLICY,program=sha(SCRIPT),usage=sha(USAGE),version=RULE,plan=sha(PLAN),snapshot=V,
         source=sha(source),members=members,tags=FLOW,base=TAGS,fields=COLS,eligible=False)
def part(arg):
    i,key,group=arg;guard(OUT,8<<30);dest=OUT/('%02d'%i)
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,zipfile.ZipFile(source) as z:
            stage=Path(tmp)/'data';stage.mkdir();f=Path(tmp)/'rows.csv';p=stage/'金额.parquet';details={};totals=Counter()
            with f.open('w',encoding='utf8',newline='') as out:
                w=csv.writer(out);w.writerow(COLS)
                for c in sorted(group):
                    blob=z.read('CIK'+c+'.json');record=json.loads(blob,parse_float=Decimal)
                    if record=={} and blob==b'{}':
                        details[c]=[hashlib.sha256(blob).hexdigest(),0,'EMPTY_OBJECT']
                        continue
                    declared='cik' in record
                    check((not declared or str(int(record['cik'])).zfill(10)==c) and len(blob)==group[c][0],'主体')
                    count=0
                    for ns,tags in record['facts'].items():
                        for tag in FLOW:
                            if tag not in tags:continue
                            for u,values in tags[tag]['units'].items():
                                for pos,v in enumerate(values):
                                    check(isinstance(v['val'],(int,Decimal)),'金额')
                                    w.writerow([c if declared else None,c,ns,tag,u,pos,v.get('start'),v.get('end'),v['accn'],v.get('filed'),v.get('form'),
                                          str(v['val']),v.get('frame'),v.get('fy'),v.get('fp')])
                                count+=len(values);totals[tag]+=len(values)
                    details[c]=[hashlib.sha256(blob).hexdigest(),count,'MISSING_CIK' if not declared else ('MATCHED' if count else ('NO_TAG' if record['facts'] else 'NO_FACTS'))]
            with connect() as db:
                q=db.execute
                q("create temp table raw as select * from read_csv(?,header=true,all_varchar=true)",[str(f)])
                q("copy raw to ? (format parquet, compression zstd)",[str(p)]).fetchall()
                db.read_parquet(str(p)).create_view('r')
                for a,b in [('raw','r'),('r','raw')]:
                    check(not q(f'from {a} except all from {b} limit 1').fetchall(),'完整回读')
                check(q('select count(*),count(distinct (member_cik,ns,tag,unit,pos)),countif(raw_value is null) from r').fetchall()
                    ==[(sum(totals.values()),sum(totals.values()),0)],'位置')
            save_new(stage/'逐件.json',dict(binding=key,details=details,counts=dict(totals),file=sha(p),eligible=False))
            os.rename(stage,dest)
    meta=dest/'逐件.json';data=read(meta);p=dest/'金额.parquet'
    check(sha(p)==data['file'] and data['binding']==key and data['details'].keys()==group.keys()
       and sum(v[1] for v in data['details'].values())==sum(data['counts'].values()),'分区')
    return dict(part=i,meta=sha(meta),file=data['file'],rows=sum(data['counts'].values()),n=len(group),nonempty=sum(v[1]>0 for v in data['details'].values()),states=dict(Counter(v[2] for v in data['details'].values())))
def run():
    guard(OUT,10<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze();key=save_new(SCOPE,cfg);print(key,flush=True)
    batches=[(i,key,{k:v for k,v in cfg['members'].items() if int(k)%16==i}) for i in range(16)]
    with ProcessPoolExecutor(max_workers=3) as pool:
        parts=[]
        for v in pool.map(part,batches):
            parts.append(v);print(v['part'],v['rows'],flush=True)
    totals={k:sum(r[k] for r in parts) for k in ('rows','n','nonempty')}
    totals['states']=dict(sum((Counter(r['states']) for r in parts),Counter()))
    check(totals['states']['EMPTY_OBJECT']==62 and totals['states']['MISSING_CIK']==8 and totals['n']==20629 and sha(source)==cfg['source'],'全档')
    result=dict(binding=key,parts=parts,totals=totals,eligible=False)
    print(save_new(REPORT,result),totals);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
