"""Bind complete 13F manager cohorts to version chains, exact totals and unresolved differences."""
import sys,re,hashlib
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_direct import DAY,OUT as DIRECT,raw_path
from form13_positions import source,OUT as POS,digest
from form13_overlaps import OUT as MULTI,POLICY as BASE
from form13_match import verify_master
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'机构持仓版本重建'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='按管理人和报告季度列出原始、完整重报和增报的证据链，定位金额、日期、重复和版次影响。',
    范围='6b.1 一批已收齐全部目标申报的管理人，含无供应商引用者。季度、未收、通知和未映射者分开。',
    业务边界='只描述冻结的 SEC 可见版本。首次实际可用时刻、保密部分、合报、完整义务和供应商采集版本另查。',
    输入='SEC 头及附件、同批逐件和并存差异回执、本人原申报和修订序号，管理人主档与供应商持仓。',
    判断规则='唯一原报先到，序号从一递增，无时点倒挂、同秒、重复基准或申报类型冲突才形成候选链。完整重报取代此前版本，NEW HOLDINGS 追加。冲突不选版。',
    核验依据='https://www.sec.gov/rules-regulations/staff-guidance/frequently-asked-questions-about-form-13f',
    容差='申报行及金额零容差。仅在行数相符时，另判同一底数分别按美元取最近值的必要界限 2×差额绝对值≤行数+1。边界单列。不据此判对。',
    输出='每份申报的差额、时点、附件指纹、版次证据，按管理人和申报版本定位相关供应商原键。附件相同不合并。',
    异常分类='行数不符，金额未合、取整内、边界、界外，早登晚收，修订链不明，保密、合报或表头缺证，跨主体同附件。',
    修复方法='回查提交者、原始接收和修订文件，逐版双向比较，按上下游影响补证。',
    修复边界='不按差额、倍数、最新登记日或同名主体推测正确值，原件及已有冲突记录保留。',
    关联影响='Q14、Q16、Q19、Q21、Q22 及两向汇总。供应商行数为关联范围，并非错误数。',
    独立验收='逐键回查原始金额和表头，采用独立的从后往前选版、半单位区间和供应商压缩包核对。反例含多基准、漏序、同秒、倒挂、增报及完整重报。',
    失败恢复='原批次只读。新增原件使用新批号，重验完整主体。内容变化保留旧版，不拼接不同批次。',
    完成条件='所有管理人、申报、附件行与来源、重叠、版次和影响行数对账。未获外部依据不进入正式使用。')
def difference(n,count,delta):
    if n!=count:return 'COUNT_AND_VALUE' if delta else 'COUNT_ONLY'
    if not delta:return 'EQUAL'
    t=2*abs(delta)-n-1
    return 'OUTSIDE' if t>0 else 'BOUNDARY' if t==0 else 'INSIDE'
def rebuild(batch):
    xs=sorted(batch,key=lambda x:(x['stamp'],x['id']))
    reasons=set()
    if sum(x['form']=='13F-HR' for x in xs)!=1:reasons.add('BASE_COUNT')
    if xs[0]['form']!='13F-HR':reasons.add('ORDER')
    if len(set(x['stamp'] for x in xs))!=len(xs):reasons.add('TIME_TIE')
    steps=[]
    alive=[]
    for i,x in enumerate(xs):
        if 'DATE' in x['flags']:reasons.add('EARLY_DATED')
        if x['form']=='13F-HR':
            if x['type'] or x['amend']=='Y' or x['no'] is not None:reasons.add('BASE_ATTRIBUTES')
            alive=[x['id']]
        else:
            if x['form']!='13F-HR/A' or x['amend']!='Y' or x['type'] not in ('RESTATEMENT','NEW HOLDINGS'):reasons.add('AMEND_ATTRIBUTES')
            if x['no']!=i:reasons.add('ORDER')
            if x['type']=='NEW HOLDINGS':alive.append(x['id'])
            else:alive=[x['id']]
        steps.append(dict(accepted=x['stamp'],filing=x['id'],candidate=list(alive)))
    if reasons:
        for s in steps:s['candidate']=[]
        alive=[]
    return dict(issues=sorted(reasons),history=steps,live=alive)
def tests():
    def item(i,kind=''):
        return dict(id=str(i),type=kind,stamp=str(i),flags=[],form='13F-HR/A' if kind else '13F-HR',no=i if kind else None,amend='Y' if kind else 'N')
    a=item(0);b=item(1,'NEW HOLDINGS');c=item(2,'RESTATEMENT');d=item(3,'NEW HOLDINGS')
    check(rebuild([d,b,c,a])['live']==['2','3'] and rebuild([b,a])['live']==['0','1'],'正例')
    for x in [[b],[a,c],[a,item(1)],[a,dict(b,stamp='0')],[a,dict(b,flags=['DATE'])],[dict(a,type='NEW HOLDINGS')],[a,dict(b,amend='N')]]:
        check(rebuild(x)['issues'] and not any(s['candidate'] for s in rebuild(x)['history']),'反例')
    check([difference(3,n,x) for n,x in [(3,0),(3,-1),(3,2),(3,-3),(4,0),(4,1)]]==['EQUAL','INSIDE','BOUNDARY','OUTSIDE','COUNT_ONLY','COUNT_AND_VALUE'],'界限')
    return 15
def inputs(tag):
    check(re.fullmatch('[0-9a-f]{16}',tag),'批次')
    path=MULTI/('复核-'+tag+'.json')
    ref=read(path)
    base=POS/('原件回查-'+tag+'.json')
    rpt=read(base)
    cfg=POS/'规则与范围.json'
    mf=DIRECT/'申报目标.json'
    check(ref['program']==sha(SCRIPT.with_name('form13_overlaps.py')) and ref['source']==str(base) and ref['digest']==sha(base)
        and ref['version']==RULE and ref['plan']==sha(PLAN) and ref['snapshot']==V and ref['quarter']==DAY==rpt['quarter']
        and digest(rpt['parts'])[:16]==tag and rpt['binding']==sha(cfg) and read(cfg)['manifest']==sha(mf),'来源')
    jobs={j['accession']:j for j in read(mf)['tasks'] if j['owners']==1}
    files=defaultdict(list)
    bound={}
    managers=set()
    for folder,h in rpt['parts'].items():
        check(re.fullmatch('批-[a-f0-9]{16}',folder),'范围')
        p=POS/folder/'回读.json'
        part=read(p)
        check(sha(p)==h and not (bound.keys() & part['sources'].keys()) and not managers.intersection(part['managers']),'重复')
        bound.update(part['sources'])
        managers.update(part['managers'])
        for n,v in part['files'].items():
            f=p.parent/n
            check(sha(f)==v,'文件')
            files[n].append(str(f))
    check({a for a,j in jobs.items() if j['cik'] in managers}==set(bound)==set(ref['records']) and len(managers)==rpt['processed'],'全组')
    return ref,rpt,jobs,bound,files,dict(version=RULE,plan=sha(PLAN),snapshot=V,quarter=DAY,script=sha(SCRIPT),policy=POLICY,cohort=tag,
        original=sha(mf),parts=sha(base),check=sha(path),controls=tests())
def facts(j,row,h,manifest):
    receipt=source(j)
    check(sha(receipt)==h==row['receipt'],'回执')
    obj=read(receipt)
    r=obj['result']
    p=raw_path(j)
    b=p.read_bytes()
    check(obj['job']==j and obj['manifest']==manifest and hashlib.sha256(b).hexdigest()==r['raw'] and
          sha(p.with_suffix('.txt.json'))==r['metadata'] and not re.search(br'<!ENTITY|<!DOCTYPE',b,re.I),'文件')
    _,cover,body=b.split(b'<XML>')
    doc=ET.fromstring(cover.split(b'</XML>')[0].strip())
    def field(key):
        hits=doc.findall('.//{*}'+key)
        check(len(hits)<=1,key)
        return (hits[0].text or '').strip() if hits else ''
    def boolean(key):
        return {'1':'Y','true':'Y','0':'N','false':'N','':''}[field(key).lower()]
    f=r['facts']
    n=f['actual_rows'];delta=f['actual_value']-f['stated_value']
    check(n==row['lines'] and delta==row['value_delta'] and n-f['stated_rows']==row['lines_delta'] and
          f['usd_factor']==1 and field('amendmentType')==f['amendment'],'金额复核')
    stamp=datetime.fromisoformat(j['stamp'])
    check(stamp.utcoffset().total_seconds()==0,'时间')
    return dict(id=j['accession'],cik=j['cik'],filed=j['filed'],stamp=stamp.isoformat(),form=j['form'],no=int(field('amendmentNo')) if field('amendmentNo') else None,
        type=f['amendment'],amend=boolean('isAmendment'),confidential=boolean('isConfidentialOmitted'),report=field('reportType'),
        flags=row['flags'],count=n,declared=f['stated_rows'],value=f['actual_value'],declared_value=f['stated_value'],delta=delta,
        category=difference(n,f['stated_rows'],delta),attachment=hashlib.sha256(body.split(b'</XML>')[0].strip()).hexdigest(),source=h,eligible=False)
def run(tag):
    guard(OUT,4<<30)
    ref,rpt,jobs,bound,files,cfg=inputs(tag)
    rows={};matches=defaultdict(list);bucket=defaultdict(list)
    for acc,h in sorted(bound.items()):
        x=rows[acc]=facts(jobs[acc],ref['records'][acc],h,cfg['original'])
        matches[x['attachment']].append(acc)
        bucket[x['cik']].append(x)
    dup={k:v for k,v in matches.items() if len(v)>1}
    repeated={a for group in dup.values() if len({rows[t]['cik'] for t in group})>1 for a in group}
    with connect() as db:
        cfg['master']=verify_master(db)
        db.read_parquet(files['逐键.parquet']).create_view('observed')
        vendor={c:dict(id=i,count=n) for c,i,n in db.execute('''select cik,investorid,count(*) from observed
              left join managers using(investorid) where securitytype is not null group by 1,2''').fetchall()}
        check(None not in vendor and set(vendor)<=set(bucket) and sum(x['count'] for x in vendor.values())==rpt['counts']['vendor'],'管理人')
    chains={}
    for cik,xs in sorted(bucket.items()):
        chain=rebuild(xs)
        active=[rows[a] for a in chain['live']]
        risks=[]
        if any(x['flags'] for x in xs):risks.append('ANY_FLAG')
        if any(x['flags'] for x in active):risks.append('CURRENT_FLAG')
        if any(x['id'] in repeated for x in xs):risks.append('OTHER_CIK_XML')
        if chain['issues']:risks.append('VERSION')
        if any(x['confidential']!='N' or x['report']!='13F HOLDINGS REPORT' for x in active):risks.append('CONTEXT')
        chains[cik]=dict(**chain,vendor=vendor.get(cik),risks=risks,eligible=False)
    def total(risk):
        chosen=[z for z in chains.values() if risk in z['risks']]
        return dict(managers=len(chosen),vendor_keys=sum(z['vendor']['count'] for z in chosen if z['vendor']))
    stats=dict(filings=len(rows),managers=len(chains),vendor=rpt['counts']['vendor'],absent_vendor=len(chains)-len(vendor),
        records=sum(x['count'] for x in rows.values()),freq=Counter(x['category'] for x in rows.values()),
        versions=Counter(x['type'] or 'BASE' for x in rows.values()),issues=Counter(a for c in chains.values() for a in c['issues']),
        unselected=sum(not x['live'] for x in chains.values()),risks={k:total(k) for k in ['ANY_FLAG','CURRENT_FLAG','OTHER_CIK_XML','VERSION','CONTEXT']},
        duplicated=len(dup),cross_manager_filings=len(repeated),eligible=False)
    check(stats['records']==ref['summary']['lines'] and sum(bool(x['flags']) for x in rows.values())==ref['summary']['flagged'],'总计')
    target=OUT/tag
    target.mkdir(parents=True,exist_ok=True)
    refs={n:save_new(target/n,v) for n,v in [('范围.json',cfg),('申报.json',rows),('版本.json',chains),('附件重用.json',dup)]}
    f=target/'影响.json'
    print(f,save_new(f,dict(refs=refs,stats=stats,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'持仓版本核算.lock'):run(*sys.argv[1:])
