"""Reconcile complete manager cohorts with the original 13F XML when a bulk package is absent."""
from collections import Counter,defaultdict
import csv
from datetime import date,datetime
import hashlib
import json
from pathlib import Path
import re
import tempfile
from xml.etree import ElementTree as ET
from zoneinfo import ZoneInfo

from center import M,V,guard,check,read,sha,external_output_lock
from evidence import acquisition,save_new
from form13_direct import OUT as DIRECT,DAY,raw_path
from form13_availability import OUT as TIMES
from form13_match import OUT as PRIOR,verify_master,prepare,compare
from governance import WORK,PLAN,RULE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓原件逐键'/sha(SCRIPT)[:16]
POLICY={
'目标':'核对缺季度发布包时，逐份原始 13F 与供应商持仓是否具有对应键及相符的显示精度。',
'范围':'冻结申报号和管理人范围，按实际报告日绑定 D010、D002 及申报索引。按已具备全部 HR 的管理人增量核验。',
'业务边界':'通知不作零持仓，缺件和跨主体均不填补。只具备一份原件不证明历史没有其他修订或合报。',
'输入':'原件完整文本与接收头、原件校验及定位回执、主档、报告期持仓和申报范围。',
'输出':'按管理人互斥分组。申报号、原始行序、日期、接收时刻、金额、数量、登记分类及双向差异。',
'判断规则':'同一 CIK 所有目标申报均到齐再对照。仅按日期、管理人和校验标识候选匹配。不以金额、数量选股权类或删除未匹配行。',
'核验依据':'原始申报与 SEC 提取同源。按原件份额与面值、认购认沽、原类别分开，供应商主档仅为候选。',
'容差':'文件与原始整数、时间到秒要求完全一致。金额半个显示单位 50000 美元，数量 50 个原单位。边界单列，匹配不授予资格。',
'异常分类':'缺件、非唯一证券、报告修订、通知、保密、其他管理人、金额或数量越界、未明类别和冲突均保留。',
'修复方法':'追查历史 CIK 及证券关系、其他管理人、原始单位、表头与附件，复核后另行按字段更正。',
'修复边界':'不以当前标识断定历史归属，不合并股权类别，不放大千倍，不以估算时刻替代数据到达。',
'关联影响':'Q03、Q14、Q16、Q19、Q21、Q22，D011 及 D012 比例与持仓数受影响。',
'独立验收':'独立提取原 XML，复算逐申报合计，按行号重放，逐键检查双侧差额与重数，重跑校验原件哈希。',
'失败恢复':'批次原子落盘。仅复用已绑定同一组管理人、原件与程序的批次。若单件漂移，停止并保留所有先前依据。',
'完成条件':'待处理和缺件明确计数，完整覆盖后仍需独立身份、时点、类别和单位证据。未发布且不更正。',
'持续维护':'若新增批量包、报告修订、时间或标识变化，另行冻结范围并回归全部关联分区。'}

def digest(data):
    return hashlib.sha256(json.dumps(data,sort_keys=True).encode()).hexdigest()

def val(element,tag,required=False):
    nodes=element.findall('.//{*}'+tag)
    check(len(nodes)<=1 and (not required or len(nodes)==1),'XML field '+tag)
    return (nodes[0].text or '').strip() if nodes else ''

def source(row):
    key=row['cik']+'-'+row['accession']
    return DIRECT/'逐件'/(key+'.json')

def verify_file(row,manifest):
    ref=source(row)
    record=read(ref)
    payload=record['result']
    path=raw_path(row)
    meta=path.with_suffix('.txt.json')
    check(record['job']==row and record['manifest']==manifest and sha(meta)==payload['metadata']
          and read(meta)['sha256']==payload['raw']==sha(path),'raw binding '+row['accession'])
    return payload

def extract(row,payload,writer):
    data=raw_path(row).read_bytes()
    check(hashlib.sha256(data).hexdigest()==payload['raw'] and not re.search(br'<!ENTITY|<!DOCTYPE',data,re.I),'document')
    docs={}
    for item in data.split(b'<DOCUMENT>')[1:]:
        part=item.split(b'</DOCUMENT>',1)[0]
        kind=re.search(br'(?m)^<TYPE>([^\r\n]+)',part)[1].strip().decode('ascii')
        if kind in (row['form'],'INFORMATION TABLE'):
            check(kind not in docs,'duplicate document type')
            docs[kind]=ET.fromstring(part.split(b'<XML>',1)[1].split(b'</XML>',1)[0].strip())
    head=docs[row['form']]
    info=docs['INFORMATION TABLE']
    acc=row['accession']
    facts=payload['facts']
    local=datetime.fromisoformat(row['stamp']).astimezone(ZoneInfo('America/New_York'))
    check(facts['accession']==acc and facts['cik']==row['cik'] and facts['usd_factor']==1 and
          facts['accepted_raw']==local.strftime('%Y%m%d%H%M%S') and facts['filed']==row['filed'].replace('-','')
          and facts['period']==DAY.replace('-','') and facts['form']==row['form'],'header drift')
    totals=[0,0,0]
    for nr,entry in enumerate(info,1):
        check(entry.tag.split('}')[-1]=='infoTable','unexpected XML line')
        fields={node.tag.split('}')[-1]:(node.text or '').strip() for node in entry.iter() if not len(node)}
        money=fields['value']
        units=fields['sshPrnamt']
        check(re.fullmatch('[0-9]+',money) and re.fullmatch('[0-9]+',units),'amount format')
        totals[0]+=1
        totals[1]+=int(money)
        totals[2]+=int(units)
        writer.writerow([acc,nr,fields['cusip'],fields.get('titleOfClass',''),money,units,
                        fields['sshPrnamtType'],fields.get('putCall',''),fields.get('otherManager',''),
                        fields.get('investmentDiscretion','')])
    check(totals==[facts[k] for k in ('actual_rows','actual_value','actual_qty')],'original totals')
    check(int(val(head,'tableEntryTotal',True))==facts['stated_rows'] and int(val(head,'tableValueTotal',True))==facts['stated_value'],'declared')
    confidential=val(head,'isConfidentialOmitted').lower()
    amended=val(head,'isAmendment').lower()
    check(confidential in ('true','false','1','0','') and amended in ('true','false','1','0',''),'flags')
    return [acc,row['cik'],row['form'],DAY,DAY,row['filed'],row['stamp'],1,payload['status'],
            val(head,'reportType'),('Y' if confidential in ('true','1') else 'N' if confidential else ''),
            ('Y' if amended in ('true','1') else 'N' if amended else ''),facts['amendment'],*totals]

def build(folder,rows,manifest,inputs):
    linefile=folder/'source.csv'
    names='accession_number ordinal cusip titleofclass value sshprnamt sshprnamttype putcall othermanager discretion'.split()
    columns='accession_number cik submissiontype report_day cover_day filed accepted_utc usd_factor sum_check reporttype isconfidentialomitted isamendment amendmenttype positions raw_value raw_units'.split()
    headers=[]
    with linefile.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(names)
        for row in rows:
            info=verify_file(row,manifest)
            headers.append(extract(row,info,writer))
    with connect() as db:
        check(verify_master(db)==inputs['identity'],'identity changed')
        schema=','.join("'"+c+"':'VARCHAR'" for c in names)
        db.execute("""copy (select * from read_csv(?,header=true,delim=',',quote='"',escape='"',
                nullstr='__NO_NULL_712__',strict_mode=true,auto_detect=false,columns={"""+schema+
                """})) to ? (format parquet,compression zstd)""",[str(linefile),str(folder/'INFOTABLE.parquet')])
        types=dict(report_day='date',cover_day='date',filed='date',usd_factor='int',positions='bigint',raw_value='decimal(38,0)',raw_units='decimal(38,0)')
        db.execute('create temp table heading ('+','.join(c+' '+types.get(c,'varchar') for c in columns)+')')
        db.executemany('insert into heading values ('+','.join('?' for _ in columns)+')',headers)
        db.execute('copy heading to ? (format parquet,compression zstd)',[str(folder/'报告.parquet')])
        db.read_parquet(inputs['files'],hive_partitioning=False).create_view('detail')
        db.execute("""create temp view holdings as select h.* from detail h semi join
             (select distinct m.investorid from managers m join heading using(cik)) using(investorid)""")
        prepare(db,folder,date.fromisoformat(DAY))
        evidence=compare(db,folder)
        check(evidence['source']==sum(h[-3] for h in headers),'XML population')
        check(not db.execute("""with rec as (select accession_number,count(*) n,count(distinct ordinal) ids,
               min(ordinal::int) lo,max(ordinal::int) hi,sum(value::decimal(38,0)) cash,sum(sshprnamt::decimal(38,0)) qty
               from info group by 1) select 1 from reports full join rec using(accession_number)
               where n is distinct from positions or n<>ids or n<>hi or lo<>1 or cash<>raw_value or qty<>raw_units limit 1""").fetchall(),'position conservation')
        check(not db.execute("""select 1 from output where securitytype is not null and accession_number is not null and
            (vendor_groups<>1 or source_groups<>1 or cash_delta is distinct from sec_cash-vendor_cash
             or unit_delta is distinct from sec_units-vendor_units) limit 1""").fetchall(),'delta')
        timefile=TIMES/'时点/timelines.parquet'
        db.read_parquet(str(timefile),hive_partitioning=False).create_view('times')
        db.execute("""create temp view qualified as select o.*,t.availability,
             case when o.securitytype is null then 'EXTRA_SOURCE'
               when t.availability is distinct from 'SINGLE_BASE' then 'REVIEW_SCOPE'
               when o.diagnostic in ('WITHIN_DISPLAY','ON_EDGE') and
                  (r.isconfidentialomitted<>'N' or r.reporttype<>'13F HOLDINGS REPORT') then 'REVIEW_CONTEXT'
               else o.diagnostic end as disposition
             from output o left join (select * from times where date='"""+DAY+"""') t using(investorid)
             left join reports r using(accession_number)""")
        status=dict(db.execute('select disposition,count(*) from qualified where securitytype is not null group by 1').fetchall())
        check(sum(status.values())==evidence['vendor'],'time join')
        missing=db.execute("""select count(*) from (select distinct cik from heading) h
             anti join times t on h.cik=t.cik and t.date=?""",[DAY]).fetchone()[0]
        check(not db.execute("""select 1 from (select investorid,count(*) n from output where securitytype is not null group by 1) v
              left join times t on v.investorid=t.investorid and t.date=? where n is distinct from positions limit 1""",[DAY]).fetchall(),'time counts')
        db.execute("""copy (select investorid,ticker,securitytype,disposition,availability from qualified
                where securitytype is not null and disposition<>diagnostic)
                to ? (format parquet,compression zstd)""",[str(folder/'时点例外.parquet')])
        evidence.update(disposition=status,missing_vendor_managers=missing)
    linefile.unlink()
    return evidence

def run():
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    scope=DIRECT/'申报目标.json'
    tasks=read(scope)
    manifest=sha(scope)
    check(tasks['version']==RULE and tasks['plan']==sha(PLAN) and tasks['snapshot']==V and
          tasks['quarter']==DAY and tasks['timing']==sha(TIMES/'规则与范围.json'),'scope')
    check(sha(TIMES/'时点/timelines.parquet')==read(TIMES/'时点/回读.json')['files']['timelines.parquet'] and
          sha(TIMES/'时点/回读.json')==read(TIMES/'接收日期核对.json')['files'],'time receipt')
    ref=read(PRIOR/'规则与范围.json')
    proof=acquisition()['tables']
    check(proof['holdings']==ref['source'] and ref['schedule'][DAY]['rows']==tasks['positions']
          and ref['program']==sha(SCRIPT.with_name('form13_match.py')),'source')
    files=checked_manifest('holdings',proof)
    selected=[k for k in files if 'year='+DAY[:4]+'/' in k]
    cfg=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),rule=POLICY,identity=ref['identity'],
        quarter=DAY,files=selected,manifest=manifest,times=sha(TIMES/'接收日期核对.json'),matching=sha(PRIOR/'规则与范围.json'))
    rule=save_new(OUT/'规则与范围.json',cfg)
    by_manager=defaultdict(list)
    for t in tasks['tasks']:
        by_manager[t['cik']].append(t)
    processed=set()
    parts={}
    total=Counter()
    status=Counter()
    def accept(folder):
        p=folder/'回读.json'
        doc=read(p)
        check(doc['binding']==rule and all(sha(folder/name)==h for name,h in doc['files'].items()),'cohort digest')
        for cik in doc['managers']:
            check(cik in by_manager and cik not in processed,'duplicate cohort')
            processed.add(cik)
            for t in by_manager[cik]:
                check(doc['sources'][t['accession']]==sha(source(t)),'source pointer')
                verify_file(t,manifest)
                total['filings']+=1
        for k in ['vendor','source','paired','missing_vendor_managers']:
            total[k]+=doc['stats'][k]
        status.update(doc['stats']['disposition'])
        parts[folder.name]=sha(p)
    for p in sorted(OUT.glob('批-*/回读.json')):
        accept(p.parent)
    ready=[c for c,v in by_manager.items() if c not in processed and all(source(t).is_file() and t['owners']==1 for t in v)]
    for i in range(0,len(ready),32):
        managers=ready[i:i+32]
        rows=[t for c in managers for t in by_manager[c]]
        refs={t['accession']:sha(source(t)) for t in rows}
        check(len(refs)==len(rows),'accession identity')
        final=OUT/('批-'+digest(refs)[:16])
        guard(final,6<<30)
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            folder=Path(tmp)
            stats=build(folder,rows,manifest,cfg)
            files={p.name:sha(p) for p in folder.glob('*.parquet')}
            check(cfg['program']==sha(SCRIPT) and files['逐键.parquet']==stats['sha256'],'changed')
            save_new(folder/'回读.json',dict(binding=rule,managers=managers,sources=refs,files=files,stats=stats))
            folder.rename(final)
        accept(final)
    check(total['vendor']==sum(status.values())<=tasks['positions'],'coverage')
    report=OUT/('原件回查-'+digest(parts)[:16]+'.json')
    doc=dict(binding=rule,parts=parts,counts=dict(total),disposition=dict(status),
      quarter=DAY,manager_scope=len(by_manager),processed=len(processed),filing_scope=len(tasks['tasks']),
      vendor_scope=tasks['positions'],vendor_left=tasks['positions']-total['vendor'],published=False,
      limits='逐键对照采用历史主档候选。必须叠加时点例外。未证明跨期关系、所有迟报与供应商当时可见，未更正。')
    print(report,save_new(report,doc),len(processed),dict(total),dict(status))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓原件逐键.lock'):
        run()
