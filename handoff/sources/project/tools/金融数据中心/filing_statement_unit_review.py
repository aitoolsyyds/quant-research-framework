"""Test the three tag-supported unit conflicts against source archives, independent subtotals, and comparative reporting entities."""
from pathlib import Path
from collections import defaultdict
import csv,zipfile,re
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_unit_sources import FREEZE,REPORT,PROOF,TRACE,POLICY as BASE
from filing_statement_attachments import REPORT as DIRECTORY
from filing_case_sources import OUT as LEGACY
from filing_revision_replay import parse as parse_xml
from symbol_documents import parse
from filing_flow_statement import Reader
from filing_statement_positions_check import amounts
SCRIPT=Path(__file__)
PACKS=LEGACY/'范围.json'
OUT=WORK/'原始金额及会计主体复核'/sha(SCRIPT)[:16]
RESULT=OUT/'隔离更正.json'
POLICY=dict(BASE,判断规则='以原始报表明细、汇总、损益、同期间结构化值及管理层文字共同核对。两版供应商 ZIP 独立复现输入。最新比较列若对应反向并购后的不同会计主体，禁止映射或回填。',
 核验依据='保存原始行和日期、原件哈希及显示单位，推算仅作为反证，须与申报结构化标签和管理层文字相符。时点采用申报接收记录，实际首次可用未知。',
 修复方法='只为原始季度单字段提出隔离候选。拒绝其他版本、相邻主体和时点、字段、原值漂移及重复应用。其他金额及衍生值须另核，未写生产表。',
 独立验收='从两版 ZIP 解压直接比对，独立重读全部 7 个 SEC 文件及 3 个原始报表的损益明细。保留负例及会计主体差异。')
# Monetary subtotals and operating results, in statement units.
CHECKS={192:([86,89,90,92,93,94,95,97],[216,8,317,191,1017,119,6072,-5856],1000),
        248:([79,80,82,84],[22500,2622,25122,-23445],1),
        271:([80,81,82,83,84,85,86],[8407,82265,141751,562051,10854,805328,-775149],1)}
def scan(ref,fields):
    p=Path(ref['path']);check(sha(p)==ref['digest'],'包变化')
    targets={tuple(v['key'][:4]):n for n,v in fields.items()}
    found={};cohort=defaultdict(list)
    with zipfile.ZipFile(p) as z,z.open('fundamentals.csv') as f:
        names=next(csv.reader([f.readline().decode('utf-8-sig')]))
        check(names[0]=='ticker','字段')
        for i,b in enumerate(f,2):
            if not b.startswith((b'RVM,',b'VIVS,',b'PKST,')):continue
            row=dict(zip(names,next(csv.reader([b.decode()])),strict=True))
            key=tuple(row[a] for a in ('ticker','dimension','date','reportperiod'))
            if key in targets:
                n=targets[key];v=fields[n]
                check(n not in found and row[v['key'][4]]==str(v['ar']),'原始行')
                found[n]=dict(line=i,row=row)
            for n,v in fields.items():
                if key[0]==v['key'][0] and key[3]==v['key'][3]:cohort[n].append(dict(line=i,row=row))
    check(found.keys()==fields.keys(),'两版分母')
    return found,cohort
def trial(row,proposal,snapshot):
    check(snapshot==V and proposal['snapshot']==V,'版本')
    sym,dim,day,end,item=proposal['key']
    check([row[k] for k in ('ticker','dimension','date','reportperiod')]==[sym,dim,day,end] and dim=='ARQ'
          and item in ('revenue','cor') and row[item]==str(proposal['old']),'限定原值')
    return dict(row,**{item:str(proposal['new'])})
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='3381ed146fb979b5fbbb35c66fc9fe60ae8026aba32d5dea05b12186b6b7edcb' and
          sha(PACKS)=='c98f78f7145a8f13a84ae4f5fd9dac4508496978148c8cd01b4264043bf57cc8' and
          sha(DIRECTORY)=='aa617c9e150169290bb70562900efce413cdf0da678c149d6a3adbce5ad4f8e6','绑定')
    x=read(FREEZE);r=read(REPORT);d=read(TRACE)
    check(r['source']==sha(FREEZE) and x['trace']==sha(TRACE) and x['source']==sha(PROOF),'来源')
    fields={n:d['fields'][n] for n in CHECKS}
    refs=read(PACKS)['files'];old,prior=scan(refs['base'],fields);new,latest=scan(refs['snapshot'],fields)
    docs={};proposals={};tests=0
    for k,fact in x['groups'].items():
        n=fact['ordinal'];v=fields[n];t=x['tasks'][k];ref=r['files'][k];p=Path(ref['path'])
        h,texts=parse(t,ref);seq=h['primary'][0];page=texts[seq]
        check(h['issuers']==[v['cik']] and all(h['checks'][a] for a in ('form','filed','bytes','cik','timestamp','accession','primary')),'头部')
        raw=p.read_bytes()
        _,digest,cx,units,obs,_,_=parse_xml(raw,{v['tag']})
        matches=[]
        for pos,ns,tag,a,s in obs:
            c=cx[a['contextRef']]
            if (c.get('identifier')==v['cik'] and c.get('startDate')==v['begin'] and c.get('endDate')==v['key'][3]
               and not c.get('dim') and units.get(a.get('unitRef'))==['USD'] and 'us-gaap/' in ns):
                matches.append([pos,tag,a,int(s)])
        m,=matches;value=m[3]
        check(value==fact['fact']['val'] and m[2]['decimals']==('-3' if n==192 else '0'),'精度')
        issuer=re.search(rb'COMPANY CONFORMED NAME:\s*([^\r\n]+)',raw[:4200])[1].decode().strip()
        doc=docs[k]=dict(ordinal=n,issuer=issuer,original=fact['original'],stamp=t['acceptanceDateTime'],digest=digest,
            source=ref,amount=m,checks=h['checks'],eligible=False)
        if not fact['original']:
            if n==248:
                q='these financial statements reflect the historical results of Organovo, Inc. prior to the Merger'
                i=page.index(q);check('reverse merger' in page[i-170:i] and value==231974 and 'Total Revenues 469,238 231,974' in page,'反并')
                doc.update(relationship='ACCOUNTING_ENTITY_BREAK',quote=page[i-170:i+160],position=i)
            else:
                check(n==271 and value==30179,'比较列')
                doc['relationship']='SAME_AMOUNT_ONLY'
            continue
        check(k==v['acc'] and k not in read(DIRECTORY)['pending'] and int(v['xml'])==value,'原报')
        b=raw.split(b'<DOCUMENT>')[h['docs'][seq]['position']].split(b'<TEXT>')[1].split(b'</TEXT>')[0]
        reader=Reader();reader.feed(b.decode());reader.close()
        loc,hand,scale=CHECKS[n];lines=[reader.rows[j] for j in loc]
        measured=[next(amounts(l)) for l in lines];check(measured==hand,'明细 '+str(n))
        if n==192:
            rev,*other,total,op=hand
            check(total==rev-op and value==scale*(total-sum(other)) and value!=v['ar'],'销售成本')
        else:
            *other,total,op=hand
            check(sum(other)==total and value==scale*(op+total) and value!=v['ar'],'收入')
        doc.update(lines=lines,positions=loc,scale=scale,values=hand)
        a=new[n]['row'];proof=read(PROOF)['items'][str(n)]
        check(proof['agrees']=='TAG' and abs(proof['value_center']-value)<=proof['radius'],'文字口径')
        proposal=dict(snapshot=V,key=v['key'],issuer=issuer,security_hint=v['security_id'],cik=v['cik'],filing=k,old=v['ar'],new=value,
          currency='USD',accepted=t['acceptanceDateTime'],available=None,reason='管理层说明及同期间原件标签支持，逐项合计及经营损益独立重建吻合',
          narrative=proof,original_line=new[n]['line'],prior_line=old[n]['line'],status='ISOLATED',eligible=False,applied=False,
          rollback='舍弃隔离候选，原包与分区不变',review=['证券与会计主体','原始及最新期间','滚动数据','收入成本及费用','毛利及比率','历史时点'])
        candidate=trial(a,proposal,V)
        check([c for c in a if a[c]!=candidate[c]]==[v['key'][4]],'更正边界')
        for bad,snap in [(candidate,V),(dict(a,dimension='MRQ'),V),(dict(a,ticker='NONE'),V),(dict(a,date=''),V),(a,'old')]:
            try:trial(bad,proposal,snap)
            except ValueError:tests+=1
            else:raise ValueError('错误输入未拒绝')
        proposals[str(n)]=dict(proposal=proposal,base=prior[n],current=latest[n])
    check(len(proposals)==3 and tests==15 and len(docs)==7,'数量')
    result=dict(policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),proof=sha(PROOF),directory=sha(DIRECTORY),
       source=sha(REPORT),packages=sha(PACKS),docs=docs,items=proposals,negative_tests=tests,applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,result),tests);check(read(RESULT)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
