"""Distinguish a four-quarter sum from a consistent nine-month disclosure on the whole paired set."""
from pathlib import Path
from collections import Counter,defaultdict
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_revision_controls import PROOF,REPORT,POLICY as BASE
from filing_versions_used import BIND
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'全年减累计与单季合计差异'/sha(SCRIPT)[:16]
RESULT=OUT/'分析.json'
POLICY=dict(BASE,目标='区分全年减九个月累计和全年减前三个独立季度之和，按财报版本拆解差额。',
 范围='所有 186 组有累计定位的字段，包括不可唯一识别的 1 组。不把年报和另三份不同版本的季报视作一致。',
 判断规则='按冻结证券代码与实际财年范围查找当年四季和年报。原报和重述必须具有同样四个日期且每键唯一。缺值、年度差异和加总不平单列。反向恒等式只验证差额来源位置。',
 独立验收='按销售收入及成本字段查独立原件对照表，分解季报影响和全年影响，按整数逐式验算，未证实原因不自动归因。')
def run():
    guard(OUT,4<<30)
    check(sha(PROOF)=='f70103bbe6eaac07c9935113108eb8985c394d8ae701f00302c2e9e86c971a1d' and
          read(PROOF)['source']==sha(REPORT),'原件定位')
    parts=read(BIND)['parts']
    check(all(sha(Path(k))==v for k,v in parts.items()),'分区')
    fields=[v for v in read(REPORT)['fields'] if 'interim' in v['components']]
    check(len(fields)==186,'引用')
    by=defaultdict(list)
    with connect() as db:
        codes=sorted(set(r['code'] for r in fields))
        cur=db.execute("""select ticker,dimension,date,reportperiod,fiscalperiod,revenue,cor from read_parquet(?,hive_partitioning=false)
          where ticker in (select unnest(?)) and dimension in ('ARQ','ARY','MRQ','MRY') order by ticker,dimension,reportperiod,date""",
          [list(parts),codes])
        for code,dim,filing,end,fp,rev,cost in cur.fetchall():by[code,dim].append([end,filing,fp,rev,cost])
    results=[];stats=Counter();groups=Counter()
    for f in fields:
        a=f['components']['annual'];i=f['components']['interim'];code=f['code'];field=f['item']
        check(field in ('revenue','cor'),'字段')
        idx=3 if field=='revenue' else 4
        data={d:[r[:3]+[r[idx]] for r in by[code,d] if a['start']<=r[0]<=a['end']] for d in ('ARQ','ARY','MRQ','MRY')}
        state=None
        if any(len(data[d])!=(4 if d.endswith('Q') else 1) for d in data):state='KEYS'
        elif any(not r[-1] for d in data for r in data[d]):state='EMPTY'
        elif any(len({r[0] for r in data[d]})!=4 or data[d][-1][0]!=a['end'] or data[d][2][0]!=i['end'] for d in ('ARQ','MRQ')):state='PERIOD'
        elif any(data[d][0][0]!=a['end'] for d in ('ARY','MRY')) or [r[0] for r in data['ARQ']]!=[r[0] for r in data['MRQ']]:state='OTHER_END'
        item=dict(ordinal=f['ordinal'],code=code,field=field,classification=f['classification'],records=data)
        if not state:
            ar,mr=([int(r[-1]) for r in data[d]] for d in ['ARQ','MRQ'])
            ay,my=(int(data[d][0][-1]) for d in ['ARY','MRY'])
            check((ar[-1],mr[-1])==(f['original'],f['restated']),'季度定位')
            one=ay-sum(ar[:3])-ar[3];two=my-sum(mr[:3])-mr[3]
            diff=[b-c for b,c in zip(mr,ar,strict=True)]
            check((my-ay)-sum(diff[:3])+one-two==diff[3],'反算')
            item.update(signed_quarter_changes=diff,annual_change=my-ay,annual_residuals=[one,two])
            if a['amount'] is None or i['amount'] is None:state='PRECISION'
            else:
                fy=int(a['amount']);before=int(i['amount'])
                gap=fy-before-ar[3]
                terms=[fy-ay,sum(ar[:3])-before,one]
                check(gap==sum(terms) and int(f['annual_less_interim'])==fy-before,'差额复核')
                item.update(direct_minus_ar=mr[3]-ar[3],bridge_minus_ar=gap,terms=terms)
                if not gap:state='BRIDGE_EQUALS_AR'
                elif one:state='AR_SUM_DIFFERS'
                elif not terms[0]:state='PRIOR_QUARTERS'
                elif not terms[1]:state='ANNUAL'
                else:state='BOTH'
        item['state']=state;stats[state]+=1;groups[f['classification']]+=1;results.append(item)
    check(sum(stats.values())==186 and groups=={'DIFF_IS_AR':180,'DIFF_IS_MR':5,'REVIEW':1},'检查总数')
    output=dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),
        prior=sha(PROOF),input=sha(BIND),items=results,counts=dict(stats),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,output),stats,[(r['code'],r['field'],r['state'],r.get('terms')) for r in results if r['classification']=='DIFF_IS_MR'])
    check(read(RESULT)==output,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
