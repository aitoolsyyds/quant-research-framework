"""Bind SXTC annual totals, components, signed cost and gross profit to all six source dimensions."""
from pathlib import Path
import re
from collections import Counter,defaultdict
from center import M,V,O,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_statement_index import state,TRACE,SCOPE,REPORT as INDEX,OUT as STORE
from filing_statement_prior_check import numeric,POLICY as BASE
from filing_flow_scan import FREEZE as RAW
SCRIPT=Path(__file__)
OUT=WORK/'关联方与合并金额对照'/sha(SCRIPT)[:16]
REPORT=OUT/'年度与滚动影响.json'
META=O/'02_标准化数据'/'fundamentals'/V/'manifest.json'
POLICY=dict(BASE,目标='追查 SXTC 负成本与关联方收入，逐列汇总第三方及关联方金额，核验利润表的总收入、成本和毛利。比较 2019–2026 八期及其前两年对照列，清点全部六维记录。',
 判断规则='报告期截至三月末，美元原额。核表头、年度、币种、科目、合计与逐年重现。仅按当前年度书面合并口径列出原报的三个拟议值。跨版、滚动、旧年份、派生指标各自保留影响线索，不自动替换。',
 业务边界='同一申报的比较列、标签、不同呈现不是独立来源。实际使用须另核身份、时点、修订、字段定义和派生依赖，未切换任何读取。',独立验收='以原始 ZIP 按主键逐字段核对标准化内容，按原始申报的无维度年度 XBRL 复核金额并校对人工抄录和成本方向。')
ANCHORS={126:623,127:682,128:641,131:587,132:667,133:705,135:704,137:741}
COLS='ticker dimension date reportperiod calendardate lastupdated revenue cor gp revenueusd grossmargin'.split()
def run():
    guard(OUT,4<<30)
    check(sha(INDEX)=='c1e01f2f7ab2791cc032a7df449e0f6055e4b1db4f960c4e3f0928299e0454a9'
       and sha(TRACE)=='34e443ce0dfb7c0da849501397497d64577f7617affe5fb6e87ec66bd72426a7'
       and sha(META)=='c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c'
       and sha(RAW)=='b4567e84050f9ceb1ab95b3331fbdad9bb546ea2b1252e39be2f4c1a29511355','输入')
    trace=read(TRACE);idx=read(INDEX)['files'];tasks=read(SCOPE)['tasks']
    doc={};amounts={};refs=defaultdict(list)
    for y,(j,n) in enumerate(ANCHORS.items(),2019):
        acc=trace['order'][j];t=tasks[acc];f=trace['fields'][y-2019+288]
        check(t['form']=='20-F' and f['acc']==acc and f['currency']=='USD' and f['cik']=='0001723980'
              and f['key'][:2]==['SXTC','ARY'] and f['key'][3:]==[f'{y}-03-31','cor']
              and t['reportDate']==f['key'][3] and sha(STORE/(acc+'.json.gz'))==idx[acc]['file'],'身份')
        rows=state(acc)['rows']
        title=' '.join(a for r in rows[n-20:n-3] for a in r[3:1:-1] if a)[-400:]
        check(re.search(r'CHINA SXT PHARMACEUTICALS.*CONSOLIDATED STATEMENTS.*(?:US\$|U.S. DOLLARS).*March 31,? '+str(y)+' '+str(y-1)+' '+str(y-2),title,re.I),title)
        loc=[n-3,n-2,n-1,n,n+(2 if j==126 else 1)]
        lines=[rows[i][2] for i in loc]
        vals=[]
        for pos,line,label in zip(loc,lines,['Revenues $','Revenues generated from third parties','Revenue generated from related parties','Cost of revenue','Gross profit']):
            a=numeric(line)
            check(rows[pos][4] and line.startswith(label) and len(a)==3 and all(x==int(x) for x in a),line)
            vals.append(list(map(int,a)))
        for i,v in enumerate(zip(*vals)):
            total,third,related,cost,profit=v;period=str(y-i)+'-03-31'
            check(total==third+related and cost<0 and total+cost==profit and amounts.get(period,list(v))==list(v),'勾稽或版本')
            amounts[period]=list(v);refs[period].append([acc,i+1])
        doc[acc]=dict(header=title,positions=loc,lines=lines,ref=trace['docs'][acc]['ref'],ordinal=f['ordinal'],file=idx[acc]['file'],key=f['key'])
    files=read(RAW)['raw']
    check(files==read(META)['files'] and all(sha(Path(p))==h for p,h in files.items()),'分区')
    with connect() as db:
        db.read_parquet(list(files),hive_partitioning=False).create_view('r')
        records=db.execute("select "+','.join(COLS)+" from r where ticker='SXTC' order by reportperiod,dimension,date").fetchall()
    data=[];counts=Counter()
    for v in records:
        row=dict(zip(COLS,v));sym,dim,date,end=v[:4];proposal=None
        if end in amounts and dim in ('ARY','MRY','ART','MRT'):
            total,third,related,cost,profit=amounts[end]
            check(list(map(int,v[6:10]))==[related,cost,related-cost,related],'原始差异')
            status='COMPARATIVE_ONLY' if end<'2019' else 'ORIGINAL_CONFLICT' if dim=='ARY' else 'LATEST_REVIEW' if dim=='MRY' else 'ROLLING_REVIEW'
            if status=='ORIGINAL_CONFLICT':
                acc=refs[end][0][0];check(doc[acc]['key'][:4]==list(v[:4]),'当前列')
                proposal=dict(acc=acc,currency='USD',revenue=total,cor=-cost,gp=profit,reason='合并主表显示全部收入，按费用正值口径列示成本，报告毛利与差额一致。',applied=False)
        elif not any(v[6:9]):status='NO_VALUES'
        else:
            check(end.endswith('09-30') and dim in ('ART','MRT'),'非年度')
            status='INTERIM_REVIEW'
        counts[status]+=1
        data.append(dict(row=row,status=status,proposal=proposal,eligible=False))
    check(len(data)==92 and counts['ORIGINAL_CONFLICT']==8 and len(amounts)==10,'分母')
    result=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),trace=sha(TRACE),index=sha(INDEX),meta=sha(META),
      source=sha(RAW),columns=['total','third','related','expense_as_shown','gross_profit'],documents=doc,amounts=amounts,refs=dict(refs),
      records=data,counts=dict(counts),eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(REPORT,result),counts);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
