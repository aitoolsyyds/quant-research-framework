"""Independent flattened statement, raw-instance and cutoff checks across the entire gap set."""
from datetime import datetime,timedelta
from decimal import Decimal
from pathlib import Path
from collections import defaultdict,Counter
import re,hashlib
from center import V,M,check,guard,read,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_columns import PROOF as COLUMNS,FILES,FS,SCOPE,REPORT,SCOPE_PROOF,parse,POLICY as BASE
from filing_amendment_coverage import facts
from filing_family_directory import PROOF as DIRECTORY
SCRIPT=Path(__file__)
OUT=WORK/'修订逐时点证据复核'/sha(SCRIPT)[:16]
PROOF=OUT/'逐项回读.json'
POLICY=dict(BASE,目标='从原始申报逐行校验全部空位、原表读数、前后实例和已知时钟。',判断规则='倒查每个空位两侧最近的明确值。按报表中列名、顺序与原始字面量核对，重述日之前不可读后报。',独立验收='正文展平回查，另一实现解析原 XML，并比较相邻金额、重述表原值和调整、晚报的前年度比较栏。逐引用试验接收时点前一微秒和接收时刻。',业务边界='仅 SEC 接收时点，非交易可用时间。核实金额的当期版本证据不填无金额空位。未取得供应商到达证明不开放研究用途。',完成条件='全体缺口有回查，所有金额变化可在后报明确定位，跨年比较逐项独立保留。')
def asof(events,cutoff):
    visible=[(datetime.fromisoformat(stamp),n) for stamp,n in events if datetime.fromisoformat(stamp)<=cutoff]
    if not visible:return None
    end=max(x for x,_ in visible);vals=[n for x,n in visible if x==end]
    return vals[0] if len(vals)==1 else None
def boundary(events,a,b):
    stamp=datetime.fromisoformat(events[-1][0]);prior=stamp-timedelta(microseconds=1)
    check(asof(events,prior)==a and asof(events,stamp)==b and asof(events+events[-1:],stamp) is None
      and asof(events+[(events[-1][0],None)],stamp) is None,'时点')
def run():
    guard(OUT,3<<30);cfg=read(SCOPE);doc=read(REPORT);src=read(COLUMNS);scope=read(SCOPE_PROOF);dirs=read(DIRECTORY)
    check(sha(COLUMNS)=='ebc9fa418dc98a6dce973f95eb8040dee20288169d1933102326563129a2a673'
       and sha(DIRECTORY)=='e168bbdd2b244b5e8c758a1ce7bf69398804f736a7fc7a818f5d693f71117069'
       and src['source']==sha(SCOPE_PROOF) and cfg['facts']==sha(FS) and doc['scope']==sha(SCOPE)
       and cfg['plan']==sha(PLAN) and all(sha(Path(p))==h for p,h in dirs['assets'].items()),'范围')
    inputs={x['rid']:x for x in read(FS)['rows']};tasks=cfg['tasks']
    expected={(r['rid'],j):(k,r) for r in doc['series'] for j,k in enumerate(r['chain']) if r['values'][j] is None}
    submitted={(r['rid'],r['index']):r for r in src['references']}
    check(len(submitted)==len(src['references'])==len(expected)==83 and expected.keys()==submitted.keys(),'空位')
    files={};blocks={};targets=defaultdict(set);work={};source_rows={}
    def load(k):
        if k not in files:
            p=FILES/(k+'.json');v=read(p);check(sha(p)==doc['files'][k],'档案')
            h,txt=parse(tasks[k],v['receipt']);check(h==v['header'] and h['checks']['timestamp'],'时间')
            files[k]=v;blocks[k]=txt
        return files[k]
    for k,review in scope['cases'].items():
        v=load(k);body=blocks[k][review['primary']]
        check(hashlib.sha256(body.encode()).hexdigest()==review['body'] and all(body[start:start+len(s)]==s for start,s in review['anchors'])
            and not review['eligible'] and v['state']=='NO_UNIQUE_INSTANCE','原文')
        for r in review['refs']:
            key=r['rid'],r['index'];check(key not in source_rows,'重复位置');source_rows[key]=r
    check(source_rows.keys()==expected.keys(),'全部回查')
    for k,g in src['documents'].items():
        v=load(k);b=blocks[k][g['seq']];offset=b.index(g['header'])
        literal=' '.join(' '.join(' '.join(row) for row in g['rows']).replace('|',' ').split())
        check(b.count(g['header'])==b.count(literal)==1 and offset==g['offset'] and b.index(literal)<offset+len(g['header'])
            and offset<b.index(literal)+len(literal) and v['header']['docs'][g['seq']]['name']==g['name'],'正文定位')
        if 'why' in g:check(b.startswith(g['explanation'],g['why']),'变化')
        by_item={}
        for item,(j,label) in g['labels'].items():
            text=' '.join(g['rows'][j]);check(text.startswith(label) and literal.count(text)==1,'行')
            nums=[int(m[2].replace(',',''))*(-1 if m[1] else 1) for m in re.finditer(r'(\()?\b(\d{1,3}(?:,\d{3})+)\b',text[len(label):])]
            if 'display' in g:check(nums[0]==g['display'][item],'首列')
            elif k=='0001393905-15-000537':
                check(nums[0]==g['values'][item][2] and nums[1]==g['values'][item][0] and nums[2]==src['comparative'][item]['restated']
                      and nums[3]==src['comparative'][item]['earlier'],'倒序列')
            else:check([a*1000 for a in nums[:3]]==g['values'][item],'前后列')
            by_item[item]=nums
        work[k]=dict(offset=b.index(literal),literal=hashlib.sha256(literal.encode()).hexdigest(),items=by_item)
    counts=Counter();pairs=[];unique=set();affected=set()
    for pos,(k,r) in expected.items():
        rid,j=pos;x=submitted[pos];u=inputs[rid];item=u['item'];ref=source_rows[pos]
        check(x['amendment']==k and not x['eligible'] and u['cik']==tasks[k]['cik'] and tasks[k]['reportDate']==u['reportperiod'],'键')
        stamps=r['stamps'];check(all(tasks[n]['acceptanceDateTime']==s for n,s in zip(r['chain'],stamps,strict=True)),'接收时间')
        seen={i:[n,stamps[i],r['values'][i]] for i,n in enumerate(r['chain']) if r['values'][i] is not None}
        left=seen[max(i for i in seen if i<j)];right=seen.get(min((i for i in seen if i>j),default=None))
        check(ref['left']==left and ref['right']==right,'相邻版本')
        for side in [left,right]:
            if side:targets[side[0]].add(rid)
        mode='SCOPE_ONLY'
        if right and Decimal(left[2])!=Decimal(right[2]):
            mode='LATER_BRIDGE';later=src['documents'][right[0]]
            a,delta,b=later['values'][item];check(a==Decimal(left[2]) and b==Decimal(right[2]) and a+delta==b and x['source']==right[0],'重述对照')
            boundary([(left[1],a),(right[1],b)],a,b)
            check(asof([(left[1],a),(stamps[j],None),(right[1],b)],datetime.fromisoformat(stamps[j])) is None,'缺口不可回填')
            unique.add((u['cik'],item,u['begin_day'],u['reportperiod']));affected.add(rid)
            pairs.append(dict(rid=rid,prior=left,gap=[k,stamps[j]],subsequent=right,delta=delta,eligible=False))
        elif k in work:
            mode='VISIBLE_MATCH';g=src['documents'][k]
            check(x['source']==k and g['scale']*work[k]['items'][item][0]==Decimal(left[2]),'当期金额')
        else:check(x['source'] is None,'不得代填')
        check(x['state']==mode,'位置分类');counts[mode]+=1
    check(counts==src['counts'] and sorted(affected)==scope['different'],'分类对账')
    late='0001393905-15-000537';old='0001393905-14-000280'
    cross={r['rid'] for r in scope['cases'][old]['refs']};targets[late].update(cross)
    values={};n=0
    for k,ids in sorted(targets.items()):
        v=load(k);ret=facts(tasks[k],v['receipt'],[inputs[rid] for rid in sorted(ids)])
        check(ret['checks']['timestamp'] and ret['instance']==v['instance'],'实例')
        original={r['rid']:r for r in v['results']};values[k]={}
        for rid in sorted(ids):
            fact=ret['values'][str(rid)];entry=inputs[rid];amt=Decimal(fact['amount'])
            if k==late and rid in cross:
                comp=src['comparative'][entry['item']]
                check(amt==comp['restated'] and comp['earlier']==Decimal(entry['raw_value']) and comp['period']==entry['reportperiod']
                     and comp['received']==tasks[k]['acceptanceDateTime'] and entry['cik']==tasks[k]['cik'],'晚报比较栏')
                boundary([(tasks[old]['acceptanceDateTime'],comp['earlier']),(comp['received'],comp['restated'])],comp['earlier'],comp['restated'])
            else:
                check({Decimal(h[-1]) for h in original[rid]['hits']}=={amt} and
                   [h[0] for h in original[rid]['hits']]==[h[0] for h in fact['hits']],'原值')
            values[k][str(rid)]=fact;n+=1
    result=dict(policy=POLICY,program=sha(SCRIPT),source=sha(COLUMNS),directory=sha(DIRECTORY),plan=sha(PLAN),version=RULE,snapshot=V,
        files={k:doc['files'][k] for k in files},instances=values,references=n,checks=work,position_counts=dict(counts),
        transitions=pairs,changed_keys=len(unique),late_references=sorted(cross),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),len(files),n,counts,len(unique),len(cross));check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
