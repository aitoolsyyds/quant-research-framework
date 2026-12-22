"""Parse paper mathematics into a new notation and documentation AST;no market evaluation."""
from pathlib import Path
from collections import Counter
from dimension_notes import annotations
import re,json,math,hashlib
ROOT=Path(__file__).resolve().parent
PDF='https://arxiv.org/pdf/1601.00991v3'
TEXT=(ROOT/'paper_layout.txt').read_text()
NOTES={int(a):b for a,b in (line.split('\t',1) for line in (ROOT/'formula_notes_zh.tsv').read_text().splitlines() if line)}
TOKEN=re.compile(r'\s*(\d+\.\d*|\.\d+|\d+|[A-Za-z_][A-Za-z_0-9.]*(?<!\.)|\|\||&&|==|!=|<=|>=|[()+\-*/^<>,?:])')
class Parser:
 def __init__(self,s):
  self.ts=[];pos=0
  while pos<len(s):
   m=TOKEN.match(s,pos)
   if not m:raise ValueError((pos,s[pos:pos+35]))
   self.ts.append(m[1]);pos=m.end()
  self.i=0
 def peek(self):return self.ts[self.i] if self.i<len(self.ts) else None
 def get(self):v=self.peek();self.i+=1;return v
 def need(self,t):
  v=self.get();assert v==t,(v,t,self.i)
 def expression(self,minimum=0):
  t=self.get()
  if t=='(':lhs=self.expression();self.need(')')
  elif t in ['-','+']:lhs={'kind':'unary','op':t,'x':self.expression(70)}
  elif re.fullmatch(r'(\d+(\.\d*)?|\.\d+)',t or ''):lhs={'kind':'number','literal':t}
  elif t:
   name=t.lower()
   if self.peek()=='(':
    self.get();args=[]
    if self.peek()!=')':
     while True:
      args.append(self.expression())
      if self.peek()!=',':break
      self.get()
    self.need(')');lhs={'kind':'call','name':name,'args':args}
   else:lhs={'kind':'input','name':name}
  else:raise ValueError('Unexpected end')
  bp={'||':10,'&&':15,'==':20,'!=':20,'<':30,'>':30,'<=':30,'>=':30,'+':40,'-':40,'*':50,'/':50,'^':60}
  while True:
   op=self.peek()
   if op=='?' and minimum<=5:
    self.get();yes=self.expression();self.need(':');no=self.expression(5);lhs={'kind':'conditional','condition':lhs,'yes':yes,'no':no};continue
   if op not in bp or bp[op]<minimum:break
   self.get();rhs=self.expression(bp[op]+(0 if op=='^' else 1));lhs={'kind':'binary','op':op,'left':lhs,'right':rhs}
  return lhs
 def parse(self):
  a=self.expression();assert self.i==len(self.ts),(self.i,self.ts[self.i:]);return a

def nodes(a):
 yield a
 for v in a.values():
  if isinstance(v,dict):yield from nodes(v)
  elif isinstance(v,list):
   for x in v:
    if isinstance(x,dict):yield from nodes(x)

def scalar(a):return a['kind']=='number'
SYMBOL={'open':'O','close':'C','high':'H','low':'L','volume':'V','vwap':'W','returns':'r','cap':'K','indclass.sector':'g_sector','indclass.industry':'g_industry','indclass.subindustry':'g_subindustry'}
FN={'rank':'R','ts_rank':'T_rank','ts_argmax':'T_argmax','ts_argmin':'T_argmin','ts_min':'T_min','ts_max':'T_max','delay':'Lag','delta':'Diff','sum':'S','product':'P','stddev':'SD','decay_linear':'Lin','correlation':'Corr','covariance':'Cov','scale':'L1','indneutralize':'N','signedpower':'Pow_paper','abs':'Abs','log':'Ln','sign':'Sgn'}
def notation(a):
 k=a['kind']
 if k=='number':return a['literal']
 if k=='input':return SYMBOL.get(a['name'],'A_'+a['name'][3:] if a['name'].startswith('adv') else a['name'])
 if k=='unary':return a['op']+'('+notation(a['x'])+')'
 if k=='conditional':return 'Cases('+notation(a['condition'])+'; '+notation(a['yes'])+'; '+notation(a['no'])+')'
 if k=='binary':return '('+notation(a['left'])+' '+{'*':'·','/':'÷','||':'OR','&&':'AND','==':'=','!=':'≠','<=':'≤','>=':'≥'}.get(a['op'],a['op'])+' '+notation(a['right'])+')'
 name=a['name'];args=a['args']
 if name in ['min','max']:
  if len(args)==2 and scalar(args[1]):name='ts_'+name
  else:return 'U_'+name+'('+', '.join(notation(x) for x in args)+')'
 return FN.get(name,name)+'('+', '.join(notation(x) for x in args)+')'

INPUTS={
'open':('开盘价','价格/股，币种与复权单位须一致','日开盘后可观察；本纸未完整定义实际可交易时刻'),
'close':('收盘价','价格/股','当日收盘后；不能同一收盘先算再成交'),
'high':('日最高价','价格/股','完整交易日结束后'),
'low':('日最低价','价格/股','完整交易日结束后'),
'volume':('日成交股数','股/日','完整交易日结束后；非美元成交额'),
'vwap':('日成交量加权均价','价格/股','完整交易日结束后；不能从日OHLC精确重建'),
'returns':('日收盘至收盘收益','收益小数/日','本日收盘后；文中未逐项定义含现金分红/总收益还是仅价格复权'),
'cap':('市场权益价值','货币金额','需同日历史真实股数与价格；单类股/公司市值范围论文未逐项说明'),
'indclass.sector':('行业大类历史分组','离散组标签','必须用对应日期已知的分类，不能用今天sector回填'),
'indclass.industry':('行业历史分组','离散组标签','必须用对应日期已知分类'),
'indclass.subindustry':('子行业历史分组','离散组标签','同一alpha内多种分类未必来自同一体系，保留原层级')}
ROLL={'ts_rank','ts_argmax','ts_argmin','ts_min','ts_max','sum','product','stddev','decay_linear','correlation','covariance'}
def history(a):
 # Candidate complete-window requirement under floor applied to ALL temporal d.
 # This is metadata,not an evaluated factor and not an official min_obs policy.
 k=a['kind']
 if k=='number':return 1
 if k=='input':
  if a['name']=='returns':return 2
  if re.fullmatch(r'adv\d+',a['name']):return int(a['name'][3:])
  return 1
 if k=='unary':return history(a['x'])
 if k=='binary':
  hs=[history(a['left']),history(a['right'])];return None if None in hs else max(hs)
 if k=='conditional':
  hs=[history(a['condition']),history(a['yes']),history(a['no'])];return None if None in hs else max(hs)
 name=a['name'];args=a['args']
 if name in ['min','max']:
  if len(args)==2 and scalar(args[1]):name='ts_'+name
  else:return None
 hs=[history(x) for x in args]
 if any(x is None for x in hs):return None
 if name in ['delay','delta'] and len(args)==2 and scalar(args[1]):return hs[0]+math.floor(float(args[1]['literal']))
 if name in ROLL:
  d=args[-1]
  if not scalar(d):return None
  n=math.floor(float(d['literal']));return max(hs[:-1])+n-1
 return max(hs,default=1)

def page_at(pos):return TEXT[:pos].count('\f')+1

def build(limit=101):
 matches=list(re.finditer(r'Alpha#(\d+):',TEXT));assert len(matches)==101;out=[]
 for idx,m in enumerate(matches):
  n=int(m[1]);end=matches[idx+1].start() if idx+1<len(matches) else TEXT.index('A.1. Functions',m.end())
  source=' '.join(l.strip() for l in TEXT[m.end():end].splitlines() if l.strip() and not re.fullmatch(r'\d+',l.strip()))
  tree=Parser(source).parse();ns=list(nodes(tree));leaves=sorted({x['name'] for x in ns if x['kind']=='input'});calls=[x for x in ns if x['kind']=='call'];ops=sorted({x['name'] for x in calls});ins=[]
  for name in leaves:
   if name.startswith('adv'):
    d=int(name[3:]);ins.append(dict(symbol='A_'+str(d),name_zh=f'过去{d}日平均每日美元成交额',unit='USD/日',availability='截至本日全日成交额完成后',underlying_inputs=['daily dollar turnover','USD转换率（若原始不是美元）'],paper_input_definition='A.2 p16明确dollar volume，不能默改成平均股成交量；每日成交额具体价量计法未披露'))
   else:
    assert name in INPUTS,name;zh,unit,available=INPUTS[name];ins.append(dict(symbol=SYMBOL[name],name_zh=zh,unit=unit,availability=available))
  windows=[];ambiguous=[];fractions=[]
  for c in calls:
   name=c['name'];args=c['args']
   iswindow=name in ROLL or name in ['delay','delta','min','max']
   if iswindow:
    last=args[-1]
    if scalar(last):
     value=last['literal'];explicit=name.startswith('ts_') or name in ['min','max']
     windows.append(dict(operator=name,original_parameter=value,floor_candidate=math.floor(float(value)),floor_author_status='EXPLICIT_TS_FLOOR' if explicit else 'GENERIC_TEMPORAL_FLOOR_INTERPRETATION_NOT_SEPARATELY_STATED'))
     if float(value)%1:fractions.append(dict(operator=name,parameter=value,explicit_ts_floor=explicit))
    else:ambiguous.append(dict(operator=name,second_argument_is_expression=True,paper_issue='论文min/max只定义min(x,d)=时序极值，但这里d是第二个序列表达式；逐元素重载未明确'))
  issues=['R/时间秩的范围与ties、横截面有效池、缺失/最少有效观测和回归无效值处理原文未全披露；共用operators.json列明，不按第三方默认补齐']
  if fractions:issues.append('存在分数窗口：ts_部分明确floor；无ts前缀时间函数是否同样floor为待冻结解释，保留每个小数参数')
  if ambiguous:issues.append('存在min/max第二序列表达式重载歧义；未裁定时不能称正确可执行')
  if 'signedpower' in ops:issues.append('Pow_paper按论文写x^a；不得自动换成sgn(x)|x|^a，负底/零底实指数定义域另核')
  if any(x in ops for x in ['ts_argmax','ts_argmin']):issues.append('极值发生日的编号起点/新旧方向与并列极值选择未明确')
  if any(x.startswith('adv') for x in leaves):issues.append('A_d为美元成交额，若公式V/A_d或A_d<V出现股与USD比较，保留原定义与量纲警告，不能偷换为股量ADV')
  if any(x.startswith('indclass.') for x in leaves):issues.append('分组输入需历史生效分类；体系/层级、空组/单股组、缺失分组待明确')
  if n==101:issues.append('分母加0.001为原价格尺度常数；换币种/拆股尺度会改变信号，不能用它掩盖缺失高低价')
  if n in [9,10,21,23,24,27,46,49,51,61,62,64,65,68,74,75,79,86,92,95,99]:issues.append('分支/布尔的相等边界及缺失三值逻辑需显式；未知条件不默认为False')
  tests=[f'按数学树独立手算Alpha#{n}的全部子节点；固定每个窗口与常数，比较中性常数/单一路径基线，不能只复核最终排名',f'以真实时点输入复核后再做未来1/2/5/10交易日衰减（建议诊断期限，非论文逐项公布的持有期）；样本外及多重检验，不能套用101项平均持有期给本项']
  if 'correlation' in ops or 'covariance' in ops:tests.append('保持边际分布打乱一条价/量路径，比较原相关、rank相关与零相关基线；常量/两点窗口应保留无定义和极端±1风险')
  if 'rank' in ops or 'ts_rank' in ops:tests.append('构造严格递增/常量/大量ties及证券输入顺序置换；分开截面rank和时序rank，并对不同rank尺度产生的布尔阈值做反证')
  if 'decay_linear' in ops:tests.append('冲击序列/常数序列核最近日最大权重与权重和1；比较等权平滑，不能将嵌套decay暗改单一均线')
  if ambiguous:tests.append('max/min重载必须先由定义审查裁定；两解释分版本，未裁定不跑数值或挑有利结果')
  if 'indneutralize' in ops:tests.append('按同日历史组核去均值后组和0；对分类变更/单股组/缺失组和重复去均值幂等性做反证')
  if any(x['kind']=='conditional' for x in ns):tests.append('逐个阈值构造低于、等于、高于及缺失输入，核分支翻转和延迟；不能把所有条件失效当常数支路')
  if any(x['kind']=='binary' and x['op']=='^' for x in ns) or 'signedpower' in ops:tests.append('对0/负底/分数指数/大次幂做定义域和溢出核验；仅正底的指数式不能替换为signed-power或反之')
  if any(x['kind']=='binary' and x['op']=='/' for x in ns):tests.append('逐分母核零、近零、负值与缺失；代数约分必须保留原定义域，禁止任意epsilon或零填')
  if 'vwap' in leaves:tests.append('VWAP必须用真实成交额/成交量或可信提供商定义，OHLC典型价替代仅能作为另一个明确版本')
  if n in [7,21,28,35,36,41,46,49,51,101]:tests.append('价格/货币/量单位缩放压力测试；若原式不是尺度齐次，报告实际尺度敏感性而不声称不变')
  if n==56:tests.append('cap的类股/公司范围与有效股数时点独立核；控制规模后检查returns×cap路径的增量')
  component_paths=[]
  for c in calls:
   if c['name'] in ['correlation','covariance','delta','stddev','decay_linear','indneutralize','ts_rank','ts_argmax','ts_argmin','sum']:
    expr=notation(c)
    if expr not in component_paths:component_paths.append(expr)
  component_paths=component_paths[:3] or [notation(tree)]
  tests.insert(0,'本编号特定路径消融/基线：分别只保留 '+ '；'.join(component_paths)+'，再与全树对照；若删除关键路径不改变关系，应报告冗余，不能称全部路径均有效。')
  timing='论文p4脚注11明确本编号delay-0，意图在当日收盘附近交易；全日输入的真实可用时间与收盘附近成交不能由日bar保证，需要日内截止或延后版本另列' if n in [42,48,53,54] else '论文p4正文明确#101为delay-1，次日延续日内方向' if n==101 else '论文区分delay-0/1并单列42/48/53/54；本项逐编号实际信号送达/成交时刻未独立披露，不能本批补造'
  h=history(tree)
  unit_notes=annotations(tree)
  out.append(dict(component_paths_for_ablation=component_paths,paper_timing_evidence=timing,dimensional_analysis=unit_notes,catalog_id=f'FORMULAIC101:{n:03d}',alpha_number=n,name_zh=f'公式型Alpha第{n}号',source=dict(author='Zura Kakushadze',arxiv='1601.00991v3',version_date='2016-03-18',url=PDF+f'#page={page_at(m.start())}',appendix_number=f'A.1 Alpha#{n}',printed_page=page_at(m.start()),pdf_page_index=page_at(m.start())-1,source_pdf_sha256=hashlib.sha256((ROOT/'paper_1601.00991v3.pdf').read_bytes()).hexdigest()),definition_status='PAPER_MATHEMATICS_TRANSCRIBED_TO_NEW_NOTATION_OPERATOR_LIMITS_RETAINED',object_type='daily_stock_expression_not_validated_return_or_portfolio',economic_explanation_zh=NOTES[n],hypothesis_status='中文经济解释和反证为资料编者解释，不是作者逐项声称因果机制或本轮有效性结论',mathematical_definition=dict(own_notation=notation(tree),notation_profile='operators.json',expression_tree=tree,source_numeric_constants_preserved=[x['literal'] for x in ns if x['kind']=='number'],case_insensitive_source=True,no_replacing_or_rounding_coefficients=True),inputs=ins,operators_used=ops,window_parameters=windows,minimum_history=dict(complete_daily_rows_under_floor_all_temporal_windows_candidate=h,meaning='嵌套依赖递推的完整原始日序列候选；r需两收盘点，A_d需d日成交额；不是作者允许缺失后的min_obs',official_effective_observations='论文未给每函数最少有效数/部分窗口规则；须另冻',unresolved_reason='min/max第二序列表达式重载使历史无法确定' if h is None else '非ts分数窗取整解释未冻结时，此整数只是floor-all候选，不是已批准运行参数' if any(not f['explicit_ts_floor'] for f in fractions) else '需先冻结rank/argmax/std/缺失等共同约定'),unit=unit_notes['output_unit'],direction='按完整表达式输出的代数方向；负号/相关符号/条件分支/幂会改变局部方向，不把所有编号统一设反转或高值必胜',availability='需等本式所用当日完整高低收、总量、VWAP等均可用后计算；行业/股数按当时可知版本。论文不逐项给实际发布延迟和可成交时刻，本轮不补造',missing_policy='原文没有统一缺失/停牌/零量/除零/负对数/幂域处理合同；本批列问题，不用ffill/0或隐式跳窗把未定变已定',failure_modes=['多重搜索/参数挖掘、交易成本与借券使短周期毛效应消失','价格与股数复权不一致、当前行业回填、VWAP替代、陈旧/零量报价产生伪信号']+issues,specialized_tests_proposed_not_run=tests,acceptance_layers={'definition':'编号/所有常数与原纸对应，共用算子与当前卡歧义先裁定；自有记号不等已经程序实现','data':'稳定类股、真实历史资格、同单位OHLCV/VWAP、历史行业/cap、时点/缺失分母可追溯','program':'以后才可独立手算及分支/顺序/域/窗口边界对照；本轮只数学转写和资料结构核查','research':'逐项样本外、依赖/多重检验、基线与衰减；论文汇总统计不是每项当前有效性证明','execution':'未来若授权交易再核价差/佣金/冲击/借券/容量，原文统计不含具体执行成本','official_universal_threshold':'无统一官方IC/t/胜率阈值，也无公开逐项可直接采用的当前股票池/成本合同'},open_operator_issues=issues,fractional_windows=fractions,ambiguous_minmax_calls=ambiguous,original_paper_read_status='本轮读取原作者v3 PDF Appendix A算子/输入与101公式；未复现逐股数值',copyright_scope='只用新的数学记号与自己的中文解释，不发布原段源码/整页文字；WorldQuant保留Appendix A公式代码权利，见p17声明；引用不推定开放代码许可',formal_test_executed=False))
 assert len(out)==101 and [x['alpha_number'] for x in out]==list(range(1,102))
 for start,end in [(1,20),(21,40),(41,60),(61,80),(81,101)]:
  if start>limit:continue
  (ROOT/f'formulaic101_batch_{start:03d}_{min(end,limit):03d}.json').write_text(json.dumps(out[start-1:min(end,limit)],ensure_ascii=False,indent=2)+'\n')
 if limit==101:(ROOT/'formulaic101_complete.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(dict(cards=min(limit,101),all_parsed=101,ambiguous_minmax=[x['alpha_number'] for x in out if x['ambiguous_minmax_calls']],industry=[x['alpha_number'] for x in out if any('g_' in y['symbol'] for y in x['inputs'])],cap=[x['alpha_number'] for x in out if any(y['symbol']=='K' for y in x['inputs'])]),ensure_ascii=False))
 return out
if __name__=='__main__':
 import argparse
 p=argparse.ArgumentParser();p.add_argument('--limit',type=int,default=101);args=p.parse_args();build(args.limit)
