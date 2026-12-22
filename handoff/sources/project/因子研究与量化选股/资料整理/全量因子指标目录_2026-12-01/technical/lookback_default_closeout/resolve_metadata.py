"""Static C lookback metadata evaluator. Never loads TA-Lib or price arrays.

Only the restricted expression/branch grammar present in pinned *_lookback
definitions is accepted. Unsupported syntax is returned as unresolved.
"""
from pathlib import Path
from collections import Counter
import hashlib,json,math,re

BASE=Path(__file__).resolve().parent
TECH=BASE.parent
SHA='092329eef3c36a7d7894cede70d8c685e0673516'

class ReturnValue(Exception):
    def __init__(self,value):self.value=value
class BreakSwitch(Exception):pass

class Parser:
    precedence={'||':1,'&&':2,'==':3,'!=':3,'<':4,'>':4,'<=':4,'>=':4,'+':5,'-':5,'*':6,'/':6,'%':6}
    def __init__(self,source,line_offset):
        masked=re.sub(r'/\*.*?\*/|//[^\n]*',lambda m:''.join('\n' if c=='\n' else ' ' for c in m[0]),source,flags=re.S)
        regex=r'\s+|(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?|[A-Za-z_]\w*|\|\||&&|==|!=|<=|>=|\+=|-=|\*=|/=|%=|\+\+|--|[{}()?:;,=+*/%<>!-]'
        self.tokens=[];self.lines=[];cursor=0
        for m in re.finditer(regex,masked):
            if m.start()!=cursor:raise ValueError('Unsupported C token '+masked[cursor:m.start()])
            cursor=m.end()
            if not m[0].isspace():self.tokens.append(m[0]);self.lines.append(line_offset+source[:m.start()].count('\n'))
        if cursor!=len(masked):raise ValueError('Trailing C token')
        self.i=0
    def peek(self):return self.tokens[self.i] if self.i<len(self.tokens) else 'EOF'
    def take(self,want=None):
        token=self.peek()
        if want is not None and token!=want:raise ValueError(f'Expected {want}, got {token}')
        self.i+=1;return token
    def line(self):return self.lines[self.i]
    def expr(self,p=0):
        if self.peek() in ['+','-','!']:
            op=self.take();left=('unary',op,self.expr(7))
        elif self.peek()=='(' and self.tokens[self.i+1] in ['int','double','void'] and self.tokens[self.i+2]==')':
            self.take('(');typ=self.take();self.take(')');left=('cast',typ,self.expr(7))
        elif self.peek()=='(':
            self.take();left=self.expr();self.take(')')
        elif re.fullmatch(r'(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?',self.peek()):
            t=self.take();left=('number',float(t) if any(x in t.lower() for x in '.e') else int(t))
        else:
            name=self.take()
            if not re.fullmatch(r'[A-Za-z_]\w*',name):raise ValueError('Expected variable '+name)
            if self.peek()=='(':
                self.take();args=[]
                if self.peek()!=')':
                    while True:
                        args.append(self.expr())
                        if self.peek()!=',':break
                        self.take(',')
                self.take(')');left=('call',name,args)
            else:left=('variable',name)
        while self.peek() in self.precedence and self.precedence[self.peek()]>=p:
            op=self.take();right=self.expr(self.precedence[op]+1);left=('binary',op,left,right)
        if p==0 and self.peek()=='?':
            self.take();yes=self.expr();self.take(':');no=self.expr();left=('conditional',left,yes,no)
        return left
    def statement(self):
        line=self.line();t=self.peek()
        if t=='{':
            self.take();children=[]
            while self.peek()!='}':children.append(self.statement())
            self.take();return ('block',line,children)
        if t=='if':
            self.take();self.take('(');test=self.expr();self.take(')');yes=self.statement();no=None
            if self.peek()=='else':self.take();no=self.statement()
            return ('if',line,test,yes,no)
        if t=='switch':
            self.take();self.take('(');value=self.expr();self.take(')');self.take('{');cases=[]
            while self.peek()!='}':
                key=self.take()
                if key=='case':value_case=self.expr()
                elif key=='default':value_case=None
                else:raise ValueError('Bad switch label '+key)
                self.take(':');children=[]
                while self.peek() not in ['case','default','}']:children.append(self.statement())
                cases.append((value_case,children))
            self.take('}');return ('switch',line,value,cases)
        if t=='return':
            self.take();value=self.expr();self.take(';');return ('return',line,value)
        if t=='break':self.take();self.take(';');return ('break',line)
        if t in ['int','double','TA_MAType']:
            typ=self.take();items=[]
            while True:
                name=self.take();value=None
                if self.peek()=='=':self.take();value=self.expr()
                items.append((name,value))
                if self.peek()!=',':break
                self.take(',')
            self.take(';');return ('declare',line,typ,items)
        if t=='(':
            value=self.expr();self.take(';');return ('expression',line,value)
        name=self.take();op=self.take()
        if op not in ['=','+=','-=','*=','/=','%=']:raise ValueError('Unsupported statement '+name+' '+op)
        value=self.expr();self.take(';');return ('assign',line,name,op,value)

def cdiv(a,b):
    if isinstance(a,int) and isinstance(b,int):
        q=abs(a)//abs(b);return -q if (a<0)!=(b<0) else q
    return a/b

class Resolver:
    def __init__(self,records):
        self.records={r['name'].lower()+'_lookback':r for r in records}
        self.functions={};self.enum={};self.candles={};self.sources={}
        defs=BASE/'source_dependencies/include/ta_defs.h'
        for i,s in enumerate(defs.read_text().splitlines(),1):
            m=re.search(r'(TA_MAType_\w+)\s*=\s*(-?\d+)',s)
            if m:self.enum[m[1]]=int(m[2]);self.sources[m[1]]={'path':str(defs),'line':i,'definition':s.strip()}
        glob=TECH/'sources/pinned/src/ta_common/ta_global.c'
        for i,s in enumerate(glob.read_text().splitlines(),1):
            m=re.search(r'\{ TA_(\w+), TA_RangeType_\w+, (\d+), ([\d.]+) \}',s)
            if m:self.candles[m[1]+'_avgPeriod']=int(m[2]);self.sources[m[1]+'_avgPeriod']={'path':str(glob),'line':i,'definition':s.strip()}
    def definition(self,name):
        if name in self.functions:return self.functions[name]
        r=self.records[name];info=r['lookback']['exact_definition'];source=info['code']
        masked=re.sub(r'/\*.*?\*/|//[^\n]*','',source,flags=re.S);header=masked[:masked.index('{')]
        signature=re.search(r'\b'+name+r'\((.*?)\)',header,re.S)[1]
        params=[]
        if signature.strip() not in ['','void']:
            for chunk in signature.split(','):
                match=re.fullmatch(r'\s*(int|double|TA_MAType)\s+(\w+)\s*',chunk)
                if not match:raise ValueError('Unsupported parameter '+chunk)
                params.append((match[2],match[1]))
        parser=Parser(source,info['start_line']);parser.i=parser.tokens.index('{');ast=parser.statement()
        assert parser.i==len(parser.tokens)
        self.functions[name]=(params,ast,r);return self.functions[name]
    def evaluate(self,e,env,proof):
        k=e[0]
        if k=='number':return e[1]
        if k=='variable':
            n=e[1]
            if n in env:return env[n]
            if n in self.enum or n in self.candles:
                proof['setting_references'][n]=self.sources[n]
                return (self.enum|self.candles)[n]
            raise ValueError('Undefined metadata variable '+n)
        if k=='cast':
            if e[1]=='void':return None
            x=self.evaluate(e[2],env,proof);return int(x) if e[1]=='int' else float(x)
        if k=='unary':
            x=self.evaluate(e[2],env,proof);return {'+':lambda:+x,'-':lambda:-x,'!':lambda:int(not x)}[e[1]]()
        if k=='conditional':return self.evaluate(e[2] if self.evaluate(e[1],env,proof) else e[3],env,proof)
        if k=='call':
            name=e[1]
            if name in ['TA_UNSTABLE','TA_UNSTABLE_AUTO']:
                ident=e[2][0][1];proof['unstable_dependencies'].append({'id':ident,'macro':name,'default_result':0,'auto_expression_evaluated':False,'reason':'explicit unstable=0 and Auto OFF, pinned ta_memory.h branches select zero'})
                return 0
            args=[self.evaluate(a,env,proof) for a in e[2]]
            if name in ['min','max','sqrt','ceil','floor']:
                return {'min':min,'max':max,'sqrt':math.sqrt,'ceil':math.ceil,'floor':math.floor}[name](*args)
            if name.endswith('_lookback'):
                result,sub=self.call(name,args);proof['calls'].append(sub);return result
            raise ValueError('Unsupported metadata callee '+name)
        if k=='binary':
            op=e[1];a=self.evaluate(e[2],env,proof)
            if op=='&&':return int(bool(a) and bool(self.evaluate(e[3],env,proof)))
            if op=='||':return int(bool(a) or bool(self.evaluate(e[3],env,proof)))
            b=self.evaluate(e[3],env,proof)
            return {'+':lambda:a+b,'-':lambda:a-b,'*':lambda:a*b,'/':lambda:cdiv(a,b),'%':lambda:a-cdiv(a,b)*b,'<':lambda:int(a<b),'>':lambda:int(a>b),'<=':lambda:int(a<=b),'>=':lambda:int(a>=b),'==':lambda:int(a==b),'!=':lambda:int(a!=b)}[op]()
        raise ValueError('Unknown expression node '+k)
    def statement(self,s,env,types,proof):
        k=s[0];line=s[1]
        if k=='block':
            for child in s[2]:self.statement(child,env,types,proof)
        elif k=='declare':
            for n,e in s[3]:
                types[n]=s[2]
                if e is not None:env[n]=self.evaluate(e,env,proof)
        elif k=='assign':
            n,op,e=s[2:];v=self.evaluate(e,env,proof)
            if op!='=':v=self.evaluate(('binary',op[0],('number',env[n]),('number',v)),env,proof)
            env[n]=float(v) if types.get(n)=='double' else int(v)
            proof['steps'].append({'line':line,'assignment':n,'value':env[n]})
        elif k=='if':
            guard=self.evaluate(s[2],env,proof);proof['steps'].append({'line':line,'if_result':bool(guard),'condition_ast':s[2]})
            child=s[3] if guard else s[4]
            if child:self.statement(child,env,types,proof)
        elif k=='switch':
            value=self.evaluate(s[2],env,proof);chosen=None;fallback=None
            for i,(label,children) in enumerate(s[3]):
                if label is None:fallback=i
                elif self.evaluate(label,env,proof)==value:chosen=i;break
            if chosen is None:chosen=fallback
            proof['steps'].append({'line':line,'switch_value':value,'selected_case_ast':s[3][chosen][0]})
            try:
                for _,children in s[3][chosen:]:
                    for child in children:self.statement(child,env,types,proof)
            except BreakSwitch:pass
        elif k=='break':raise BreakSwitch()
        elif k=='return':
            v=self.evaluate(s[2],env,proof);proof['steps'].append({'line':line,'return_value':v,'expression_ast':s[2]});raise ReturnValue(v)
        elif k=='expression':self.evaluate(s[2],env,proof)
        else:raise ValueError('Unsupported metadata statement '+k)
    def call(self,name,args):
        params,ast,r=self.definition(name)
        prior=self.records[name]
        known=prior['lookback']['default_minimum_bars_static_simple_expression_only']
        prior_defaults_map={}
        for param in prior['parameters']:
            raw=param['default'];enum=re.fullmatch(r'.*\((-?\d+)\)',raw)
            prior_defaults_map[param['name'].strip('`')]=int(enum[1]) if enum else float(raw)
        prior_defaults=[prior_defaults_map[n] for n,t in params]
        if known is not None and args==prior_defaults:
            value=known-1
            return value,{'function':name,'input_parameters':{p['name'].strip('`'):v for p,v in zip(prior['parameters'],args)},'lookback':value,'method':'REUSE_PREVIOUS_EXACT_DEFAULT_METADATA','prior_artifact':str(TECH/'talib_catalog_all_v3.json'),'source_path':prior['formula_or_executable_rule']['source_file'],'source_url':prior['formula_or_executable_rule']['source_url'],'source_sha256':prior['formula_or_executable_rule']['source_sha256'],'definition_lines':[prior['lookback']['exact_definition']['start_line'],prior['lookback']['exact_definition']['end_line']],'steps':[],'calls':[],'unstable_dependencies':[],'setting_references':{}}
        if len(params)!=len(args):raise ValueError('Parameter count '+name)
        env={n:(float(v) if typ=='double' else int(v)) for (n,typ),v in zip(params,args)};types={n:t for n,t in params}
        proof={'function':name,'input_parameters':dict(env),'source_path':r['formula_or_executable_rule']['source_file'],'source_url':r['formula_or_executable_rule']['source_url'],'source_sha256':r['formula_or_executable_rule']['source_sha256'],'definition_lines':[r['lookback']['exact_definition']['start_line'],r['lookback']['exact_definition']['end_line']],'steps':[],'calls':[],'unstable_dependencies':[],'setting_references':{}}
        try:self.statement(ast,env,types,proof)
        except ReturnValue as answer:
            if not isinstance(answer.value,int):raise ValueError('Lookback is not integral '+name)
            proof['lookback']=answer.value;return answer.value,proof
        raise ValueError('No return '+name)

def main():
    allrows=json.loads((TECH/'talib_catalog_all_v3.json').read_text())['records'];byname={r['name']:r for r in allrows}
    targets=[r for r in json.loads((TECH/'publication_remaining_v4.json').read_text())['records'] if r['lookback']['default_minimum_bars'] is None]
    assert len(targets)==136
    resolver=Resolver(allrows);out=[]
    for r in targets:
        n=r['name'];args=[];defaults={}
        for p in r['parameters']:
            d=p['default'];m=re.fullmatch(r'.*\((-?\d+)\)',d)
            v=int(m[1]) if m else (float(d) if p['type']=='real' else int(d));args.append(v);defaults[p['name'].strip('`')]=v
        parameter_order=resolver.definition(n.lower()+'_lookback')[0]
        assert set(defaults)=={x[0] for x in parameter_order},n
        args=[defaults[name] for name,typ in parameter_order]
        row={'id':r['id'],'name':n,'default_inputs':defaults,'default_parameter_source':{'path':str(TECH/'sources/pinned/ta_codegen/input'/n.lower()/(n.lower()+'.yaml')),'sha256':hashlib.sha256((TECH/'sources/pinned/ta_codegen/input'/n.lower()/(n.lower()+'.yaml')).read_bytes()).hexdigest()},'configuration':{'unstable_all_ids':0,'auto_stabilization':'OFF','candle_defaults':'all 11 defaults, pinned ta_global.c','source_proof':'settings_and_macro_proof.json'},'scope':'Only the 136 previously-null v4 remaining records; first40 already-known default values reused when dependency arguments match exactly; other arguments expanded as required dependencies','lookback_means':'bars consumed before first output; minimum total input bars=lookback+1','non_default_warning':'Different parameters, MAType, candle settings or unstable/Auto can change result; this is not a universal minimum or numerical convergence claim.'}
        try:
            value,proof=resolver.call(n.lower()+'_lookback',args)
            if value<0:row.update(status='DEFAULT_REJECTED_BY_FIXED_LOOKBACK',lookback=value,minimum_input_bars=None,proof=proof)
            else:row.update(status='RESOLVED_STATIC_METADATA',lookback=value,minimum_input_bars=value+1,proof=proof)
        except Exception as e:row.update(status='UNRESOLVED_STATIC_METADATA',lookback=None,minimum_input_bars=None,reason=f'{type(e).__name__}: {e}')
        if 'proof' in row:
            chain=[];unstable=set();settings=set();ma_branches=[]
            def walk(q):
                chain.append({'function':q['function'],'parameters':q['input_parameters'],'lookback':q['lookback'],'source':q['source_url'],'source_lines':q['definition_lines'],'method':q.get('method','STATIC_EXPRESSION_AND_BRANCH_SUBSTITUTION')})
                unstable.update(m['id'] for m in q['unstable_dependencies']);settings.update(q['setting_references'])
                if q['function']=='ma_lookback':ma_branches.extend(s for s in q['steps'] if 'switch_value' in s)
                for sub in q['calls']:walk(sub)
            walk(row['proof']);row['dependency_proof_chain']=chain;row['inherited_unstable_ids']=sorted(unstable);row['used_setting_constants']=sorted(settings);row['MAType_branches']=ma_branches
            row['derivation_zh']=f"按所列默认输入和配置，静态展开{len(chain)}个Lookback节点；返回Lookback={row['lookback']}，首输出至少需要{row['minimum_input_bars']}根输入。if/MAType分支、整除/取整及子函数值逐步见proof；不表示输出已稳定或算法已数值测试。"
        yaml_path=Path(row['default_parameter_source']['path']);bindings={};current=None;name_line=None
        for number,line in enumerate(yaml_path.read_text().splitlines(),1):
            match=re.match(r'  - name: (optIn\w+)',line)
            if match:current=match[1];name_line=number
            default=re.match(r'    default: (.*)',line)
            if default and current:
                raw=default[1];v=float(raw);assert v==float(defaults[current]),(n,current,raw,defaults[current])
                bindings[current]={'name_line':name_line,'default_line':number,'source_literal':raw,'value':defaults[current]}
        assert set(bindings)==set(defaults),n
        row['default_parameter_source']['bindings']=bindings
        out.append(row)
    payload={'source_commit':SHA,'metadata_only':True,'talib_loaded_or_executed':False,'market_or_factor_tests_run':False,'rows':out}
    (BASE/'default_lookback_supplement.json').write_text(json.dumps(payload,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'counts':dict(Counter(r['status'] for r in out)),'unresolved':[(r['name'],r.get('reason')) for r in out if r['status']=='UNRESOLVED_STATIC_METADATA'],'resolved_values':[(r['name'],r['lookback'],r['minimum_input_bars']) for r in out if r['status']=='RESOLVED_STATIC_METADATA']},ensure_ascii=False))

if __name__=='__main__':main()
