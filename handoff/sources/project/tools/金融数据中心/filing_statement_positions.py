"""Locate the remaining priority cells, binding statement positions rather than choosing the closest amount."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
import re
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_index import REPORT as INDEX,OUT as STORE,TRACE,SCOPE,state
from filing_statement_prior_check import numeric,POLICY as BASE
from symbol_documents import clean
SCRIPT=Path(__file__)
OUT=WORK/'剩余原件金额对照'/sha(SCRIPT)[:16]
REPORT=OUT/'逐字段.json'
BEFORE=WORK/'目标与自检/季度累计与负成本复查-69f74dc23487.json'
POLICY=dict(BASE,目标='按上轮尚未对照主表的 220 个位置，逐笔读取表头、原币列、显示值与字段引用。原主件之外的报表及管理层调节表单列。',
 范围='按前件、申报号和字段序号确定分母。逐项固定物理行、数值位置和显示单位。包含原表无倍数标注、原文自相矛盾、括号、前期在首列及附注号。',
 输入='完整申报中的主要文件及 USAS 的 99.2 财务报表附件。所选位置在建立索引时用金额搜索辅助定位，因此金额命中只作对照。原表与正文及 XBRL 属同源。',
 判断规则='先读固定列再比较。标题按千或百万转换，未标明倍数的仅按字面保留。成本列负号保留，费用正值作为单独比较，毛损等其他项目不翻号。差异标记必须保留原值及不确定性。',
 修复边界='单位标题、正文解释、修订、历史身份或会计口径证据存在差异时隔离。数值对照不证明主体、准确性、时点或研究可用。',
 独立验收='按原始申报 HTML 事件重新提取行、独立数字解析，逐一核对全键、日期、比较列、原始分区、字段分母、方向、单位和原件内部反例。',
 输出='逐项保存原件、位置、表头、原始及换算金额、同一申报标签和原始版与最新值对照，原始历史值不修改。')
# ordinal, displayed ticker key, zero-based physical row, one-based numeric position including notes, decimal exponent
POSITIONS="""0 BKTI 51 1 3
1 BKTI 95 1 3
2 BALL 34 1 6
4 LBMH 87 1 3
5 LBMH 89 1 3
6 LBMH 85 1 3
7 LBMH 582 1 3
8 LBMH 584 1 3
9 LBMH 580 1 3
10 LBMH 85 1 3
11 LBMH 87 1 3
12 LBMH 83 1 3
13 LBMH 90 1 3
14 LBMH 92 1 3
15 LBMH 88 1 3
17 FUL 17 1 3
18 FUL 19 1 3
22 SLNH 333 1 3
23 SLNH 81 1 3
26 NEON 90 1 3
27 NEON 91 1 3
28 NEON 89 1 3
29 NEON 90 1 3
30 NEON 91 1 3
31 NEON 89 1 3
32 LUV 71 1 6
33 LUV 72 1 6
34 GBR 111 1 3
35 GBR 303 1 3
36 GBR 109 1 3
37 GBR 109 1 3
38 GBR 323 1 3
39 GBR 111 1 3
40 GBR 109 1 3
41 GBR 105 1 3
42 GBR 271 1 3
43 GBR 104 1 3
44 SOFT 103 1 3
45 SOFT 96 1 3
46 SOFT 104 1 3
47 SOFT 97 1 3
48 SOFT 221 1 3
49 SOFT 213 1 3
50 SOFT 98 1 3
51 SOFT 109 1 3
52 SOFT 111 1 3
53 SOFT 327 1 3
54 SOFT 319 1 3
55 SOFT 110 1 3
56 SOFT 103 1 3
57 SOFT 115 1 3
58 SOFT 108 1 3
59 SOFT 110 1 3
63 SORL 122 1 0
64 SORL 310 1 0
65 SORL 117 1 0
66 RAVE 55 1 3
67 RAVE 49 1 3
68 RAVE 48 1 3
69 RAVE 276 1 3
70 RAVE 51 1 3
71 RAVE 50 1 3
72 RAVE 48 1 3
73 RAVE 308 1 3
74 RAVE 52 1 3
77 ATO 143 1 3
78 ATO 145 1 3
79 TIN 103 1 6
80 TIN 103 1 6
81 TIN 652 1 6
82 TIN 106 1 6
83 TIN 105 1 6
84 TIN 104 1 6
85 TRT 110 3 3
86 TRT 102 3 3
87 DFZ 100 1 3
88 TBI 105 1 3
89 BXG1 114 2 3
91 PARR 97 1 3
92 TORM 358 1 3
93 TORM 359 1 3
96 TBACQ 31 1 3
97 TBACQ 32 1 3
99 GNTA1 97 1 3
100 GNTA1 98 1 3
101 GNTA1 101 1 3
102 GNTA1 104 1 3
103 SHOE 86 1 3
104 SHOE 87 1 3
105 ARTX 498 1 0
106 ARTX 496 1 0
109 TXCCQ 81 1 3
110 TXCCQ 75 1 3
111 OMCC 79 1 0
112 OMCC 77 1 0
113 NORD 82 1 3
114 NORD 83 1 3
115 AVDL 800 3 3
116 WHLM 102 1 3
117 WHLM 103 1 3
118 CLWT 626 1 3
119 CLWT 549 1 3
120 CLWT 590 1 3
121 CLWT 544 1 3
122 AMBTQ 74 2 3
123 AMBTQ 75 2 3
124 AMBTQ 73 2 3
125 IESC 152 1 3
126 IESC 149 1 3
129 IESC 385 1 3
130 IESC 382 1 3
136 CTFO 83 1 0
137 INVT 140 1 3
138 INVT 141 1 3
139 INVT 139 1 3
140 CEMI 88 1 0
141 CEMI 90 1 0
142 CEMI 86 1 0
143 AGEN 83 1 0
144 AGEN 84 1 0
145 AGEN 84 1 0
146 PNX 92 1 6
147 ESESQ 308 1 0
148 PLUR 90 3 3
149 PLUR 91 3 3
150 PLUR 89 3 3
164 CHBT 80 1 0
165 USAS 94 1 3
166 OTEL 98 2 0
167 RLOGQ 88 1 3
168 DBI 83 1 3
169 EFUT1 582 3 0
170 EFUT1 526 3 0
173 FSR2 99 1 3
174 FSR2 99 1 3
175 FSR2 739 1 3
176 FSR2 97 1 3
177 CXDC 87 1 0
180 SPR 50 1 6
181 SPR 48 1 6
183 SPR 318 1 6
184 SPR 316 1 6
185 SPR 20 1 6
186 SPR 18 1 6
187 AROC 573 1 3
188 AROC 600 1 3
189 LULU 85 1 3
190 LULU 87 1 3
191 LULU 84 1 3
192 RVM 88 1 3
193 RVM 84 1 3
194 RVM 81 1 3
195 RVM 69 1 3
196 RVM 67 1 3
197 NRTSF 78 1 3
198 NRTSF 440 1 3
199 CRMD 426 1 0
200 CRMD 84 1 0
201 CRMD 87 1 0
202 CRMD 87 1 0
203 CRMD 481 1 0
204 CRMD 80 1 0
205 CRMD 84 1 0
206 CRMD 71 1 0
207 CRMD 357 1 0
208 CRMD 72 1 0
209 CRMD 63 1 0
210 CRMD 75 1 0
211 CRMD 241 1 0
212 FBIO 654 2 3
213 IMPLQ 75 1 3
215 ORGS 70 1 3
216 ORGS 71 1 3
217 ORGS 69 1 3
218 ORGS 98 1 3
219 ORGS 99 1 3
220 ORGS 97 1 3
221 ORGS 84 1 3
222 ORGS 85 1 3
223 ORGS 83 1 3
247 GRPN 623 3 3
248 VIVS 76 1 0
255 CIMG 43 1 0
256 CIMG 44 1 0
257 CIMG 42 1 0
258 CIMG 78 1 0
259 CIMG 79 1 0
260 CIMG 77 1 0
261 TROX 418 1 6
264 NSLPQ 736 1 3
265 NSLPQ 465 1 3
266 NSLPQ 465 1 3
267 LGMK 138 1 0
268 YGYI 94 1 3
269 YGYI 142 1 3
271 PKST 78 1 0
272 NTBLQ 87 1 3
275 BW 268 1 3
276 BW 358 1 3
277 BW 415 1 3
278 IMTE 59 1 0
279 IMTE 662 1 0
284 NEXA 2024 2 3
285 NEXA 2601 2 3
286 NEXA 2800 2 3
287 CEPU 2613 2 3
297 BGLC 94 1 0
298 BGLC 470 1 0
299 BGLC 94 1 0
300 BGLC 83 1 0
301 AFYA 1412 2 3
303 UPC 794 1 3
304 UPC 795 1 3
305 UPC 793 1 3
306 GSUN 591 1 3
307 GSUN 592 1 3
308 GSUN 590 1 3
312 SWVL 717 1 0
313 BMHL 525 3 3
314 BMHL 523 4 3"""
NOTES={147,187,188,264,265,266,275,276,277,278}
def phase(n):
    if n==165:return 'FINANCIAL_EXHIBIT'
    if n in NOTES:return 'OTHER_TABLE'
    return 'STATEMENT'
def exception(k,ref):
    b=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[4]
    check(b'<FILENAME>usas_ex992.htm' in b[:256] and b'<TYPE>EX-99.2' in b[:256],k)
    html=b.split(b'<TEXT>')[1].split(b'</TEXT>')[0].decode()
    rows=[];end=0
    for m in re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',html):
        rows.append([m.start(),m.end(),clean(m[1]),clean(html[end:m.start()])]);end=m.end()
    return rows
def get_positions():
    mapping={}
    for l in POSITIONS.splitlines():
        n,s,i,c,e=l.split()
        check(int(n) not in mapping,'重复位置')
        mapping[int(n)]=(s,int(i),int(c),int(e))
    return mapping
def run():
    guard(OUT,4<<30)
    check(sha(BEFORE)=='6d459d0d44dfcdd597b55d787f415eb28a7afa1b11fc3f8361e2f1c98d189ee6','断点')
    prev=read(BEFORE)
    check(all(prev['evidence'][str(p)]==sha(p) for p in (INDEX,TRACE,SCOPE)),'源件')
    d=read(TRACE);idx=read(INDEX)['files'];tasks=read(SCOPE)['tasks']
    positions=get_positions();groups=defaultdict(list)
    check(sorted(positions)==prev['summary']['todo_ordinals'] and len(positions)==220,'分母')
    for n in positions:groups[d['fields'][n]['acc']].append(n)
    docs={};counts=Counter()
    for k,ordinals in groups.items():
        ref=d['docs'][k]['ref']
        check(sha(Path(ref['path']))==ref['digest'] and sha(STORE/(k+'.json.gz'))==idx[k]['file'],'申报')
        rows=exception(k,ref) if ordinals==[165] else state(k)['rows']
        cases=[];t=tasks[k]
        for n in ordinals:
            v=d['fields'][n];sym,i,col,e=positions[n]
            check(v['ordinal']==n and sym==v['key'][0] and t['cik']==v['cik'] and t['reportDate']==v['key'][3]
                  and t['filingDate']==v['key'][2] and n in d['pending'][k],'键 '+str(n))
            row=rows[i];line=row[2]
            h=' '.join(a for r in rows[max(0,i-38):i] for a in r[3:1:-1] if a)+' '+row[3]
            h=h[-1500:].strip()
            year='2010' if n==81 else v['key'][3][:4]
            check(year in h and (e!=6 or 'million' in h.lower()) and
                  (e!=3 or re.search(r"(?i)thousand|[’']000|000[’']|ARS 000",h)),str(n)+' 标题')
            value=numeric(line)[col-1]
            shown=value*10**e
            economic=abs(shown) if v['key'][4]=='cor' else shown
            if economic==v['ar']:match='AR_DISPLAY_NEG_COST' if shown!=economic else 'AR'
            elif economic==Decimal(v['xml']):match='TAG'
            else:match='OTHER'
            counts[match]+=1
            cases.append(dict(ordinal=n,key=v['key'],security_id=v['security_id'],currency=v['currency'],begin=v['begin'],
              row=i,span=row[:2],column=col,source=phase(n),header=h,line=line,scale=10**e,display=str(value),
              literal=str(shown),expense_comparison=str(economic),match=match,ar=v['ar'],xml=v['xml'],mr=v['mr'],eligible=False))
        docs[k]=dict(ref=ref,name='usas_ex992.htm' if ordinals==[165] else d['docs'][k]['name'],cases=cases)
    check(len(docs)==158 and sum(counts.values())==220,'完整')
    result=dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),before=sha(BEFORE),source=sha(TRACE),
         index=sha(INDEX),scope=sha(SCOPE),records=docs,counts=dict(counts),eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(REPORT,result),counts);check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
