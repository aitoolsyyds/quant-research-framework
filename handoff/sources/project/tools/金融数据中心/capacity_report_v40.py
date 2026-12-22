"""Readable digest of scenario arithmetic, separate from execution or performance claims."""
import csv
from tempfile import TemporaryDirectory
from pathlib import Path
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,METHODS
from verify_capacity_v40 import OUT as V,B,S,C,J,X
CODE=Path(__file__).resolve()
OUT=X/('五榜成交诊断-'+sha(CODE)[:12])
NOTE='开发段 C 级。退市、权益和未成交保留，2021 年起未开封。'
def run(db,td):
    pins={}
    for folder,h in [(V,'c9b9acd77290c810e32643d7922c43962b609ba013e1539e37f0d070ba532077'),
            (B,'ad28894ac78a34804d3bf2d8c3471bf506def93e0695510d30576d84344f90c5'),
            (S,'43a845e5ed062a95ad7469911acd01ced935805bbd2cdf7e093550fde3b42efa'),
            (C,'8d48cf092de60d00edaf0a168fbb4323df16b17950d77e9f848d026e2a06b6c1'),
            (J,'91b77c829b3f3aae94ba6290675af1a8a8bdd75e2fcfc12565d7875696b6c5e8')]:
        meta=folder/'复验.json'
        check(sha(meta)==h,meta)
        pins[str(meta)]=h
        for f,digest in read(meta)['files'].items():
            check(sha(folder/f)==digest,f)
            pins[str(folder/f)]=digest
    def load(p):
        with p.open() as f:return list(csv.DictReader(f))
    def pair(r,a,b):
        return f'{float(r[a]):+.3f} 至 {float(r[b]):+.3f}'
    def idx(p):
        return {(r['scope'],r['method']):r for r in load(p) if r.get('aum','100000')=='100000' and r.get('segment','all')=='all'}
    costs=idx(C/'换仓压力汇总.csv')
    parts=idx(B/'交易量与贡献.csv')
    volume=idx(S/'全日成交压力.csv')
    tails=idx(J/'分解汇总.csv')
    check(len(costs)==len(parts)==len(volume)==len(tails)==10,'coverage')
    md=['# 五榜成交诊断','2015–2020 年｜70 个月、1,508 个交易日｜仅供研究',
      '**原定前 20 只在单边 0.50% 的费用压力情景下都没有显示正优势。** 放宽到前 20% 只作事后探索。毛利／总资产值得优先核查，等权组合对基准交易费用的假设更敏感。',
      '## 三个问题',
      '1. **低成交额股票是否重要？** 毛利／总资产前 20% 每月费前已知差为 +0.224 个百分点，其中 +0.196 来自决策前 20 天平均成交额低于 50 万美元的股票。单列这部分后，其他组的贡献承担原费用只剩 −0.001 至 +0.023 个百分点。',
      '2. **大涨是否解释全部差异？** 组合中有 57 个持有月涨幅至少 50% 的席位，对照池中有 237 个。两边的大涨价格贡献相抵后为 +0.123 个百分点。保留原费用和权重，其他贡献仍有 +0.071 至 +0.095 个百分点。未模拟删股。',
      '3. **能否照开盘价成交？** 十万美元示例下，这一组有 8 笔最低换仓需求超过主行情的全天成交量，另有 49 笔缺少可比成交量。按主行情，2015 年 7 月 1 日 ONVI 新建仓约需 377 股，当日仅记录 83 股。低成交额并不意味着每次都需要大额买卖，原来持有的部分可以留着。开盘可成交数量仍未知。',
      '## 怎么读表',
      '单位为相对同期同池等权对照的平均已知贡献差，长线为每月、短线为每日，均用百分点表示。两边计费时按买卖绝对额各计单边 0.50%，计入已估现金分红和价格漂移。只收选股侧费用时，对照池按零费用计算。平均买卖额为当期资金的百分比，含首次建仓和最后退出。',
      '按每次换仓 10 万美元估算股数。有成交量的两端，选股与对照双方的换仓需求上界均不超过相应全天成交量 10% 时，才归入“较小需求”。下表该列仅汇总这些窗口的贡献，再扣全体原费用。其余窗口保留原权重、单列影响。成交量仅用于事后核查。']
    for scope,title in [('top20','固定前 20 只'),('fifth','事后探索的前 20%')]:
        md.append('## '+title)
        t=['|方法|平均买卖额|双方计费|只收选股侧费用|较小需求贡献减原费用|','|---|---:|---:|---:|---:|']
        v=['|方法|超过全天 10% 的换仓笔数|其中超过全天量|成交量待核笔数|两侧涨幅 ≥50% 的价格贡献差|','|---|---:|---:|---:|---:|']
        for m,label in METHODS.items():
            a,b,c,j=[x[scope,m] for x in (costs,parts,volume,tails)]
            check(abs(float(a['net_lo_pp'])-float(b['net_lo_pp']))<1e-10,'base')
            t.append(f"|{label}|{float(a['traded_lo']):.1f}%–{float(a['traded_hi']):.1f}%|{pair(a,'net_lo_pp','net_hi_pp')}|{pair(a,'free_lo_pp','free_hi_pp')}|{pair(b,'smaller_lo','smaller_hi')}|")
            v.append(f"|{label}|{c['legs10']}|{c['legs100']}|{c['unknown_n']}|{float(j['tail_pp']):+.3f}|")
        md.extend(['\n'.join(t),'下表笔数只计选股侧，按需求下限判断。一笔换仓对应一只股票在一个交易日的净买卖。大涨贡献按榜单和对照双方各自权重计。','\n'.join(v)])
    md+=['## 交易门槛和未解决问题',
       '在原来双方单边 0.50% 的情景上，若只对选股侧每笔买卖再加相同费率，毛利组的月均已知优势约再增加 0.63 至 0.77 个百分点的费率才会耗尽。等权组合只能再承受约 0.13 至 0.17 个百分点。两者均指探索的前 20%，只估算盈亏平衡费率，不代表经纪商报价。',
       '毛利探索组 57 个大涨席位中，55 个两端均有同码正量成交报送，22 个两端都有偏差在 1% 内的另一来源开盘参照。LIVE 入场和 ONVI 观察终点分别至少需当日记录量的 75.8% 和 19.0%。CELH 的主行情涨幅约 87.79%，另一个来源按不同请求口径为 88.78% 至 89.16%，价格基数有差异。保留疑点，未替换原值。',
       '区间只反映换手费用的不确定性，估算换手时假设未核头寸期末合计不超过对应期初两倍。取消这一上限时，两条探索组的已知净贡献差区间均跨零。真实未成交、未知收益、退市权益、开盘深度、历史资格和独立验证仍未解决。没有根据这些结果修改选股。',
       '## 复算依据',
       '两种算法在同一批输入上核对了 2,490,063 条股票期次、6,452 个方法范围期次组合，25,808 项汇总误差均小于 10⁻¹⁰。独立计算只核实算法，不能证明数据源无误。']
    md.append(' · '.join('['+name+'](../'+folder.name+'/'+f+')' for name,folder,f in [
        ('逐组权重',B,'逐组权重.csv'),('资金规模',S,'全日成交压力.csv'),('重点换仓',S,'十万美元重点换仓.csv'),
        ('大涨席位',S,'大涨两端核查.csv'),('成本情景',C,'换仓压力汇总.csv'),('复算回执',V,'复验.json')]))
    (td/'五榜成交诊断.md').write_text('\n\n'.join(md)+'\n')
    return pins,dict(tables=4,methods=5,scopes=2)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

