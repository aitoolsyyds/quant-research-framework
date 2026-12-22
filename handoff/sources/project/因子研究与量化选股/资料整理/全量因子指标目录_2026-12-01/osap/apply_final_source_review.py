import csv,json
from pathlib import Path
OUT=Path(__file__).resolve().parent
fixes=json.loads((OUT/'final_failure_fixes.json').read_text())
for name in ['第四批50项逐项核注.tsv','第五批50项逐项核注.tsv','第六批50项逐项核注.tsv']:
 p=OUT/name
 with p.open() as f:r=list(csv.DictReader(f,delimiter='|'));fields=list(r[0])
 for n in r:
  if n['id'] in fixes:n['failure_case']=fixes[n['id']]
 with p.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=fields,delimiter='|',lineterminator='\n');w.writeheader();w.writerows(r)
p=OUT/'assemble_batch_001.py';s=p.read_text()
s=s.replace("'OScore_q']", "'OScore_q']")
# Capture exact source statements when variable naming differs from df.
s=s.replace("shape='blocked' if isdrop", "shape='blocked' if isdrop")
s=s.replace("'NumEarnIncrease']", "'NumEarnIncrease','sinAlgo','UpRecomm','OScore_q','PS_q','securedind']")
s=s.replace("'PredictedFE','TrendFactor']", "'PredictedFE','TrendFactor','PriceDelayTstat','VolumeTrend','BetaBDLeverage','BetaSquared','DelayAcct','DelayNonAcct','DownsideBeta','AbnormalAccrualsPercent','AccrualQuality','AccrualQualityJune','betaCC','betaCR','betaRC','betaRR','betaNet','BetaDimson','EarningsPersistence','EarningsPredictability','EarningsConservatism','EarningsTimeliness','EarningsValueRelevance','IdioVolCAPM','IdioVolQF','ReturnSkewCAPM','ReturnSkewQF','ResidualMomentum6m']")
needle=" card={"
insert=""" if p and p.is_file() and not code_evidence:
  code_evidence=['\\n'.join(f'{i}: {line}' for i,line in enumerate(text.splitlines(),1) if line.strip() and not line.lstrip().startswith('#'))]
"""
s=s.replace(needle,insert+needle)
# Source I/O field evidence, separate from human semantic inputs.
s=s.replace("'source_evidence_statements':code_evidence", "'input_name_status':'required_inputs列核心依赖，含上游语义别名；精确外部字段及预处理接口以implementation_dependencies和逐行source_evidence_statements为准，未检查不存在原料的真实数据schema。','source_evidence_statements':code_evidence")
p.write_text(s)
