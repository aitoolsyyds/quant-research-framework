"""Artificial infrastructure probe only, no data provider/model or real prices."""
from pathlib import Path
import json,os,sys,traceback,importlib.metadata,datetime
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;P=H/'recorder_probe_v1'
P.mkdir(exist_ok=False);os.chdir(P)
uri='sqlite:///'+str(P/'tracking.sqlite')
os.environ['MLFLOW_TRACKING_URI']=uri;os.environ['MLFLOW_REGISTRY_URI']=uri
os.environ['GIT_CEILING_DIRECTORIES']=str(H)
os.environ['MLFLOW_ENABLE_SYSTEM_METRICS_LOGGING']='false'
# This process must never contact a remote tracking/server or source repository.
network=[]
def audit(event,args):
 if event=='socket.connect':network.append(repr(args));raise RuntimeError('LOCAL_RECORDER_PROBE_NETWORK_FORBIDDEN')
sys.addaudithook(audit)
result={'status':'STARTED_ARTIFICIAL_LOCAL_RECORDER_PROBE','tracking_uri':uri,'cwd':str(P),'real_price_rows':0,'model_training':False,'installed':{n:importlib.metadata.version(n)for n in ['pyqlib','mlflow']},'git_discovery_ceiling':str(H)}
try:
 import mlflow
 from qlib.workflow import QlibRecorder
 from qlib.workflow.expm import MLflowExpManager
 manager=MLflowExpManager(uri=uri,default_exp_name='ARTIFICIAL_C_RSI_V3_INFRA_ONLY')
 recorder=QlibRecorder(manager)
 with recorder.start(experiment_name='ARTIFICIAL_C_RSI_V3_INFRA_ONLY',recorder_name='no_market_data',uri=uri):
  recorder.log_params(origin='ARTIFICIAL_INFRASTRUCTURE_ONLY',real_price_rows=0,formula_values=0)
  recorder.save_objects(infrastructure_probe={'origin':'ARTIFICIAL_INFRASTRUCTURE_ONLY','real_price_rows':0})
  rid=recorder.get_recorder().id
 client=mlflow.tracking.MlflowClient(tracking_uri=uri);run=client.get_run(rid)
 assert run.data.params['origin']=='ARTIFICIAL_INFRASTRUCTURE_ONLY'and run.data.params['real_price_rows']=='0'
 artifact=run.info.artifact_uri
 from urllib.parse import urlparse,unquote
 parsed=urlparse(artifact);assert parsed.scheme in ('','file')and Path(unquote(parsed.path)).resolve().is_relative_to(P)
 result.update(status='PASS_QLIB097_MLFLOW318_LOCAL_SQLITE_RECORDER_COMPATIBILITY',run_id=rid,run_status=run.info.status,actual_artifact_uri=artifact,params_readback=run.data.params,artifact_names=[a.path for a in client.list_artifacts(rid)],source_capture='git parent discovery bounded inside dedicatedC probe; source code capture from project not performed')
except Exception as ex:
 result.update(status='ISSUES_LOCAL_RECORDER_COMPATIBILITY_NOT_A_NUMERIC_BLOCKER',error=repr(ex),traceback=traceback.format_exc())
result.update(network_attempts=network,at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),numeric_run_unchanged=True)
(H/'local_recorder_compatibility.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(result,ensure_ascii=False,indent=2))
