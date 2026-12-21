import os,json,tempfile,time
from pathlib import Path
from scripts.cluster import Cluster,wait,AGENTS
w=Path(os.environ['W'])
out={}
def save(): (w/'checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2))
def trial():
 with tempfile.TemporaryDirectory() as root:
  c=Cluster(root)
  for key in list(c.env):
   if key.startswith(('DEEPSEEK','OPENAI','MOSAIC_COORDINATOR','MOSAIC_RUN_MODEL')):c.env.pop(key)
  c.env.update(MOSAIC_COORDINATOR_NO_LLM='1', MOSAIC_ADMIT_SEND='1',MOSAIC_DISPATCH='S5')
  def api(path,body=None,**kw):return c.api('b','/hub/v1/'+path,body,**kw)
  base='coordinator/runs'
  def create(prompt,mode=None):
   r=api(base,dict(prompt=prompt,force_mode=mode))
   return base+'/'+r['run_id']
  def done(p):
   return wait(lambda: (r if (r:=api(p))['status']!='running' else None),15)
  def show(k,r):
   out[k]=r;save()
   print(k,r['status'],[(s['assigned_agent_name'],s['status'],s.get('error'),str(s['output'])[:24]) for s in r['steps']])
  try:
   for name in ('core','b','c','d'):c.start(name)
   c.ready()
   path=create('请只给出 19 加 22 的结果。')
   show('default',done(path))
   path=create('先核对三笔订单，再写日报','plan')
   r=api(path); show('preview',r)
   show('cancel',api(path+'/cancel',{}))
   path=create('先处理输入数据，然后汇总输出','plan')
   r=api(path); first=r['steps'][0]['step_id']
   api(path+'/confirm',{'steps':[{'step_id':first,'resources':{'mem_mib':1000000,'gpu_mib':1000000},'required_capabilities':['gpu']}]})
   r=done(path);show('capacity',r)
   print('feasible:',[s['hw_ok'] for s in r['steps'][0]['candidates']])
   path=create('请先核对金额，再汇总日报','plan')
   r=api(path); first=r['steps'][0]['step_id']
   x=api('nodes/c/agents',dict(kind='llm',name='fault',tags=['report'],base_url='http://127.0.0.1:1/v1',model='offline'),admin=True)
   fault=wait(lambda:next((a for a in c.api('b','discover') if a['name']=='fault'),None))
   api(path+'/confirm',{'steps':[{'step_id':first,'assigned_agent':fault['uri']}]})
   r=done(path);show('failure',r)
   assert r['status']=='needs_attention'
   sub=path+'/steps/'+first
   r=api(sub+'/message',dict(text='重新核对一次'));show('followup',r)
   if r['steps'][0]['status']=='failed':
    api(sub+'/continue',{});r=done(path);show('sync_after_failure',r)
   api('nodes/c/agents/fault',admin=True,method='DELETE')
   out['removed']=wait(lambda: not any(a['name']=='fault' for a in c.api('b','discover')))
   save()
  finally:c.close()
trial()
