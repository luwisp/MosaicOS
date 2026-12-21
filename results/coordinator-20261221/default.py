import httpx,subprocess,os,signal,time,json
from pathlib import Path
out=Path(os.environ['W'])
env={k:v for k,v in os.environ.items() if not k.startswith(('DEEPSEEK','OPENAI','MOSAIC_'))}
p=subprocess.Popen(['bash','offline/workbench.sh'],env=env,start_new_session=True,stdout=subprocess.PIPE,text=True,stderr=subprocess.DEVNULL)
try:
 url,_,admin,_,token=p.stdout.readline().split()
 with httpx.Client(base_url=url+'/hub/v1/',headers={'Authorization':'Bearer '+token},trust_env=False) as client:
  res=client.get('coordinator/resources').json()
  print([(s['node'],[(a['name'],a['kind'])for a in s['agents']])for s in res['servers']])
  rows=[]
  for prompt in ['请只给出 19 加 22 的结果。','请先核对订单金额，再写一份日报。']:
   r=client.post('coordinator/runs',json={'prompt':prompt}).json()
   path='coordinator/runs/'+r['run_id']
   if r['status']=='awaiting_confirm': r=client.post(path+'/confirm',json={}).json()
   for i in range(110):
    if r['status']!='running':break
    time.sleep(.15);r=client.get(path).json()
   rows.append(r)
   print(r['status'],[(s['assigned_agent_name'],s['status'],s['error'],s['output'][:22])for s in r['steps']])
 (out/'default.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
finally:
 if p.poll() is None:
  os.killpg(p.pid,signal.SIGINT)
  p.wait(20)
