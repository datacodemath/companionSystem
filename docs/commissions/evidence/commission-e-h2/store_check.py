import tempfile
from pathlib import Path
from profile_os.queue_relay import QueueRelayStore
from profile_os.mcp_server import MCPSettings, QueueCallerBinding
from profile_os.queue_http import create_queue_backend_app
root=Path(tempfile.mkdtemp(prefix='e-state-')); now=[1000.0]
s=MCPSettings(queue_db_path=str(root/'queue.sqlite3'),queue_lease_seconds=2,queue_stale_seconds=3)
app=create_queue_backend_app(settings=s,queue_clock=lambda:now[0]); q=app.state.queue_store
assert q.lease_seconds==2 and q.stale_seconds==3
assert {r.path for r in app.routes} >= {'/queue/worker/'+x for x in ('control','claim','ack','status','heartbeat','uncertain','reconcile')}
job=q.principal('alice','yoga','queue_task',{'request_id':'test','task':'fixture'})
claim,=q.worker('yoga','claim',{'version':1,'limit':1})['claims'];now[0]+=3
assert q.worker('yoga','uncertain',{'version':1,'limit':1})['uncertain'][0]['bridge_id']==claim['bridge_id']
q.worker('yoga','reconcile',{'version':1,'bridge_id':claim['bridge_id'],'resolution':'bind_existing','job_id':42})
q.worker('yoga','ack',{'version':1,'bridge_id':claim['bridge_id'],'lease_id':claim['lease_id'],'job_id':42})
q.worker('yoga','status',{'version':1,'bridge_id':claim['bridge_id'],'job_id':42,'snapshot':{'id':42,'priority':5,'state':'done','attempts':1,'result':{'status':'completed'},'finished':now[0]}})
q.worker('yoga','heartbeat',{'version':1,'worker_state':'idle','queued_local':0,'running_local':0})
assert q.worker('yoga','control',{'version':1})['control'] is None
assert q.principal('alice','yoga','get_task',{'job_id':job['job_id']})['state']=='done'
try:q.principal('bob','yoga','get_task',{'job_id':job['job_id']})
except LookupError:pass
else:raise AssertionError('ownership violation')
print('PASS: factory settings, seven route registrations, seven store operations, ownership isolation')
