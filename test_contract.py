import sys, tempfile, json, copy, hashlib, subprocess
from pathlib import Path
app=Path(sys.argv[1]).resolve()
sys.path.insert(0,str(app))
sys.argv[0]=str(app)
import n_plan as p, fabric_app, n_cli
from fabric_config import RELATIONSHIP
ex=app.parent/'examples'
req=n_cli.read(ex/'graduation.json')
inv=n_cli.read(ex/'inventory.json')
pin=hashlib.sha256(app.read_bytes()).hexdigest()
def reject(fn,*args):
    try: fn(*args)
    except (ValueError,KeyError): return
    raise AssertionError('accepted invalid fixture')
with tempfile.TemporaryDirectory() as d:
    f=Path(d)/'relationship.json'
    for keys,val in [(('client','vn'),'VN-02'),(('client','slot'),'01'),(('provider','generations',1,'generation'),1),
                     (('service','initiator'),'VN-02'),(('service','path'),'/other'),(('states',),['enabled']),
                     (('service','requests_per_generation'),True),(('unknown',),42)]:
        m=copy.deepcopy(RELATIONSHIP)
        a=m
        for k in keys[:-1]: a=a[k]
        a[keys[-1]]=val
        f.write_text(json.dumps(m))
        reject(fabric_app.contract,f)
    f.write_text('{"client":1,"client":2}')
    reject(fabric_app.contract,f)
    del m['client']
    f.write_text(json.dumps(m))
    reject(fabric_app.contract,f)
    proc=subprocess.run([sys.executable,'-IB',app,'start',d],capture_output=True)
    assert proc.returncode==1 and b'contract' in proc.stderr and not (Path(d)/'job').exists(),proc
plan=p.offline(req,inv,pin)
p.validate(plan)
assert plan['relationship']==RELATIONSHIP and plan['fabric_id']==plan['job_id']
plan['relationship']['client']['vn']='other'
reject(p.validate,plan)
for k,v in [('mode','simultaneous'),('n',True),('pool','172.28.0.0/19')]:
    reject(p.offline,dict(req,**{k:v}),inv,pin)
for count in (1,2):
    for key,required in [('available_memory_bytes',count*4*2**30+256*2**20),('eligible_cpu',count*2),
                         ('storage_free_bytes',count*24*2**30+2**30+64*2**20)]:
        for offset in (-1,0):
            data=copy.deepcopy(inv)
            data['resources'][key]=required+offset
            report=p.capacity(data,2-count,count)
            assert report['result']==('PASS' if offset==0 else 'BLOCKED'), report
print('PASS admission boundaries, plan drift, wrong direction, role, generations, schema, early refusal')
