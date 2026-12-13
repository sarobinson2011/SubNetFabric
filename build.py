"""Build only from a clean checkout and verified upstream ZIP. No downloads."""
import hashlib, json, subprocess, sys, io, zipfile, os
from pathlib import Path
os.umask(0o077)
root=Path(__file__).resolve().parent
def git(*a):
    return subprocess.check_output(['git','-C',root,*a]).strip()
def sha(b):
    return hashlib.sha256(b).hexdigest()
def check(ok,why):
    if not ok: raise ValueError(why)
def pack(files):
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w') as z:
        for k,b in sorted(files.items()):
            info=zipfile.ZipInfo(k)
            info.create_system=3
            info.external_attr=0o100600<<16
            z.writestr(info,b)
    return buf.getvalue()
def build(upstream):
    check(not git('status','--porcelain'),'dirty tree')
    rev=git('rev-parse','HEAD').decode()
    def get(name):
        return subprocess.check_output(['git','-C',root,'show',rev+':'+name])
    raw=upstream.read_bytes()
    pin='fada373e932b3f2a387a93e19bec6a732266bce6bf458a0ec112ad86a29e1e96'
    check(sha(raw)==pin,'wrong upstream ZIP')
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        release={n:z.read(n) for n in ['examples/inventory.json','examples/graduation.json']}
        pyz=z.read('SubNetN.pyz')
    check(sha(pyz)=='c186a8b5fae078f13cb1d502955a86f0f2145fc90ff9cb73f542e2c6f23031b0','wrong upstream app')
    with zipfile.ZipFile(io.BytesIO(pyz)) as z:
        app={n:z.read(n) for n in z.namelist()}
    def edit(name,old,new):
        b=app[name]
        check(b.count(old.encode())==1,'upstream interface mismatch '+old)
        app[name]=b.replace(old.encode(),new.encode())
    for n in ('fabric_guest.py','fabric_review.py','fabric_link.py','fabric_app.py'):
        app[n]=get(n)
    rel=get('relationship.json')
    value=json.loads(rel)
    app['fabric_config.py']=('RELATIONSHIP = '+repr(value)+'\n').encode()
    app['build_info.py']=('SOURCE_COMMIT = '+repr(rev)+'\n').encode()
    app['__main__.py']=b'import n_cli, fabric_link\nfabric_link.install()\nraise SystemExit(n_cli.entry())\n'
    p='n_plan.py'
    edit(p,'from build_info import SOURCE_COMMIT','from build_info import SOURCE_COMMIT\nfrom fabric_config import RELATIONSHIP')
    edit(p,'req, inv = parse_request(request), normalize(inventory)', '''req, inv = parse_request(request), normalize(inventory)
    _check(req["mode"]=="graduation" and req["n"]==3 and req["pool"]=="172.27.224.0/19", "Fabric requires the graduation profile")''')
    edit(p,'"policy": deepcopy(POLICY)', '"fabric_id": job_id, "relationship": deepcopy(RELATIONSHIP), "policy": deepcopy(POLICY)')
    edit(p,'reserve = POLICY["evidence_bytes"]','''reserve = POLICY["evidence_bytes"] + 64 * 2**20
    overhead = 256 * 2**20
    if adding:
        required["memory_bytes"] += overhead''')
    edit(p,'if evidence < reserve:', '''ceilings["memory_bytes"] = max(0, available["memory_bytes"]-overhead)//RESOURCES["memory_bytes"]
    if evidence < reserve:''')
    c='n_cli.py'
    edit(c,'SubNetN-Return.tar.gz','SubNetFabric-Return.tar.gz')
    edit(c,'SubNetN private Ubuntu operator','SubNetFabric 0.1.0 private Ubuntu operator')
    edit(c,"    save(job/'plan.json',plan)","    save(job/'plan.json',plan)\n    save(job/'contract.json',plan['relationship'])")
    edit(c,'    a=parser.parse_args()', '''    a=parser.parse_args()
    import fabric_app
    if a.cmd=='start':
        fabric_app.contract(a.work/'relationship.json')
    elif a.cmd=='plan':
        fabric_app.contract(a.request.parent/'relationship.json')
    elif a.cmd in ('run','_worker'):
        fabric_app.contract(a.job/'contract.json')''')
    edit(c,"    require(set(read(root/'index.json')['files'])<=known", """    known.add('contract.json')
    known.update(k for k in read(root/'index.json')['files'] if k.startswith('fabric/'))
    require(set(read(root/'index.json')['files'])==known""")
    edit(c,'    return result\n\n@contextmanager',"""    import fabric_app
    return dict(fabric=fabric_app.verify(root), graduation=result)

@contextmanager""")
    edit(c,"            outcome='PASS'", """            import fabric_app
            status.update(state='REVIEWING',phase='Fabric replay',last_progress=stamp())
            save(job/'status.json',status)
            save(job/'index.json',index(job,plan))
            fabric_app.verify(job)
            outcome='PASS'""")
    edit(c,'            sha=digest(job/RETURN)',"""            state=read(job/'status.json')
            require(state['state']=='FINISHED','uncommitted status')
            print(json.dumps(state,sort_keys=True),flush=True)
            sha=digest(job/RETURN)""")
    for n,b in app.items():
        if '/' not in n and n.endswith('.py'): compile(b,n,'exec')
    release['test_link.py']=get('test_link.py')
    release.update({'SubNetFabric.pyz':pack(app),'README.md':get('README.md'),'commission.md':get('commission.md'),
        'relationship.json':rel,'examples/relationship.json':rel,
        'schema.json':json.dumps({'$schema':'https://json-schema.org/draft/2020-12/schema','const':value},indent=2).encode(),
        'pins.json':json.dumps(dict(version='0.1.0-rc2',adapter='fabric-v1',source=rev,upstream_zip=pin,
        upstream_commit='db01a53f65bbabb46e90a05bb5206054a439d4e9',contract_sha256=sha(rel)),indent=2).encode()})
    release['SHA256SUMS']=''.join(sha(b)+'  '+n+'\n' for n,b in sorted(release.items())).encode()
    return pack(release)
if __name__=='__main__':
    data=build(Path(sys.argv[1]))
    with Path(sys.argv[2]).open('xb') as f:f.write(data)
    print(sha(data),sys.argv[2])
