"""Reuse fixture builders only from the exact pinned Git source."""
import sys, subprocess, tempfile, shutil, runpy
from pathlib import Path
app, upstream=map(lambda p:Path(p).resolve(),sys.argv[1:3])
source=Path(__file__).resolve().parent
def git(*args):
    return subprocess.check_output(['git','-C',upstream,*args])
pin='db01a53f65bbabb46e90a05bb5206054a439d4e9'
assert git('rev-parse','HEAD').decode().strip()==pin
with tempfile.TemporaryDirectory() as d:
    root=Path(d)
    shutil.copytree(app.parent/'examples',root/'examples')
    for name in ['test_host','test_review','test_integrated']:
        script=git('show',pin+':subnetn/'+name+'.py').decode()
        if name=='test_host':
            script=script.replace('error="denied"','error="[Errno 101] Network is unreachable"')
        if name=='test_integrated':
            script=script.replace('plan=world.plan',"""plan=world.plan
        n_cli.save(job/'contract.json',plan['relationship'])
        import fabric_link, test_link
        fabric_link.install()""").replace('counter.get(gate,60)+1','counter.get(gate,0 if gate=="01" else 400_000_000_000)+100_000_000_000')
            script=script.replace("r.make(job,c,'graduation',fake)", """r.make(job,c,'graduation',fake)
                for log in ('multipass.log','diagnostic.log'):
                    (folder/log).write_text('synthetic fixture only')""")
            script=script.replace("ack['action_id']=action","ack['action_id']=action\n                ack['guest_ns']=counter[gate]+100_000_000_000")
            script=script.replace('assert n_cli.worker(job)==0', 'with test_link.mock_exchange():\n                assert n_cli.worker(job)==0')
            script=script.replace("assert len(result['slots'])","if not args: result=result['graduation']\n                assert len(result['slots'])")
            script=script.replace("        arc=job/n_cli.RETURN","        import test_freview\n        test_freview.test(job)\n        arc=job/n_cli.RETURN")
        (root/(name+'.py')).write_text(script)
    sys.argv=[str(app),str(app)]
    sys.path[:0]=[str(app),str(source)]
    runpy.run_path(str(root/'test_integrated.py'),run_name='__main__')
