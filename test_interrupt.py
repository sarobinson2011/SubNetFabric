"""Injected local fixture errors, with the actual worker lifecycle and Fabric hooks."""
import json, sys, tempfile, subprocess, shutil, runpy
from pathlib import Path
from unittest.mock import patch
app,up=map(lambda n:Path(n).resolve(),sys.argv[1:])
fixture=subprocess.check_output(['git','-C',up,'show','db01a53f65bbabb46e90a05bb5206054a439d4e9:subnetn/test_host.py'])
with tempfile.TemporaryDirectory() as t:
    p=Path(t)/'fixture.py'
    shutil.copytree(app.parent/'examples',p.parent/'examples')
    p.write_bytes(fixture)
    sys.argv=[str(p),str(app)]
    sys.path[:0]=[str(app),str(Path(__file__).resolve().parent)]
    h=runpy.run_path(str(p))
    sys.argv[0]=str(app)
    import n_host, fabric_link, test_link
    fabric_link.install()
    for phase,operation,expected in [('first','deliver',['02','01']),('gap','issue',['01','02']),('replacement','receive',['01','03','02'])]:
        with h['case']('good') as w, test_link.mock_exchange():
            original=fabric_link.invoke
            def interrupt(protocol,argv):
                opt=json.loads(argv[-1])
                pair=opt['pair']
                window='gap' if pair['gap'] else 'first' if pair['generation']==1 else 'replacement'
                if window==phase and opt['op']==operation:
                    raise RuntimeError('simulated interruption')
                return original(protocol,argv)
            with patch.object(fabric_link,'invoke',interrupt):
                try: n_host.run(w.job,w.plan,w.emit)
                except Exception as e:
                    assert 'simulated interruption' in str(e),e
                else: raise AssertionError('accepted interrupted run')
            events=n_host.lines(w.job/'fabric/link.jsonl')
            assert events[-1]['op']==('issue.failed' if phase=='gap' else 'emergency')
            assert not w.resident and w.deletes==expected,w.deletes
            print('PASS interrupted',phase,'no residents, deletion order',expected)
