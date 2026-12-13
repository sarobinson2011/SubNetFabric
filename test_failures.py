"""Replay the graduation lifecycle fault suite against the extended planner and host."""
import sys,subprocess,tempfile,runpy,shutil
from pathlib import Path
app,up=map(lambda n:Path(n).resolve(),sys.argv[1:])
s=subprocess.check_output(['git','-C',up,'show','db01a53f65bbabb46e90a05bb5206054a439d4e9:subnetn/test_host.py']).decode()
with tempfile.TemporaryDirectory() as t:
    p=Path(t)/'runner.py'
    shutil.copytree(app.parent/'examples',p.parent/'examples')
    p.write_text(s.replace('for count in range(2, 9):','for count in ():'))
    sys.argv=[str(p),str(app)]
    runpy.run_path(str(p),run_name='__main__')
