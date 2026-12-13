"""Inert synthetic containers only."""
import io,json,sys,tarfile,tempfile,hashlib
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import n_cli as cli
def tar(p,items,link=False):
    with tarfile.open(p,'w:gz',format=tarfile.USTAR_FORMAT) as z:
        for k,v in items:
            info=tarfile.TarInfo(k)
            if link and k=='fabric/item':
                info.type=tarfile.SYMTYPE
                info.linkname='plan.json'
                z.addfile(info)
            else:
                info.size=len(v)
                z.addfile(info,io.BytesIO(v))
with tempfile.TemporaryDirectory() as t:
    f=Path(t)/'a.gz'
    item=('fabric/item',b'synthetic')
    rows=[('index.json',json.dumps({'files':{item[0]:hashlib.sha256(item[1]).hexdigest()}}).encode()),item]
    for i,case in enumerate(('good','missing','extra','duplicate','link','relative','absolute','truncated','trailing','digest','renamed')):
        out=Path(t)/str(i)
        members=dict(missing=rows[:1],extra=rows+[('x',b'')],duplicate=rows+[item],relative=rows+[('../escape',b'')],absolute=rows+[('/invalid',b'')],renamed=rows[:1]+[('fabric/other',item[1])]).get(case,rows)
        tar(f,members,case=='link')
        if case=='truncated':f.write_bytes(f.read_bytes()[:-1])
        if case=='trailing':f.write_bytes(f.read_bytes()+b'x')
        try: cli.extract(f,out,cli.digest(f) if case!='digest' else '0'*64)
        except (ValueError,tarfile.TarError):
            assert case!='good'
        else:
            assert case=='good',case
print('PASS valid envelope and ten archive refusal cases')
