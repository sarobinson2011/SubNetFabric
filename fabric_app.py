"""The fixed v1 topology is a single, typed JSON value."""
import json
from pathlib import Path
from fabric_config import RELATIONSHIP
import n_cli

def contract(path):
    value=n_cli.read(path)
    n_cli.require(n_cli.same(value,RELATIONSHIP),'relationship differs from the qualified contract')
    return value

def verify(root):
    import fabric_review
    contract(root/'contract.json')
    files=n_cli.read(root/'index.json')['files']
    extra={k[7:]:(root/k) for k in files if k.startswith('fabric/')}
    n_cli.require(extra and sum(p.stat().st_size for p in extra.values())<=64*1024**2,'invalid Fabric evidence size')
    base={k:(root/k).read_bytes() for k in files if k!='contract.json' and not k.startswith('fabric/')}
    return fabric_review.review({k:p.read_bytes() for k,p in extra.items()},base)

