# Recover SubNetFabric v0.1.0 offline

The tagged repository is a recovery snapshot. Use the original development history for builds. The snapshot includes the pinned SubNetN package so a build requires no network access. Use Git and Python 3.12 in a clean private directory.

From the snapshot root run the following. The recovered source and output must not already exist.

```bash
set -eu
umask 077
sha256sum --strict -c recovery/SHA256SUMS
git clone -q -b main "$PWD/recovery/SubNetFabric-source.bundle" ../fabric-build
git -C ../fabric-build fsck --full --strict
test "$(git -C ../fabric-build rev-parse HEAD)" = 3e2130ad669d3244c68c1bb26ec92411543169cd
python3 -IB ../fabric-build/build.py recovery/SubNetN-0.1.0-rc2.zip ../SubNetFabric-0.1.0-rc2.zip
echo 'e1adfdeb85af2755fb67d7d29d6551c29f5c35e056dee1cc6ce2b47fce08f9ce  ../SubNetFabric-0.1.0-rc2.zip' | sha256sum --strict -c -
```

The qualified deliverable retains the RC2 filename. GitHub automatically generated archives contain the snapshot. For the operator package use the release asset or the verified build above. Live evidence is retained separately.
