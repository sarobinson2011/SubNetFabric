# Reproduction

On Linux use a private temporary directory and Python 3.12. Set BASE to the absolute original SubNetN source checkout and APP to the extracted absolute SubNetFabric.pyz path. From the clean Fabric source root run the following.

    python3 offline.py python3 -IB test_contract.py "$APP"
    python3 offline.py python3 -IB test_envelope.py "$APP"
    python3 offline.py python3 -IB test_failures.py "$APP" "$BASE"
    python3 offline.py python3 -IB test_interrupt.py "$APP" "$BASE"
    python3 offline.py python3 -IB test_link.py "$APP" --offline
    python3 offline.py python3 -IB test_integration.py "$APP" "$BASE"

offline.py requires libseccomp.so.2 and denies socket creation and connect in its process tree. The synthetic integration reuses pinned test data builders with simulated clocks, local diagnostic records and a simulated guest exchange. Only returned Ubuntu observations can qualify live behaviour. The upstream lifecycle fault tests run on the Fabric plan without relationship hooks to isolate cleanup behaviour. The link tests use separate local fixtures.

On the Linux workstation, before provisioning, run python3 -IB test_link.py "$APP" with the extracted package. It uses local Unix sockets and the real guest code with a simulated backend denial. The isolated build environment denies socket creation. Its offline mode uses in-memory queues. Neither mode substitutes for a real VM run.
