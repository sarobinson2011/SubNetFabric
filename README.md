# SubNetFabric 0.1.0 · Ubuntu qualification candidate

Run a client and a replaceable provider on one private workstation. The two VNs exchange one synthetic HTTP item per generation over a narrow application relay. The guest owns the response. The host mediates the request and reply through the existing Multipass execution channel. This establishes a service relationship only. There is no routed connection or exposed host listener.

## Operator

Use Ubuntu 24.04 on the qualified host with Python 3.12, cgroup v2, Multipass/QEMU, nested KVM, working upstream image downloads and the original SubNetN prerequisites. Use a fresh private directory directly under home. Verify the outer ZIP against its detached SHA-256 before extraction. In that directory run once as the ordinary operator.

    umask 077
    sha256sum --strict -c SHA256SUMS
    python3 -IB test_link.py "$PWD/SubNetFabric.pyz"
    python3 -IB SubNetFabric.pyz start "$PWD" --watch

Authorise read-only local inventory if prompted. Admission requires at least four eligible CPUs, 8 GiB plus 256 MiB of available memory, two 24 GiB disks and 1 GiB plus 64 MiB evidence reserve, with collision checks and remeasurement. A refusal is recorded before provisioning. Stop on refusal. The embedded profile requires graduation on 172.27.224.0/19. The checked relationship.json is the only v1 topology. The fixed schema uses JSON Schema const. job_id also identifies the Fabric. One host-wide job runs at a time.

Expect the first decision within a minute of authorisation under normal conditions. Allow 15–30 minutes, subject to load and downloads. Live deadline 90 minutes plus 10 minutes cleanup. Local replay and archive writing follow. Ctrl+C in the watcher leaves the detached worker running. Resume inspection from the same directory.

    python3 -IB SubNetFabric.pyz status "$PWD/job"
    python3 -IB SubNetFabric.pyz watch "$PWD/job"
    tail -n 15 job/.private/runner.log

Keep the entire directory private. Return only job/SubNetFabric-Return.tar.gz and the printed digest. A stopped job is evidence too. Preserve the original return before recovery. After the worker exits, for interrupted jobs with verified owned resources only, use the recovery command below. It uses the original ledger and ownership records and cannot turn a stopped attempt into a qualification.

    python3 -IB SubNetFabric.pyz recover "$PWD/job"

## Offline inspection

    python3 -IB SubNetFabric.pyz plan examples/graduation.json --inventory examples/inventory.json
    python3 -IB SubNetFabric.pyz review "$ARCHIVE" "$SHA"
    python3 -IB SubNetFabric.pyz review-slot "$ARCHIVE" "$SHA" 02

Use the trusted executable and independently supplied digest. Single-slot replay only covers local diagnostics. Full review verifies the combined evidence. Exit 0 indicates completion of the requested operation, 2 a planning refusal or argument error, 1 another error. A successful asynchronous start only means the worker was launched.

## Recovery and scope

Restore the pinned upstream as specified in commission.md. From a clean checkout with Python 3.12 and Git run python3 -IB build.py /absolute/SubNetN-0.1.0-rc2.zip /new/output.zip. Inspect build.py for the complete versioned adapter delta. It verifies the immutable input, embeds the Fabric source commit, binds the contract into the plan, increases admission reserves, installs relationship callbacks and extends the CLI archive and verification. Guest workloads and SubNetN diagnostic semantics remain unchanged.

The observer records, lifecycle events and configuration come from the operator and its guests. Offline review checks consistency, causality and evidence attribution under that trust assumption. A digest protects the supplied bytes once exchanged through a trusted channel. No independent physical attestation, sustained availability, second-host operation or simultaneous three-guest performance is claimed.
