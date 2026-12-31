# Automatic branch coordinator replacement

Run one coordinator pod with its complete repository on a durable volume
that can reattach to a replacement node. The StatefulSet recreates
failed pods. A replacement uses the same UDP Service, repository
identity, backing, branches and writer fences.

## Storage and fencing

Use Kubernetes 1.29 or later and a [CSI volume that supports
ReadWriteOncePod](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes).
The volume needs SQLite, file locking and durable flush semantics after
reattachment. Configure automatic node recovery and fencing through the
platform and storage provider. The provider must revoke the old node's
write access before a replacement can mount the volume. This includes a
partition where the old node can still reach storage. Pod access mode
and a process lock alone cannot fence that node.

Use the [PVC example](pvc.example.yaml) with your verified storage class.
Keep one replica. A blocked attachment requires fencing or repair by
the storage platform. Two independent catalog copies, shared NFS and
forced pod deletion do not provide this failover contract. For loss of
the volume, use [checkpoint recovery](../../docs/branch-checkpoints.md).

## Provision and start

1. Populate the PVC before deploying the StatefulSet. Use a temporary
   provisioning pod as UID/GID 10001 and remove it before starting the
   coordinator. Initialize the repository once with `--packed-dir /var/lib/mount-rs/packs`
   and write the access catalog using the [branch hosting guide](../../docs/branch-hosting.md).
   Use `/var/lib/mount-rs/repo` for the repository and
   `/var/lib/mount-rs/access.sqlite3` for the access catalog. Keep local packs
   and local writeback journals on the same PVC. Use packed backing for node
   moves. The SQLite block store binds its authority to a device number,
   inode and auxiliary path. A PVC that reattaches under a different device
   number can be rejected with `ESTALE`.
2. Create the `mount-rs-coordinator-config` Secret in the deployment
   namespace. Start from [coordinator.example.json](coordinator.example.json),
   replace the repository ID, and save it as `coordinator.json`.
   Include the server certificate and key and any pinned JWKS files
   referenced by the config.

   ```sh
   kubectl create secret generic mount-rs-coordinator-config \
     --from-file=coordinator.json --from-file=server.pem --from-file=server.key
   ```

   All coordinators serving this repository must enable the lock.
   Leave the `coordinator.lock` file in place across runs. The kernel
   releases ownership on process exit.
3. Replace the image in [kubernetes.yaml](kubernetes.yaml) with your
   pinned build. Apply the manifest after the provisioning pod stops.
   Point the gateway's existing `source.endpoint` at the regular
   `mount-rs-coordinator` Service's stable IPv4 ClusterIP and UDP port.
   Use a TLS name covered by the server certificate. Gateways outside
   the cluster need equivalent stable UDP routing and TLS configuration.
4. Add top-level `"exit_on_branch_worker_failure": true` to the gateway
   config and use a process supervisor with restart on failure. For
   systemd, use `Restart=on-failure` with `RestartSec=2s` and configure
   the start rate limit to allow retries through lease expiry and volume
   reattachment. The gateway exits when any branch worker reports a
   terminal failure. Put independently managed drives in separate
   gateway processes if they need separate failure handling.

## Lease tuning

A gateway worker can set `"lease_seconds": 12` in its `branch_workers`
entry. Use the same policy on all candidate gateways. A shorter lease
also shortens when a gateway fails closed on a missed renewal, from
up to 15 seconds with the default 30-second lease to 6 seconds with
a 12-second lease. The two-second read trust window stays unchanged.
Measure transient stalls and clock offset between nodes before rolling
out the faster profile. Set it before failure. Restarting a standby
with a shorter lease does not shorten a lease already issued.

## Recovery behavior

The replacement can serve control requests after attaching the volume
and binding the Service port. A gateway restart gets a new writer
generation. The existing lease can delay acquisition after an abrupt
disconnect. Old file handles and unpublished bytes belong to the
failed session. The application supervisor must stop the old
application, start a fresh mount and let the engine recover before
routing queries. Resolve ambiguous commits by application transaction ID.

Run the [process replacement drill](../../tests/branch_hosting/README.md#automatic-coordinator-replacement)
before rollout. For a specific CSI platform, repeat on a disposable
volume across two worker nodes. Power off or isolate the original
node, verify it lost storage access, and confirm the replacement has
the same repository identity and all acknowledged transactions.
Deleting a pod exercises process replacement.
