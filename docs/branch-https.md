# Mount-free branch access

Set `branch_https_listen` in the JSON configuration for `mount-rs serve-remote`
to enable the TLS listener, for example `"branch_https_listen":"127.0.0.1:8443"`.
It uses the configured service certificate, key, catalog and authenticator.
The existing QUIC listener can use the same port because it uses UDP.

Send an HTTPS `POST /v1/branches/<partition>/<control-drive>` with
`Authorization: Bearer <token>` and a JSON command in the request body.
The control drive selects the repository. Each command checks its own
drive grants in the current catalog. A sandbox with a file grant can send
file requests through this route without a grant on the control drive itself.

Requests accept up to 4 MiB of JSON. Responses use `Cache-Control: no-store`.
A successful request returns the command result as JSON. Errors return
`{"code":"EAGAIN"}` or another filesystem error code. HTTP 409 includes
revision conflicts, active writers and duplicate names. After a lost
mutation response, read the current head before retrying.

## Give a sandbox access

Create a workload identity at the OIDC issuer trusted by the service.
The operator needs write access to the control drive and read access to
the source.

```json
{
  "action": "fork_provision",
  "control": "admin",
  "source": "primary",
  "name": "agent-42",
  "drive": "job-42",
  "subject": "sandbox-42",
  "permission": "write"
}
```

This forks the published source, creates its incarnation-bound drive
definition and grants the specified subject access under the operator's issuer
policy. Use `"read"` for a read-only sandbox. The response gives the drive
ID, exact head, grant ID and catalog revision. The sandbox takes an expiring
bearer from the OIDC issuer and can use the HTTPS endpoint immediately.
The listener verifies tokens from the configured issuer. It has no signing
authority and the provisioning response contains no bearer token.

Add `"mount_read_only": true` with `"permission": "read"` to make the
published fork revision available immediately over native QUIC on the server
that hosts the branch control route. The response includes
`"native_read_only": true`. Give that drive ID to `mount-rs mount-remote`
with the sandbox's issuer credential and the server's QUIC endpoint. The
mount pins the fork revision even if the branch later changes through the
control plane. The native session supports up to 16 such mounts and each
request checks the live grant. A writable native mount still uses the
gateway's configured checkout and writer lifecycle.

Use `{"action":"revoke_provision","control":"admin","drive":"job-42"}` with
the operator token to remove the provisioned grant. Subsequent requests
evaluate the current grants. Catalog and repository commits use separate
databases. A catalog conflict removes the unpublished fork. After a
coordinator crash or ambiguous storage failure, inspect both the named
branch and catalog before retrying or removing an unbound fork.

## Read or edit a published branch

```json
{"action":"read_file","drive":"job-42","path":"/config.json","offset":0,"length":65536}
```

The response has the pinned `revision` and base64-encoded `bytes` up to
the requested length. Reads are limited to 1 MiB per request.

Send `overwrite_batch` to apply a set of positional edits to existing
files on an idle writable branch. Specify the revision the edits are based on.

```json
{
  "action": "overwrite_batch",
  "drive": "job-42",
  "expected_revision": 7,
  "edits": [
    {"path":"/first","offset":0,"bytes":[65,66]},
    {"path":"/second","offset":0,"bytes":[67]}
  ]
}
```

Each batch accepts up to 128 edits and a combined payload of 1 MiB. The
branch advances once if all edits succeed. A missing file, changed head
or live writer leaves the published revision as it was.

Use `review` to get the source and target revisions and `land_reviewed`
to publish using those exact revisions, mode and options. The HTTPS
endpoint requires the reviewed landing operation.
