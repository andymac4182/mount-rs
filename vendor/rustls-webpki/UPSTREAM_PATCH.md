# AWS-LC-only WebPKI manifest

The source and license are unchanged from the crates.io archive
for rustls-webpki 0.103.17 (SHA-256
`e3a0760a887c14823fca5a1c970b01d47c328c696c0c64829d1df50e8f853fd5`).

Cargo 1.95 locks the optional Ring package through the upstream
`alloc = ["ring?/alloc", "pki-types/alloc"]` even when the resolved build
selects only AWS-LC. This manifest drops the Ring dependency, feature and
weak feature reference. The check-cfg entry recognizes the disabled branches
in the unmodified source. Upstream development targets are omitted.

On Rustls updates, try removing the patch from every consuming workspace
first. If it is still needed, refresh from the new verified crate archive
and reapply only the manifest changes. Run scripts/check-lockfiles.sh and
the transport tests. Cargo patches do not propagate to downstream workspaces.
