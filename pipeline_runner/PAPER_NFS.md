# Paper inputs on E2B NFS

The production runner stores approved paper and attachment files on the
project's assigned NFS export and mounts the exact version directory read-only
inside the build VM. It does not put a controller-side paper tar in the stage
request. Audit (`hackCheck`) never receives the paper mount or the NFS network
allowance.

Export `X5_NFS_SERVER` (the server's IPv4 address) and `X5_NFS_EXPORT` (the
absolute path to your assigned export subdirectory) in the controller shell
before starting the runner. These settings also apply to NFS checkpoints.
They are read at process startup. Use `--paper-local` to run without an export.

## Ingest once

`--paper-dir` is staged to NFS by default before the first run. The uploader is
a short-lived, NFS-only storage VM with no agent and no model credentials. It
writes each regular file directly with the E2B files API, not as a tar, into a
scoped staging directory, verifies the release-compatible tree digest, and
atomically renames it to a content-addressed directory. Executable bits are
preserved, read bits are added, and directories are published as `0755` so the
unprivileged stage user can read the tree.

The same operation is available as an explicit entry point:

```bash
python -m pipeline_runner ingest-paper \
  --paper-dir /path/to/approved/paper \
  --paper-id PMC12345678 \
  --template "$X5_E2B_TEMPLATE_ID" --pool pilot --approved-input
```

It prints, for example:

```json
{
  "paper_id": "PMC12345678",
  "paper_nfs": "x5-papers-v1/PMC12345678/<sha256>",
  "paper_nfs_sha256": "<sha256>",
  "verify_contents": true
}
```

Pass that path to later runs with `--paper-nfs <path>` (add
`--paper-nfs-sha256 <sha256>` if the path is not content-addressed). An
ingest-produced path is inside `x5-papers-v1/`, so its tree digest is checked
again after mounting and before the agent starts. A changed NFS tree stops the
run. Re-ingesting the same tree reuses the verified directory without uploading
it again.

## Local fallback

`--paper-local` keeps the old local paper archive flow for offline debugging or
when NFS is unavailable. Do not use it for production runs that are expected to
resume on a replacement VM.

## Isolation

- The ingest VM mounts only the assigned export subdirectory
  (`X5_NFS_SERVER:X5_NFS_EXPORT`), has NFS-only egress, and
  is destroyed after the operation.
- The build VM mounts only the exact paper version directory with
  `ro,nosuid,nodev,noexec`.
- The guest firewall permits only root-created/established NFS flows to that
  server; the stage UID cannot open its own NFS connection. The host network
  allowlist still names only the NFS server, never the public internet.
- External `--paper-nfs` paths are treated as immutable. Use
  `--paper-nfs-verify` when a tree digest can be supplied.
