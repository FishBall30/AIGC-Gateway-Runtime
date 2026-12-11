# Bridge harness development notes — 2026-12-11

These two development runs used a dirty working tree while the gateway and
CutFlow upgrades were being implemented. Their `run.json` files deliberately
record this fact. They are diagnostics, not evidence of a released source SHA.

- `20261211T122727551220+0800-bridge`: failed because the new harness read the
  state key `storyboard`; the existing workflow's actual key is `shots`. The
  workflow itself had completed. Fixed the harness field, without weakening
  the requirement to verify all three fixture shot IDs.
- `20261211T122742397340+0800-bridge`: passed the three-process HTTP bridge,
  strict planner source check, generated media hashes, critic result, complete
  system/user message forwarding, JSON output options and incremental SSE
  arrival check. The upstream is a deterministic local HTTP fixture. No
  external LLM, GPU inference or billing is represented by this result.

The final run is recorded separately after both source checkouts are committed.
Media paths in published workflow results are normalized to
`<temporary-media>`; the files were actually checked and hashed before cleanup.
Run the script again to recreate the media. A persistent interview demo is
created by the CutFlow CLI under its ignored `artifacts/` directory.
