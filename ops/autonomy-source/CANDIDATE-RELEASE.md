# Stage a split candidate release offline

Use the existing three-positional-argument staging command in [the production source manifest](MANIFEST.md) to reconstruct the historical release and check its deployed gateway hashes. For a candidate, use the staging tool from the reviewed packaging checkout and supply four full Git commit SHAs. The source checkouts must already contain the pinned objects.

```bash
stage=PACKAGING_CHECKOUT/ops/autonomy-source/stage-vps-release.sh
bash "$stage" --candidate \
  --gateway PLATFORM_CHECKOUT ee3a86b1582b5d192a3054124f46cb0a0f18224f \
  --vps-executor-source TASK_SYSTEM_CHECKOUT 7811bfb547d31107c18544e1ae66ffbf7e0b6191 \
  --worker TASK_SYSTEM_CHECKOUT 321036715857ec89655c603d44868df054e508ae \
  --trusted-executor TASK_SYSTEM_CHECKOUT 67a895f91b8e09a31be8457f5f079fe860613982 \
  --output ./candidate-release
```

The gateway app contains the pinned `profile_os/` and `ops/` trees. Set `AUTONOMY_EXECUTOR_SOURCE` to the absolute path of `candidate-release/source/task-system` if qualifying the staged gateway in an isolated environment. The gateway uses this role to locate `io_models.py` and the vendored executor contracts in `profile_os/autonomy_pilot.py`. The two files at `7811bfb5` match their blobs at the candidate worker pin. The Yoga agent and coordinator use `source/worker`, and the trusted executor and turn-broker unit come from `source/trusted-executor`.

Each role has a deterministic `tar.gz` under `archives/`. The staging tool checks every archive entry against the pinned Git path, file mode and blob identity before recording SHA-256 digests of the archives and extracted files. It rejects missing entries, export-filtered or rewritten files, symlinks and submodules. The manifest records each full commit, tree ID, archive and staged location. It also inventories all directories and files. Staging requires a new output directory and removes partial output on errors.

Record the printed SHA-256 of `release-manifest.json` in the reviewed release record, separately from the package. Verify with that recorded digest after transfer or before consuming the staged files.

```bash
bash "$stage" --verify ./candidate-release REVIEWED_MANIFEST_SHA256
```

Verification checks the manifest against the supplied digest, then checks the complete staged inventory, file modes and SHA-256 digests. Source revision authenticity depends on obtaining the pins from the reviewed source record and fetching their Git objects from the owning repositories before staging. The tool performs offline assembly and verification. Host provisioning and activation remain separate.

## Split publication permissions

For gateway revisions shipping [paired-revisions.json](paired-revisions.json), the candidate builder and verifier require both recorded role commits. The older worker preflight rejects the split grant. With a legacy worker and executor, the executor can request write access before the gateway denies publication. Review and requalify both sides together before updating the pins. Historical releases remain reproducible and carry no new compatibility verdict.

This check covers package composition only. Keep admission fenced throughout changes and rollback, verify the active processes use the exact packaged roles, and obtain independent release approval before reopening. Never combine a v2 gateway with the preceding pair during a rolling update.

The coordinated cutover verifies the same pair from each pinned gateway Git tree before contacting the controller. It repeats source verification before applying the candidate and before restoring a changed release. The cutover role named `executor` corresponds to `trusted-executor` in the package. A clean checkout at a valid remote ref alone cannot establish compatibility. Older gateways without a pairing file still need separate compatibility review.
