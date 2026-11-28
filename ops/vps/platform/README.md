# VPS release platform source

See [VPS deployment runbook](../DEPLOYMENT_RUNBOOK.md) for normal releases and recovery.

- `platform_api.py` and `service_deployer.py` are the original Yoga sources. Their SHA-256 fingerprints match the installed VPS files recorded in the November 28 audit.
- `release_client.py` is the existing HTTPS client. Its configured bearer can write to either service. Keep its environment file outside Git and use the owner-controlled runner for release submission.
- `installed/` is the nonsecret reference layout derived from the Yoga scripts and checked against the November 28 inventory. Compare it to the authorized host inventory before installing any file. It contains both service policies, the release API unit, the user deployer units, the Quadlets and the tmpfiles entries. Secret, identity and local runtime state files are provisioned by the owner.
- `bootstrap_vps.sh`, `migrate_companions.sh` and `verify_migration.py` are cutover records. Bootstrap writes a canary-only API policy. Migration was a one-time Compose cutover. Use the release API for routine releases.
- `assemble_recovery_image.py` is a one-time offline recovery tool. It checks the cached production manifest, config, and every layer DiffID before appending the application changes from the candidate Git commit.

Run the isolated controller tests with `python3 -m unittest discover -s ops/vps/platform -p 'test_*.py' -v`.
