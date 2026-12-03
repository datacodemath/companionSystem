#!/usr/bin/env python3
"""Run the Q2 driver against the SUBSTITUTE reference server and write an evidence record.
Usage: python3 tests/q2_acceptance/run_q2_substitute.py OUT.json [fault ...]"""
import json, subprocess, sys
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import test_q2_driver_substitute as t  # noqa: E402

def main():
    out, faults = Path(sys.argv[1]), tuple(sys.argv[2:])
    records = list(t.run(faults).values())
    root = HERE.parents[1]
    head = subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    report = t.q2.summarize(records, mode="SUBSTITUTE_reference_model_not_product_evidence",
                            pins={"gateway_head_at_run": head, "injected_faults": list(faults)})
    out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report["summary"]))

main()
