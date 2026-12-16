import os
from pathlib import Path
import subprocess

def pytest_collection_modifyitems():
    import test_c3_paired_real_gateway_offline as paired
    for role, base in (
        ("WORKER", "573cfeab48d26ccb1207c018875f072e1e888f3f"),
        ("TRUSTED_EXECUTOR", "67a895f91b8e09a31be8457f5f079fe860613982"),
    ):
        repo = Path(os.environ[f"C3_{role}_REPO"])
        def git(*args):
            return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()
        assert git("rev-parse", "HEAD^") == base
        assert not git("status", "--porcelain", "--untracked-files=no")
        setattr(paired, f"PINNED_{role}_COMMIT", git("rev-parse", "HEAD"))
