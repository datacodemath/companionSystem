"""Keep worker-side validation separate from the trusted executor in paired tests."""

import importlib.util
from unittest.mock import patch


def bind_worker_preflight(wiring, worker_repo, trusted_repo):
    import codex_container_execution as executor
    from pathlib import Path

    assert Path(executor.__file__).resolve() == (trusted_repo / "codex_container_execution.py").resolve()
    spec = importlib.util.spec_from_file_location(
        "staged_worker_container_execution", worker_repo / "codex_container_execution.py",
    )
    worker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(worker)
    factory = wiring.build_live_socket_turn_factory

    def build(*args, **kwargs):
        # The factory imports these two functions into its closure. Restore
        # executor globals before running a turn or handling a socket request.
        with patch.multiple(executor, validate_creative_profile=worker.validate_creative_profile,
                            allowed_gateway_tools=worker.allowed_gateway_tools):
            return factory(*args, **kwargs)

    wiring.build_live_socket_turn_factory = build
