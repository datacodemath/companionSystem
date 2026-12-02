from __future__ import annotations

from profile_os.autonomy_runtime import create_isolated_gateway_app
from profile_os.mcp_server import MCPSettings


class Service:
    native_adapter = object()


def test_isolated_app_shares_one_service_for_operator_broker_and_worker_routes():
    service=Service()
    app=create_isolated_gateway_app(service=service,canonical_task_model=object(),
        canonical_output_model=object(),settings=MCPSettings(auth_required=False),
        worker_grants={},start_outbox_dispatcher=False)
    assert app.state.autonomy_service is service
    assert app.state.autonomy_gateway.service is service
    broker=app.state.autonomy_broker_app
    assert broker.state.autonomy_gateway.service is service
    assert broker.state.autonomy_broker_only is True
    assert any(getattr(route,"path",None)=="/broker" for route in app.routes)
    assert any(getattr(route,"path",None)=="/autonomy-worker/{operation}" for route in app.routes)
