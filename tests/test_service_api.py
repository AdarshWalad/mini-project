"""
Tests for the FastAPI REST Service layer of Failure Recovery Engine (E3).
"""

from datetime import datetime, timezone
from starlette.testclient import TestClient

from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import FailureRecoveryEngine
from failure_recovery_engine.service import create_app
from mocks.mock_queue_engine import MockQueueDispatchEngine
from mocks.mock_status_engine import MockResultStatusEngine
from mocks.mock_worker_coordination import MockWorkerCoordinationEngine


def test_rest_api_endpoints():
    mock_e1 = MockQueueDispatchEngine()
    mock_e4 = MockResultStatusEngine()
    mock_e2 = MockWorkerCoordinationEngine()
    cfg = RecoveryConfig(sqlite_db_path=":memory:")
    engine = FailureRecoveryEngine(mock_e1, mock_e4, mock_e2, cfg)

    app = create_app(engine)
    client = TestClient(app)

    # 1. Health check
    res_health = client.get("/health")
    assert res_health.status_code == 200
    assert res_health.json()["status"] == "healthy"

    # 2. Metrics endpoint
    res_metrics = client.get("/metrics")
    assert res_metrics.status_code == 200
    assert "events_received" in res_metrics.json()

    # 3. Post task attempt failed event
    event_payload = {
        "event_id": "api-evt-01",
        "event_type": "task.attempt_failed",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "task_id": "task-api-100",
        "worker_id": "worker-api-1",
        "assignment_id": "assign-api-1",
        "attempt_number": 1,
        "failure": {
            "code": "EXECUTION_TIMEOUT",
            "message": "Timed out",
            "retryable": True,
        },
        "correlation_id": "corr-api-1",
    }

    res_post = client.post("/events/task-attempt-failed", json=event_payload)
    assert res_post.status_code == 200
    data = res_post.json()
    assert data["outcome"] == "REQUEUED"
    assert data["task_id"] == "task-api-100"
    assert data["next_attempt"] == 2

    # 4. Query recoveries for this task
    res_rec = client.get("/recoveries/task-api-100")
    assert res_rec.status_code == 200
    recs = res_rec.json()
    assert len(recs) == 1
    assert recs[0]["task_id"] == "task-api-100"

    # 5. Post malformed event -> 422 Unprocessable Entity
    res_bad = client.post(
        "/events/task-attempt-failed",
        json={"event_id": "bad", "event_type": "task.attempt_failed"},
    )
    assert res_bad.status_code in (400, 422)
