"""
FastAPI REST Service for Failure Recovery Engine (E3).
Enables E3 to be deployed and operated as an independent distributed microservice.
"""

from typing import Any, Dict, List, Optional
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel

from failure_recovery_engine.config import RecoveryConfig
from failure_recovery_engine.engine import (
    DownstreamExecutionError,
    FailureRecoveryEngine,
    MalformedEventError,
)
from failure_recovery_engine.models import (
    RecoveryAuditRecord,
    TaskAttemptFailedEvent,
    WorkerUnavailableEvent,
)
from mocks.mock_queue_engine import MockQueueDispatchEngine
from mocks.mock_status_engine import MockResultStatusEngine
from mocks.mock_worker_coordination import MockWorkerCoordinationEngine


def create_app(
    engine: Optional[FailureRecoveryEngine] = None,
) -> FastAPI:
    """Factory creating the FastAPI application with injected or default engine."""
    app = FastAPI(
        title="Failure Recovery Engine (E3) API",
        version="1.0.0",
        description="Coordinates retry policies, task re-queuing with E1, and status updates with E4.",
    )

    if engine is None:
        # Default local standalone instance using mock adapters
        mock_e1 = MockQueueDispatchEngine()
        mock_e4 = MockResultStatusEngine()
        mock_e2 = MockWorkerCoordinationEngine()
        engine = FailureRecoveryEngine(
            queue_engine=mock_e1,
            status_engine=mock_e4,
            worker_engine=mock_e2,
            config=RecoveryConfig(),
        )

    # Attach engine to app state
    app.state.engine = engine

    @app.get("/health", tags=["System"])
    def health_check():
        return {
            "status": "healthy",
            "service": "FailureRecoveryEngine (E3)",
            "config": app.state.engine.config.model_dump(),
        }

    @app.get("/metrics", tags=["Observability"])
    def get_metrics():
        return app.state.engine.metrics.get_summary()

    @app.post(
        "/events/task-attempt-failed",
        response_model=RecoveryAuditRecord,
        status_code=status.HTTP_200_OK,
        tags=["Events"],
    )
    def receive_task_attempt_failed(event: TaskAttemptFailedEvent):
        try:
            return app.state.engine.handle_task_attempt_failed(event)
        except MalformedEventError as me:
            raise HTTPException(status_code=400, detail=str(me))
        except DownstreamExecutionError as de:
            raise HTTPException(status_code=502, detail=str(de))
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.post(
        "/events/worker-unavailable",
        response_model=List[RecoveryAuditRecord],
        status_code=status.HTTP_200_OK,
        tags=["Events"],
    )
    def receive_worker_unavailable(event: WorkerUnavailableEvent):
        try:
            return app.state.engine.handle_worker_unavailable(event)
        except MalformedEventError as me:
            raise HTTPException(status_code=400, detail=str(me))
        except DownstreamExecutionError as de:
            raise HTTPException(status_code=502, detail=str(de))
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.post("/events", tags=["Events"])
    def receive_raw_event(event_payload: Dict[str, Any]):
        try:
            return app.state.engine.handle_raw_event(event_payload)
        except MalformedEventError as me:
            raise HTTPException(status_code=400, detail=str(me))
        except DownstreamExecutionError as de:
            raise HTTPException(status_code=502, detail=str(de))
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.get(
        "/recoveries/{task_id}",
        response_model=List[RecoveryAuditRecord],
        tags=["Audit"],
    )
    def get_task_recoveries(task_id: str):
        return app.state.engine.store.get_recoveries_for_task(task_id)

    @app.get(
        "/recoveries",
        response_model=List[RecoveryAuditRecord],
        tags=["Audit"],
    )
    def get_all_recoveries():
        return app.state.engine.store.get_all_records()

    return app


# Default app instance for uvicorn
app = create_app()
