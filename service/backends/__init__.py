"""Backend abstractions for the local and distributed production modes.

Importing this package must stay dependency-free: concrete PostgreSQL, RabbitMQ,
Redis and MinIO drivers are imported lazily inside the factory functions in
:mod:`service.backends.protocols`, never at module import time. This keeps the
default ``AUDIT_BACKEND=local`` mode runnable without installing the optional
``requirements-distributed.txt`` packages.
"""

from service.backends.protocols import (
    CircuitBreakerProtocol,
    EventBus,
    JobCommandService,
    MaterialStore,
    Repository,
    SharedCoordination,
    TaskBroker,
    build_event_bus,
    build_material_store,
    build_repository,
    build_shared_coordination,
    build_task_broker,
)

__all__ = [
    "CircuitBreakerProtocol",
    "EventBus",
    "JobCommandService",
    "MaterialStore",
    "Repository",
    "SharedCoordination",
    "TaskBroker",
    "build_event_bus",
    "build_material_store",
    "build_repository",
    "build_shared_coordination",
    "build_task_broker",
]
