"""D-004: RabbitMQ topology declaration and Outbox Relay behavior."""

from __future__ import annotations

import asyncio
import json

import pytest

from service.backends.rabbitmq import (
    AUDIT_DIRECT,
    AUDIT_DLX,
    DLQ,
    JOBS_QUEUE,
    POISON_QUEUE,
    RETRY_EXCHANGE,
    RETRY_KEYS,
    RETRY_QUEUES,
    RETRY_TTL_MS,
    BrokerPublishError,
    RabbitMQTaskBroker,
    retry_routing_key,
    topology_specs,
)
from service.outbox_main import OutboxRelay


class FakeRecordedExchange:
    def __init__(self, name):
        self.name = name
        self.messages = []
        self.fail = None

    async def publish(self, message, *, routing_key, mandatory=True):
        assert mandatory is True
        if self.fail == "nack":
            return False
        if self.fail == "return":
            raise RuntimeError("Basic.Return rejected message")
        if self.fail == "timeout":
            await asyncio.sleep(5)
        self.messages.append((message, routing_key))
        return True


class FakeRecordedQueue:
    def __init__(self, name):
        self.name = name
        self.bindings = []
        self.message_count = 3
        self.consumer_count = 1

    async def bind(self, exchange, *, routing_key):
        self.bindings.append((exchange.name, routing_key))


class FakeChannel:
    def __init__(self):
        self.exchanges = {}
        self.queues = {}
        self.options = {}

    async def declare_exchange(self, name, *, type, durable):
        exchange = FakeRecordedExchange(name)
        self.exchanges[name] = exchange
        return exchange

    async def declare_queue(self, name, *, durable, arguments):
        queue = FakeRecordedQueue(name)
        queue.arguments = arguments
        self.queues[name] = queue
        return queue


class FakeConnection:
    def __init__(self):
        self.channel_instance = FakeChannel()
        self.is_closed = False

    async def channel(self, *, publisher_confirms=True, on_return_raises=True):
        self.channel_options = {
            "publisher_confirms": publisher_confirms,
            "on_return_raises": on_return_raises,
        }
        return self.channel_instance

    async def close(self):
        self.is_closed = True


@pytest.mark.asyncio
async def test_topology_declares_priority_poison_and_fixed_ttl_retries():
    specs = {spec.name: spec for spec in topology_specs()}
    assert set(specs) == {
        JOBS_QUEUE,
        DLQ,
        POISON_QUEUE,
        *RETRY_QUEUES.values(),
    }
    jobs = specs[JOBS_QUEUE]
    assert jobs.arguments["x-max-priority"] == 10
    # Broker-side dead letters must never enter the business DLQ directly.
    assert jobs.arguments["x-dead-letter-exchange"] == AUDIT_DLX
    assert jobs.arguments["x-dead-letter-routing-key"] == "job.poison"
    assert jobs.exchange == AUDIT_DIRECT and jobs.routing_key == "job.run"
    for seconds, name in RETRY_QUEUES.items():
        spec = specs[name]
        assert spec.exchange == RETRY_EXCHANGE
        assert spec.routing_key == RETRY_KEYS[seconds]
        assert spec.arguments["x-message-ttl"] == RETRY_TTL_MS[seconds]
        assert spec.arguments["x-dead-letter-exchange"] == AUDIT_DIRECT
        assert spec.arguments["x-dead-letter-routing-key"] == "job.run"
    assert specs[DLQ].exchange == AUDIT_DLX
    assert specs[POISON_QUEUE].exchange == AUDIT_DLX
    assert retry_routing_key(1) == "job.retry.2s"
    assert retry_routing_key(2) == "job.retry.4s"
    assert retry_routing_key(5) == "job.retry.8s"

    connection = FakeConnection()
    broker = RabbitMQTaskBroker(
        "amqp://guest:guest@localhost:5672/",
        connection_factory=lambda url: asyncio.sleep(0, result=connection),
    )
    await broker.declare_topology()
    channel = connection.channel_instance
    assert connection.channel_options == {
        "publisher_confirms": True,
        "on_return_raises": True,
    }
    assert set(channel.exchanges) == {AUDIT_DIRECT, RETRY_EXCHANGE, AUDIT_DLX}
    assert channel.queues[JOBS_QUEUE].arguments["x-max-priority"] == 10
    assert (
        channel.queues[JOBS_QUEUE].bindings[0]
        == (AUDIT_DIRECT, "job.run")
    )
    assert channel.queues[DLQ].bindings == [(AUDIT_DLX, "job.dlq")]
    assert channel.queues[POISON_QUEUE].bindings == [(AUDIT_DLX, "job.poison")]
    await broker.close()


@pytest.mark.asyncio
async def test_publish_is_persistent_confirmed_with_stable_id_and_priority():
    connection = FakeConnection()
    broker = RabbitMQTaskBroker(
        "amqp://guest:guest@localhost:5672/",
        connection_factory=lambda url: asyncio.sleep(0, result=connection),
    )
    await broker.declare_topology()
    message_id = "11111111-1111-4111-8111-111111111111"
    await broker.publish(
        AUDIT_DIRECT,
        "job.run",
        {"job_id": "job-1"},
        message_id=message_id,
        priority=9,
    )
    exchange = connection.channel_instance.exchanges[AUDIT_DIRECT]
    message, routing_key = exchange.messages[0]
    assert routing_key == "job.run"
    assert message.message_id == message_id
    assert message.priority == 9
    assert message.delivery_mode == 2
    assert message.mandatory is True
    assert json.loads(message.body) == {"job_id": "job-1"}

    with pytest.raises(ValueError):
        await broker.publish(
            AUDIT_DIRECT, "job.run", {}, message_id="m", priority=11
        )
    with pytest.raises(ValueError):
        await broker.publish("nope", "job.run", {}, message_id="m")
    with pytest.raises(ValueError):
        await broker.publish(AUDIT_DIRECT, "job.nope", {}, message_id="m")

    exchange.fail = "nack"
    with pytest.raises(BrokerPublishError, match="negative"):
        await broker.publish(
            AUDIT_DIRECT, "job.run", {}, message_id="m-2", priority=0
        )
    exchange.fail = "return"
    with pytest.raises(BrokerPublishError, match="publish failed"):
        await broker.publish(AUDIT_DIRECT, "job.run", {}, message_id="m-3")
    exchange.fail = "timeout"
    broker.publish_timeout = 0.01
    with pytest.raises(BrokerPublishError, match="timed out"):
        await broker.publish(AUDIT_DIRECT, "job.run", {}, message_id="m-4")
    await broker.close()


class FakeOutboxRepo:
    def __init__(self, events):
        self.events = {event["event_id"]: dict(event) for event in events}
        self.calls = []
        self.published = []
        self.retried = []
        self.requeue_expired_return = 0
        self.renewed = []
        self.released = []

    def list_batches(self, limit=1):
        self.calls.append(("list_batches", limit))
        return []

    def requeue_expired_outbox(self, limit=100):
        self.calls.append(("requeue_expired", limit))
        self.requeue_expired_return += 1
        return self.requeue_expired_return

    def claim_outbox_events(self, limit, *, lock_owner, lease_seconds):
        self.calls.append(("claim", limit, lock_owner, lease_seconds))
        claimed = []
        for event in self.events.values():
            if event["status"] != "pending" or len(claimed) >= limit:
                continue
            event["status"] = "publishing"
            event["claim_token"] = "claim-1"
            event["attempts"] += 1
            claimed.append(replace_event(event))
        return claimed

    def renew_outbox_claim(self, event_id, *, claim_token, lease_seconds):
        self.renewed.append((event_id, claim_token, lease_seconds))
        return True

    def release_outbox_claim(self, event_id, *, claim_token):
        self.released.append((event_id, claim_token))
        event = self.events.get(event_id)
        if event is not None and event["claim_token"] == claim_token:
            event["status"] = "pending"
            event["claim_token"] = None
            event["attempts"] = max(0, event["attempts"] - 1)
        return True

    def mark_outbox_published(self, event_id, *, claim_token):
        self.calls.append(("published", event_id, claim_token))
        event = self.events.get(event_id)
        if event is None or event["status"] != "publishing":
            return False
        if event["claim_token"] != claim_token:
            return False
        event["status"] = "published"
        self.published.append(event_id)
        return True

    def mark_outbox_retry(
        self,
        event_id,
        *,
        claim_token,
        error,
        next_available_at,
        max_attempts,
    ):
        self.calls.append(
            ("retry", event_id, claim_token, error, next_available_at, max_attempts)
        )
        event = self.events[event_id]
        outcome = "failed" if event["attempts"] >= max_attempts else "pending"
        event["status"] = outcome
        event["last_error"] = error
        self.retried.append((event_id, outcome, next_available_at))
        return outcome


def replace_event(event):
    class Event:
        pass

    obj = Event()
    for key, value in event.items():
        setattr(obj, key, value)
    return obj


class FakeOutboxBroker:
    def __init__(self):
        self.published = []
        self.fail_next = None
        self.next_result = None
        self.ping_ok = True
        self.closed = False

    async def ping(self):
        return self.ping_ok

    def publish(self, exchange, routing_key, payload, *, message_id, priority=5, headers=None):
        if self.fail_next is not None:
            error = self.fail_next
            self.fail_next = None
            raise error

        async def _do():
            self.published.append((exchange, routing_key, payload, message_id, priority))
            if self.next_result is not None:
                value = self.next_result
                self.next_result = None
                return value
            return True

        return _do()

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_outbox_relay_claims_publishes_and_settles_with_claim_token():
    event = {
        "event_id": 7,
        "message_id": "msg-7",
        "event_type": "job.enqueued",
        "aggregate_id": "job-1",
        "job_generation": 1,
        "retry_attempt": 0,
        "exchange_name": AUDIT_DIRECT,
        "routing_key": "job.run",
        "priority": 4,
        "payload": {"job_id": "job-1"},
        "status": "pending",
        "claim_token": None,
        "attempts": 0,
        "available_at": "2026-01-01T00:00:00.000000Z",
    }
    repo = FakeOutboxRepo([event])
    broker = FakeOutboxBroker()
    relay = OutboxRelay(
        repo,
        broker,
        lock_owner="relay-1",
        lease_seconds=15,
        batch_size=5,
        max_attempts=3,
    )
    processed = await relay.process_once()
    assert processed == 1
    assert repo.requeue_expired_return == 1
    assert repo.published == [7]
    assert broker.published == [
        (AUDIT_DIRECT, "job.run", {"job_id": "job-1"}, "msg-7", 4)
    ]
    assert ("claim", 5, "relay-1", 15.0) in repo.calls
    assert ("published", 7, "claim-1") in repo.calls
    snapshot = relay.health_snapshot()
    assert snapshot["status"] == "ok"
    assert snapshot["postgres"] == "ok" and snapshot["mq"] == "ok"
    assert snapshot["last_success_at"] is not None


@pytest.mark.asyncio
async def test_outbox_relay_retries_after_nack_and_marks_failed_at_max_attempts():
    event = {
        "event_id": 8,
        "message_id": "msg-8",
        "event_type": "job.enqueued",
        "aggregate_id": "job-2",
        "job_generation": 1,
        "retry_attempt": 0,
        "exchange_name": AUDIT_DIRECT,
        "routing_key": "job.run",
        "priority": 5,
        "payload": {"job_id": "job-2"},
        "status": "pending",
        "claim_token": None,
        "attempts": 0,
        "available_at": "2026-01-01T00:00:00.000000Z",
    }
    repo = FakeOutboxRepo([event])
    broker = FakeOutboxBroker()
    broker.fail_next = BrokerPublishError("nack", code="publish_failed")
    relay = OutboxRelay(repo, broker, batch_size=1, max_attempts=1)
    await relay.process_once()
    assert repo.published == []
    assert repo.retried and repo.retried[0][1] == "failed"
    retry_call = next(call for call in repo.calls if call[0] == "retry")
    assert retry_call[2] == "claim-1"
    assert "BrokerPublishError" in retry_call[3]
    assert retry_call[5] == 1
    assert relay.health_snapshot()["status"] == "degraded"

    # Requeue expired -> same message_id is presented again on next claim.
    repo.events[8]["status"] = "pending"
    assert repo.events[8]["message_id"] == "msg-8"
    broker.published.clear()
    relay2 = OutboxRelay(repo, broker, batch_size=1, max_attempts=3)
    await relay2.process_once()
    assert broker.published[0][3] == "msg-8"
    assert repo.published == [8]


@pytest.mark.asyncio
async def test_two_relays_do_not_double_publish_and_health_degrades_without_mq():
    events = []
    for index in range(4):
        events.append(
            {
                "event_id": index + 1,
                "message_id": f"msg-{index}",
                "event_type": "job.enqueued",
                "aggregate_id": f"job-{index}",
                "job_generation": 1,
                "retry_attempt": 0,
                "exchange_name": AUDIT_DIRECT,
                "routing_key": "job.run",
                "priority": 5,
                "payload": {"job_id": f"job-{index}"},
                "status": "pending",
                "claim_token": None,
                "attempts": 0,
                "available_at": "2026-01-01T00:00:00.000000Z",
            }
        )
    repo = FakeOutboxRepo(events)
    broker = FakeOutboxBroker()
    first = OutboxRelay(repo, broker, lock_owner="relay-a", batch_size=2)
    second = OutboxRelay(repo, broker, lock_owner="relay-b", batch_size=2)
    await asyncio.gather(first.process_once(), second.process_once())
    published = sorted(item[3] for item in broker.published)
    assert published == ["msg-0", "msg-1", "msg-2", "msg-3"]
    assert len(repo.published) == len(set(repo.published)) == 4

    broker.ping_ok = False
    await first.process_once()
    snapshot = first.health_snapshot()
    assert snapshot["status"] == "degraded"
    assert snapshot["mq"] == "unknown"
    assert snapshot["postgres"] == "ok"


@pytest.mark.asyncio
async def test_relay_run_forever_stops_cleanly_on_event():
    repo = FakeOutboxRepo([])
    broker = FakeOutboxBroker()
    relay = OutboxRelay(
        repo, broker, poll_interval_seconds=0.01, lease_seconds=5
    )
    stop = asyncio.Event()

    async def stopper():
        await asyncio.sleep(0.03)
        stop.set()

    await asyncio.gather(relay.run_forever(stop_event=stop), stopper())
    assert broker.closed is True
    assert any(call[0] == "claim" for call in repo.calls)


class DeliveredMessage:
    """Real aio-pika Return result shape: truthy, not a Basic.Ack."""


@pytest.mark.asyncio
async def test_outbox_relay_rejects_return_result_and_honours_slots_stop_and_renew():
    from datetime import datetime, timedelta, timezone

    def make_event(event_id):
        return {
            "event_id": event_id,
            "message_id": f"msg-{event_id}",
            "event_type": "job.enqueued",
            "aggregate_id": f"job-{event_id}",
            "job_generation": 1,
            "retry_attempt": 0,
            "exchange_name": AUDIT_DIRECT,
            "routing_key": "job.run",
            "priority": 9,
            "payload": {"job_id": f"job-{event_id}"},
            "status": "pending",
            "claim_token": None,
            "attempts": 0,
            "available_at": "2026-01-01T00:00:00.000000Z",
        }

    event = make_event(1)
    repo = FakeOutboxRepo([event])
    broker = FakeOutboxBroker()
    broker.next_result = DeliveredMessage()
    relay = OutboxRelay(
        repo,
        broker,
        batch_size=5,
        max_concurrency=2,
        lease_seconds=1.0,
        max_attempts=2,
        retry_backoff_base_seconds=0.5,
    )
    await relay.process_once()
    assert repo.published == []
    assert repo.retried and repo.retried[0][1] == "pending"
    # First claimed attempt uses base delay, not a doubled attempts+1 value.
    retry_call = next(call for call in repo.calls if call[0] == "retry")
    assert retry_call[5] == 2
    assert ("claim", 2, "outbox-relay", 1.0) in repo.calls

    # Near-expiry claimed row is renewed before publishing.
    event2 = make_event(2)
    event2["locked_until"] = (
        datetime.now(timezone.utc) + timedelta(seconds=0.2)
    ).isoformat().replace("+00:00", "Z")
    repo2 = FakeOutboxRepo([event2])
    broker2 = FakeOutboxBroker()
    relay2 = OutboxRelay(
        repo2, broker2, batch_size=1, max_concurrency=1, lease_seconds=2.0
    )
    await relay2.process_once()
    assert repo2.renewed and repo2.renewed[0][0] == 2
    assert repo2.published == [2]

    # Pre-set stop returns the claimed row without publishing.
    event3 = make_event(3)
    repo3 = FakeOutboxRepo([event3])
    broker3 = FakeOutboxBroker()
    relay3 = OutboxRelay(repo3, broker3, batch_size=1, max_concurrency=1)
    stop = asyncio.Event()
    stop.set()
    await relay3.process_once(stop_event=stop)
    assert repo3.released == [(3, "claim-1")]
    assert broker3.published == []


def test_rabbitmq_confirmation_accepts_only_explicit_ack():
    from service.backends.rabbitmq import _require_positive_confirmation

    class Ack:
        pass

    _require_positive_confirmation(Ack(), message_id="m")
    _require_positive_confirmation(True, message_id="m")
    for result in (DeliveredMessage(), False, None, object()):
        with pytest.raises(BrokerPublishError):
            _require_positive_confirmation(result, message_id="m")
