"""Pack: `flow.transactional_outbox` — Transactional Outbox Pattern.

References: Chris Richardson (Microservices Patterns), AWS Prescriptive Guidance, Shardcraft.
- Eliminates dual-write bugs between DB commits and message broker publication.
- Producers NEVER inject or call the Event Broker directly; they enqueue an Outbox Event
  via `outbox_writer` inside the SAME `unit_of_work` database transaction as the domain write.
- Only `outbox_relay` (polling worker or CDC tailer) reads unpublished outbox rows and
  publishes them to `event_broker` with at-least-once semantics and idempotency keys.
"""
import onto

outbox_event = onto.Archetype("outbox_event") {
    pack = "flow.transactional_outbox"
    term_kind = "signal"
    title = "Outbox Event Envelope"
    statement = "Durable event record carrying aggregate ID, event type, idempotency key, and wire payload."
    avoid = ["fire_and_forget_msg", "inline_webhook"]
}

outbox_writer = onto.Archetype("outbox_writer") {
    pack = "flow.transactional_outbox"
    term_kind = "contract"
    title = "Outbox Writer"
    statement = "DI-injectable mapper persisting Outbox Event rows inside the caller's active database transaction."
    avoid = ["direct_broker_publisher"]
}

outbox_relay = onto.Archetype("outbox_relay") {
    pack = "flow.transactional_outbox"
    term_kind = "behavior"
    title = "Outbox Relay Worker"
    statement = "Background poller or CDC tailer publishing uncommitted outbox rows to the Event Broker and marking them sent."
    avoid = ["request_thread_publisher"]
}

event_broker = onto.Archetype("event_broker") {
    pack = "flow.transactional_outbox"
    term_kind = "contract"
    title = "External Event Broker"
    statement = "Message transport (Kafka, NATS, RabbitMQ, Hatchet, SQS) delivering published events to downstream consumers."
    avoid = ["in_memory_bus"]
}

broker_exclusive_to_relay = onto.Rule("outbox_only_relay_touches_broker") {
    pack = "flow.transactional_outbox"
    title = "Only Outbox Relay May Publish to Event Broker"
    statement = "Statically kills dual-write bugs by forbidding business services and controllers from injecting or calling the Event Broker."
    for_each = onto.Selector { archetypes = [onto.arch_ref("event_broker")] }
    exclusive = [
        onto.ExclusiveCapability {
            predicate = "calls"
            only_in = [onto.arch_ref("outbox_relay")]
            reason = "Services must persist events to OutboxWriter inside the same DB transaction; only OutboxRelay publishes to the broker."
        }
        onto.ExclusiveCapability {
            predicate = "accepts"
            only_in = [onto.arch_ref("outbox_relay")]
            reason = "Prevent accidental direct broker DI injection into request handlers or domain services."
        }
    ]
}

outbox_pipeline = onto.Pipeline("transactional_outbox_flow") {
    pack = "flow.transactional_outbox"
    title = "Transactional Outbox Atomic Commit + Async Relay"
    statement = "Commits domain mutation and outbox row atomically, then relays asynchronously with at-least-once delivery."
    participants = {
        producer = onto.arch_ref("core_service")
        writer = onto.arch_ref("outbox_writer")
        relay = onto.arch_ref("outbox_relay")
        broker = onto.arch_ref("event_broker")
    }
    stages = [
        onto.Stage {
            id = "atomic_domain_and_outbox_commit"
            actor = onto.arch_ref("core_service")
            boundary = "same_transaction"
            produces = [onto.arch_ref("outbox_event")]
            must_co_occur = [
                "domain_mapper.save(datum)",
                "outbox_writer.enqueue(outbox_event)",
            ]
            guarantees = "Event exists in outbox iff the domain transaction committed."
        }
        onto.Stage {
            id = "async_relay_publish"
            actor = onto.arch_ref("outbox_relay")
            boundary = "async_handoff"
            consumes = [onto.arch_ref("outbox_event")]
            guarantees = "Publishes to EventBroker with idempotency key and marks published_at; retries safely on failure."
        }
    ]
    forbid_shortcuts = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { archetypes = [onto.arch_ref("event_broker")] }
            reason = "Dual-write prohibited: producer must never bypass outbox_writer to call event_broker directly."
        }
    ]
    required_verifiers = [
        "Rollback test: failing domain commit leaves zero rows in outbox table.",
        "Crash-between-publish-and-mark test: relay retries idempotently without losing events.",
    ]
}

transactional_outbox_pattern = onto.Pattern("transactional_outbox") {
    pack = "flow.transactional_outbox"
    title = "Transactional Outbox"
    statement = "Eliminates DB-to-broker dual writes by combining atomic outbox persistence with an isolated relay worker."
    enforces_rules = [onto.rule_ref("outbox_only_relay_touches_broker")]
    enforces_pipelines = [onto.pipe_ref("transactional_outbox_flow")]
}
