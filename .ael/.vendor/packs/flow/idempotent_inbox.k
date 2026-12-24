"""Pack: `flow.idempotent_inbox` — Idempotent Consumer / Transactional Inbox Pattern.

References: Enterprise Integration Patterns (Idempotent Receiver), Chris Richardson, Shardcraft.
- Pairs directly with `flow.transactional_outbox` (which guarantees at-least-once delivery).
- Every message consumer records the producer-assigned `message_id` in an `inbox_store`
  inside the SAME database transaction as the business effect, turning at-least-once into
  effectively-once state transitions.
"""
import onto

inbox_consumer = onto.Archetype("inbox_consumer") {
    pack = "flow.idempotent_inbox"
    term_kind = "behavior"
    title = "Idempotent Inbox Consumer"
    statement = "Event consumer that deduplicates incoming messages by producer message ID inside its local transaction."
    avoid = ["naive_subscriber", "non_idempotent_handler"]
}

inbox_store = onto.Archetype("inbox_store") {
    pack = "flow.idempotent_inbox"
    term_kind = "contract"
    title = "Processed-Messages Inbox Store"
    statement = "Per-consumer deduplication table keyed by unique message ID with retention exceeding broker redelivery window."
    avoid = ["in_memory_seen_set"]
}

consumer_requires_inbox = onto.Rule("inbox_every_consumer_requires_dedup_store") {
    pack = "flow.idempotent_inbox"
    title = "Every At-Least-Once Consumer Uses an Inbox Store"
    statement = "Every `inbox_consumer` must route message handling through an `inbox_store` deduplication check."
    for_each = onto.Selector { archetypes = [onto.arch_ref("inbox_consumer")] }
    requires = [
        onto.CompanionRequirement { role = onto.arch_ref("inbox_store"), relation = "deduplicates_via" }
    ]
    must_route_through = [
        onto.RouteConstraint {
            destination = onto.Selector { term_kinds = ["data"] }
            via = [onto.arch_ref("inbox_store")]
            predicate = "calls"
            reason = "Duplicate broker deliveries must be rejected atomically before mutating consumer state."
        }
    ]
}

inbox_pipeline = onto.Pipeline("idempotent_inbox_flow") {
    pack = "flow.idempotent_inbox"
    title = "Transactional Inbox Deduplication Flow"
    statement = "Checks and inserts message ID in the same transaction as the domain mutation, skipping duplicates safely."
    participants = {
        consumer = onto.arch_ref("inbox_consumer")
        inbox = onto.arch_ref("inbox_store")
    }
    stages = [
        onto.Stage {
            id = "dedup_and_apply"
            actor = onto.arch_ref("inbox_consumer")
            boundary = "same_transaction"
            must_co_occur = [
                "inbox_store.try_record(message.id)",
                "domain_service.apply(message)",
            ]
            guarantees = "Replayed messages with an existing message.id become a no-op ack."
        }
        onto.Stage {
            id = "acknowledge_broker"
            actor = onto.arch_ref("inbox_consumer")
            boundary = "network_hop"
            guarantees = "Broker offset/ack advances only after the local transaction commits."
        }
    ]
    required_verifiers = [
        "Delivering the same message ID twice mutates domain state exactly once.",
        "Failing domain apply rolls back the inbox row so the retry re-executes.",
    ]
}

idempotent_inbox_pattern = onto.Pattern("idempotent_inbox") {
    pack = "flow.idempotent_inbox"
    title = "Idempotent Consumer (Transactional Inbox)"
    statement = "Turns at-least-once event delivery into effectively-once state mutations via transactional deduplication."
    enforces_rules = [onto.rule_ref("inbox_every_consumer_requires_dedup_store")]
    enforces_pipelines = [onto.pipe_ref("idempotent_inbox_flow")]
}
