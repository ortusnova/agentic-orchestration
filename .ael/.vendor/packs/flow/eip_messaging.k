"""Pack: `flow.eip_messaging` — Enterprise Integration Patterns (Hohpe & Woolf).

References: Gregor Hohpe & Bobby Woolf (Enterprise Integration Patterns — 65-pattern language).
- Encodes the high-value production safety laws of messaging integration:
  - Every `message_channel` MUST have a paired `dead_letter_channel` (no poison-pill black holes!).
  - Cross-system format boundaries MUST route through a `message_translator` (into a `canonical_data_model`).
  - Large binary/blob payloads use `claim_check` (store externally, pass reference ticket).
"""
import onto

message_channel = onto.Archetype("message_channel") {
    pack = "flow.eip_messaging"
    term_kind = "contract"
    title = "Message Channel (Queue / Topic)"
    statement = "Named asynchronous pipe transporting typed messages between decoupled endpoints."
    avoid = ["ad_hoc_queue", "untyped_topic"]
}

dead_letter_channel = onto.Archetype("dead_letter_channel") {
    pack = "flow.eip_messaging"
    term_kind = "contract"
    title = "Dead Letter Channel (DLQ)"
    statement = "Quarantine channel capturing messages that fail delivery or exhaust retries for alerting and replay."
    avoid = ["drop_on_error", "log_and_discard"]
}

message_router = onto.Archetype("message_router") {
    pack = "flow.eip_messaging"
    term_kind = "behavior"
    title = "Content-Based Router / Splitter / Aggregator"
    statement = "Stateless or correlating routing element directing messages between channels without altering business semantics."
    avoid = ["routing_in_domain_service"]
}

message_translator = onto.Archetype("message_translator") {
    pack = "flow.eip_messaging"
    term_kind = "behavior"
    title = "Message Translator / Normalizer"
    statement = "Boundary converter translating external wire formats into the Canonical Data Model."
    avoid = ["raw_external_passthrough"]
}

claim_check = onto.Archetype("claim_check") {
    pack = "flow.eip_messaging"
    term_kind = "signal"
    title = "Claim Check Ticket"
    statement = "Lightweight message reference pointing to a large payload stored in external object/blob storage."
    avoid = ["inline_blob_message"]
}

channel_requires_dlq = onto.Rule("eip_channel_requires_dead_letter_channel") {
    pack = "flow.eip_messaging"
    title = "Every Production Message Channel Has a Dead Letter Channel"
    statement = "Unprocessable or retry-exhausted messages must route to a monitored Dead Letter Channel rather than blocking or vanishing."
    for_each = onto.Selector { archetypes = [onto.arch_ref("message_channel")] }
    requires = [
        onto.CompanionRequirement {
            role = onto.arch_ref("dead_letter_channel")
            relation = "quarantines_failures_to"
        }
    ]
}

eip_messaging_pattern = onto.Pattern("eip_messaging") {
    pack = "flow.eip_messaging"
    title = "Enterprise Integration Patterns (Messaging)"
    statement = "Enforces typed channels with Dead Letter Channels, explicit Message Translators, and Claim Check references."
    enforces_rules = [onto.rule_ref("eip_channel_requires_dead_letter_channel")]
}
