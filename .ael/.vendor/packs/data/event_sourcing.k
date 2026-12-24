"""Pack: `data.event_sourcing` — Event Sourcing (Decide / Evolve + Append-Only Event Store).

References: Greg Young, EventStoreDB, Jérémie Chassaing (Decider pattern).
- Current state is strictly a pure left-fold (`evolve`) over an immutable Event Stream.
- Commands go through pure `decide(state, command) -> [Event]` without mutating state in place.
- Event Store is strictly append-only with optimistic concurrency (expected stream version).
"""
import onto

es_event = onto.Archetype("es_event") {
    pack = "data.event_sourcing"
    term_kind = "signal"
    title = "Stored Domain Event"
    statement = "Immutable, versioned fact appended to an Event Stream; never deleted or overwritten."
    avoid = ["state_row", "mutable_record"]
}

event_store = onto.Archetype("event_store") {
    pack = "data.event_sourcing"
    term_kind = "contract"
    title = "Append-Only Event Store"
    statement = "Durable log storing ordered event streams per aggregate ID with optimistic version checks."
    avoid = ["crud_table", "mutable_store"]
}

decider = onto.Archetype("decider") {
    pack = "data.event_sourcing"
    term_kind = "behavior"
    title = "Pure Aggregate Decider (decide / evolve)"
    statement = "Pure state machine folding past Events into state (`evolve`) and validating Commands into new Events (`decide`)."
    avoid = ["stateful_orm_entity"]
}

projection_checkpoint = onto.Archetype("projection_checkpoint") {
    pack = "data.event_sourcing"
    term_kind = "data"
    title = "Projection Checkpoint"
    statement = "Durable stream offset tracking how far a read projection has replayed."
    avoid = ["in_memory_cursor"]
}

event_store_append_only = onto.Rule("event_sourcing_store_append_only") {
    pack = "data.event_sourcing"
    title = "Event Store Forbids Update & Delete"
    statement = "Historical events in the Event Store are immutable; corrections append compensating events."
    for_each = onto.Selector { archetypes = [onto.arch_ref("event_store")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "naming"
            target = onto.Selector { archetypes = [onto.arch_ref("event_store")] }
            patterns = ["UpdateEvent*", "DeleteEvent*", "TruncateStream*"]
            reason = "Mutating or deleting committed events breaks replay determinism and auditability."
        }
    ]
}

decider_pure = onto.Rule("event_sourcing_decider_pure") {
    pack = "data.event_sourcing"
    title = "Decider Never Performs Direct IO or Imports Event Store Implementation"
    statement = "Aggregate `decide` and `evolve` functions stay pure and deterministic for replay."
    for_each = onto.Selector { archetypes = [onto.arch_ref("decider")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("event_store")] }
            reason = "Replay must yield identical state purely from the event stream without IO."
        }
    ]
}

event_sourcing_pipeline = onto.Pipeline("event_sourcing_decide_append_project") {
    pack = "data.event_sourcing"
    title = "Event Sourcing Load -> Fold -> Decide -> Append -> Replay"
    statement = "Rehydrates state by folding stream events, decides new events purely, appends with expected version, and projects."
    participants = {
        store = onto.arch_ref("event_store")
        decider = onto.arch_ref("decider")
        event = onto.arch_ref("es_event")
    }
    stages = [
        onto.Stage {
            id = "rehydrate_and_decide"
            actor = onto.arch_ref("decider")
            boundary = "pure_in_memory"
            consumes = [onto.arch_ref("es_event")]
            produces = [onto.arch_ref("es_event")]
            guarantees = "Pure evolve(initial, past_events) followed by pure decide(state, cmd)."
        }
        onto.Stage {
            id = "optimistic_append"
            actor = onto.arch_ref("event_store")
            boundary = "same_transaction"
            consumes = [onto.arch_ref("es_event")]
            guarantees = "Appends atomically iff stream version equals expected_version."
        }
    ]
    required_verifiers = [
        "Given past events + command -> asserts exact emitted events with zero DB.",
        "Concurrent append with stale expected_version fails cleanly with concurrency conflict.",
    ]
}

event_sourcing_pattern = onto.Pattern("event_sourcing") {
    pack = "data.event_sourcing"
    title = "Event Sourcing"
    statement = "Persists all state transitions as an immutable append-only event log with pure decide/evolve folds."
    enforces_rules = [
        onto.rule_ref("event_sourcing_store_append_only"),
        onto.rule_ref("event_sourcing_decider_pure"),
    ]
    enforces_pipelines = [onto.pipe_ref("event_sourcing_decide_append_project")]
}
