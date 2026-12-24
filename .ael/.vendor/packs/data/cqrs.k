"""Pack: `data.cqrs` — Command Query Responsibility Segregation (CQRS).

References: Greg Young, Udi Dahan, Martin Fowler (CQRS).
- Splits write operations (Command -> CommandHandler -> WriteModel) from read operations
  (Query -> QueryHandler -> ReadModel).
- Command side enforces invariants and mutates state; Query side is strictly read-only and
  optimized for presentation/reporting without mutating the WriteModel.
"""
import onto

command_signal = onto.Archetype("command_signal") {
    pack = "data.cqrs"
    term_kind = "signal"
    title = "Command"
    statement = "Imperative intent message requesting a state transition on the Write Model."
    avoid = ["query_request", "read_filter"]
}

query_signal = onto.Archetype("query_signal") {
    pack = "data.cqrs"
    term_kind = "signal"
    title = "Query"
    statement = "Side-effect-free read request returning a Read Model projection."
    avoid = ["mutating_getter", "command"]
}

command_handler = onto.Archetype("command_handler") {
    pack = "data.cqrs"
    term_kind = "behavior"
    title = "Command Handler"
    statement = "Validates invariants and applies a Command strictly to the Write Model."
    avoid = ["read_service", "crud_service"]
}

query_handler = onto.Archetype("query_handler") {
    pack = "data.cqrs"
    term_kind = "behavior"
    title = "Query Handler"
    statement = "Serves Read Models without mutating the Write Model or triggering side effects."
    avoid = ["command_service"]
}

write_model = onto.Archetype("write_model") {
    pack = "data.cqrs"
    term_kind = "data"
    title = "Write Model"
    statement = "Normalized authoritative domain state optimized for transactional invariant enforcement."
    avoid = ["ui_view_model", "reporting_table"]
}

read_model = onto.Archetype("read_model") {
    pack = "data.cqrs"
    term_kind = "data"
    title = "Read Model (Projection)"
    statement = "Denormalized query-optimized view derived from Write Model changes or domain events."
    avoid = ["authoritative_table", "mutable_aggregate"]
}

projector = onto.Archetype("projector") {
    pack = "data.cqrs"
    term_kind = "behavior"
    title = "Read-Model Projector"
    statement = "Idempotent consumer updating one or more Read Models from Write Model events."
    avoid = ["inline_query_mutator"]
}

queries_never_mutate_write = onto.Rule("cqrs_query_handler_forbids_write_model") {
    pack = "data.cqrs"
    title = "Query Handlers Never Mutate the Write Model"
    statement = "Read paths depend strictly on Read Models and never import or mutate the Write Model or Command Handlers."
    for_each = onto.Selector { archetypes = [onto.arch_ref("query_handler")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("write_model"), onto.arch_ref("command_handler")] }
            reason = "CQRS separation keeps reads side-effect-free and independently scalable from writes."
        }
    ]
}

commands_never_depend_on_read = onto.Rule("cqrs_command_handler_forbids_read_model") {
    pack = "data.cqrs"
    title = "Command Handlers Never Depend on Read Models"
    statement = "Write-side invariant checks consult only the authoritative Write Model, never eventually-consistent Read Models."
    for_each = onto.Selector { archetypes = [onto.arch_ref("command_handler")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("read_model"), onto.arch_ref("query_handler")] }
            reason = "Enforcing business invariants against stale read projections introduces race conditions."
        }
    ]
}

cqrs_projection_pipeline = onto.Pipeline("cqrs_write_to_read_projection") {
    pack = "data.cqrs"
    title = "CQRS Write-to-Read Projection Flow"
    statement = "Commands mutate the Write Model, emit change events, and Projectors asynchronously update Read Models."
    participants = {
        cmd_handler = onto.arch_ref("command_handler")
        projector = onto.arch_ref("projector")
        qry_handler = onto.arch_ref("query_handler")
    }
    stages = [
        onto.Stage {
            id = "handle_command"
            actor = onto.arch_ref("command_handler")
            boundary = "same_transaction"
            consumes = [onto.arch_ref("command_signal")]
            produces = [onto.arch_ref("write_model")]
            guarantees = "Write invariants verified atomically before accepting command."
        }
        onto.Stage {
            id = "project_read_model"
            actor = onto.arch_ref("projector")
            boundary = "async_handoff"
            produces = [onto.arch_ref("read_model")]
            guarantees = "Read Model converges idempotently to committed write state."
        }
        onto.Stage {
            id = "serve_query"
            actor = onto.arch_ref("query_handler")
            boundary = "pure_in_memory"
            consumes = [onto.arch_ref("query_signal"), onto.arch_ref("read_model")]
            guarantees = "Zero side effects on Write Model."
        }
    ]
}

cqrs_pattern = onto.Pattern("cqrs") {
    pack = "data.cqrs"
    title = "CQRS (Command Query Responsibility Segregation)"
    statement = "Isolates authoritative write commands from denormalized read projections."
    enforces_rules = [
        onto.rule_ref("cqrs_query_handler_forbids_write_model"),
        onto.rule_ref("cqrs_command_handler_forbids_read_model"),
    ]
    enforces_pipelines = [onto.pipe_ref("cqrs_write_to_read_projection")]
}
