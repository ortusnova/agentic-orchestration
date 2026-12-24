"""Pack: `client_runtime.mvu_udf` — Model-View-Update (The Elm Architecture / MVI / Flux / Redux).

References: The Elm Architecture (TEA), Redux Three Principles, MVI, Point-Free Composable Architecture.
- Strict Unidirectional Data Flow: View emits Message/Intent -> Pure Update `(Model, Msg) -> (Model', Effect?)`
  -> Effect Runner performs async IO and dispatches result Message -> View renders strictly from Model.
- Views NEVER mutate Model directly or call network/IO clients; Update NEVER performs side effects directly.
"""
import onto

mvu_model = onto.Archetype("mvu_model") {
    pack = "client_runtime.mvu_udf"
    term_kind = "data"
    title = "Immutable UI Model (State)"
    statement = "Single source of truth representing the complete immutable state of a screen or feature."
    avoid = ["scattered_component_state", "mutable_view_bag"]
}

mvu_message = onto.Archetype("mvu_message") {
    pack = "client_runtime.mvu_udf"
    term_kind = "signal"
    title = "Message / User Intent / Action"
    statement = "Discrete typed event emitted by a View or Effect Runner representing something that happened."
    avoid = ["direct_setter", "state_mutation_call"]
}

mvu_effect = onto.Archetype("mvu_effect") {
    pack = "client_runtime.mvu_udf"
    term_kind = "signal"
    title = "Effect / Command Description"
    statement = "Data description of an asynchronous side effect (HTTP call, timer, storage) executed outside Update."
    avoid = ["inline_fetch_in_reducer"]
}

mvu_update = onto.Archetype("mvu_update") {
    pack = "client_runtime.mvu_udf"
    term_kind = "behavior"
    title = "Pure Update / Reducer"
    statement = "Deterministic pure function `(Model, Message) -> (Model', Effect?)` with zero direct IO or UI toolkit imports."
    avoid = ["side_effecting_reducer", "view_controller"]
}

mvu_view = onto.Archetype("mvu_view") {
    pack = "client_runtime.mvu_udf"
    term_kind = "behavior"
    title = "Declarative Pure View"
    statement = "Pure rendering function of `mvu_model` that only dispatches `mvu_message`s and never performs IO or mutates state."
    avoid = ["smart_view", "fetching_component"]
}

mvu_effect_runner = onto.Archetype("mvu_effect_runner") {
    pack = "client_runtime.mvu_udf"
    term_kind = "behavior"
    title = "Effect Runner / Middleware"
    statement = "Isolated impure runtime executing `mvu_effect`s and feeding result `mvu_message`s back into Update."
    avoid = ["view_side_effect"]
}

view_is_declarative = onto.Rule("mvu_view_forbids_io_and_effect_runner") {
    pack = "client_runtime.mvu_udf"
    title = "Views Render Model Only & Never Invoke Effect Runners or Mutate State"
    statement = "Views communicate solely by dispatching Messages; they never invoke Update or Effect Runners directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("mvu_view")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("mvu_effect_runner")] }
            reason = "Unidirectional data flow: side effects are triggered exclusively via Effect descriptions returned by Update."
        }
    ]
}

update_is_pure = onto.Rule("mvu_update_forbids_view_and_io") {
    pack = "client_runtime.mvu_udf"
    title = "Update / Reducer Stays Pure & Toolkit-Free"
    statement = "Update never imports View widgets or executes Effect Runners directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("mvu_update")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("mvu_view"), onto.arch_ref("mvu_effect_runner")] }
            reason = "Keeping Update pure enables deterministic unit testing and time-travel debugging."
        }
    ]
}

mvu_pipeline = onto.Pipeline("mvu_unidirectional_loop") {
    pack = "client_runtime.mvu_udf"
    title = "Unidirectional Model -> View -> Message -> Update -> Effect Loop"
    statement = "Enforces strict one-way UI state transitions with isolated asynchronous effects."
    participants = {
        view = onto.arch_ref("mvu_view")
        update = onto.arch_ref("mvu_update")
        runner = onto.arch_ref("mvu_effect_runner")
    }
    stages = [
        onto.Stage {
            id = "render_and_emit_intent"
            actor = onto.arch_ref("mvu_view")
            boundary = "pure_in_memory"
            consumes = [onto.arch_ref("mvu_model")]
            produces = [onto.arch_ref("mvu_message")]
            guarantees = "View is a pure projection of Model."
        }
        onto.Stage {
            id = "pure_state_transition"
            actor = onto.arch_ref("mvu_update")
            boundary = "pure_in_memory"
            consumes = [onto.arch_ref("mvu_model"), onto.arch_ref("mvu_message")]
            produces = [onto.arch_ref("mvu_model"), onto.arch_ref("mvu_effect")]
            guarantees = "Next Model and Effect plan computed purely."
        }
        onto.Stage {
            id = "run_async_effects"
            actor = onto.arch_ref("mvu_effect_runner")
            boundary = "async_handoff"
            consumes = [onto.arch_ref("mvu_effect")]
            produces = [onto.arch_ref("mvu_message")]
            guarantees = "Async IO completes by dispatching a new Message back into Update."
        }
    ]
}

mvu_udf_pattern = onto.Pattern("mvu_udf") {
    pack = "client_runtime.mvu_udf"
    title = "Model-View-Update (Unidirectional Data Flow)"
    statement = "Guarantees predictable reactive UI state via immutable Models, pure Update reducers, and isolated Effects."
    enforces_rules = [
        onto.rule_ref("mvu_view_forbids_io_and_effect_runner"),
        onto.rule_ref("mvu_update_forbids_view_and_io"),
    ]
    enforces_pipelines = [onto.pipe_ref("mvu_unidirectional_loop")]
}
