"""Pack: `client_runtime.actor_supervision` — Actor Model & OTP Supervision Trees.

References: Carl Hewitt (Actor Model), Joe Armstrong (Erlang/OTP Supervision Trees), Akka / Actix.
- Actors encapsulate private state and communicate EXCLUSIVELY via asynchronous immutable Messages.
- Zero shared mutable memory between Actors; Actors never invoke methods directly on another Actor's state.
- Every long-lived Actor sits under a `supervisor` declaring an explicit restart strategy
  (`one_for_one`, `one_for_all`, `rest_for_one`) for let-it-crash fault isolation.
"""
import onto

actor_unit = onto.Archetype("actor_unit") {
    pack = "client_runtime.actor_supervision"
    term_kind = "behavior"
    title = "Isolated Actor"
    statement = "Concurrent unit owning private state and processing typed Messages sequentially from its mailbox."
    avoid = ["shared_mutex_object", "thread_pool_worker"]
}

actor_message = onto.Archetype("actor_message") {
    pack = "client_runtime.actor_supervision"
    term_kind = "signal"
    title = "Immutable Actor Message"
    statement = "Typed immutable protocol value sent asynchronously to an Actor's mailbox."
    avoid = ["mutable_shared_ref"]
}

supervisor_node = onto.Archetype("supervisor_node") {
    pack = "client_runtime.actor_supervision"
    term_kind = "container"
    title = "Supervisor (Supervision Tree Node)"
    statement = "Lifecycle guardian monitoring child Actors and applying explicit restart strategies on crash."
    avoid = ["unsupervised_spawn", "try_catch_all_worker"]
}

actor_needs_supervisor_and_protocol = onto.Rule("actor_supervised_and_message_only") {
    pack = "client_runtime.actor_supervision"
    title = "Actors Communicate Only via Messages & Belong to a Supervisor"
    statement = "Every Actor defines an immutable Message protocol, sits under a Supervisor, and never mutates sibling Actor state directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("actor_unit")] }
    requires = [
        onto.CompanionRequirement { role = onto.arch_ref("actor_message"), relation = "receives" }
        onto.CompanionRequirement { role = onto.arch_ref("supervisor_node"), relation = "supervised_by" }
    ]
    forbids = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { archetypes = [onto.arch_ref("actor_unit")], other_instance = True }
            reason = "Actors interact strictly by sending immutable Messages to mailbox handles, never direct method calls on sibling state."
        }
    ]
}

actor_supervision_pattern = onto.Pattern("actor_supervision") {
    pack = "client_runtime.actor_supervision"
    title = "Actor Model & Supervision Trees"
    statement = "Enforces mailbox-only messaging, isolated actor state, and explicit crash-recovery supervision."
    enforces_rules = [onto.rule_ref("actor_supervised_and_message_only")]
}
