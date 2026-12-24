"""Pack: `flow.saga` — Distributed Saga (Orchestration or Choreography with Compensations).

References: Hector Garcia-Molina, Chris Richardson, AWS Prescriptive Guidance.
- Replaces distributed 2PC across independent databases with a sequence of local transactions.
- Every reversible `saga_step` MUST declare a paired idempotent `compensation_action`.
- Durable `saga_log` tracks forward/compensating progress so crashes resume cleanly.
"""
import onto

saga_orchestrator = onto.Archetype("saga_orchestrator") {
    pack = "flow.saga"
    term_kind = "behavior"
    title = "Saga Orchestrator"
    statement = "Durable state machine coordinating forward local-transaction steps and backward compensations on failure."
    avoid = ["two_phase_commit", "in_memory_workflow"]
}

saga_step = onto.Archetype("saga_step") {
    pack = "flow.saga"
    term_kind = "behavior"
    title = "Saga Local Step"
    statement = "Single-service local transaction participating in a multi-service Saga."
    avoid = ["distributed_tx_step"]
}

compensation_action = onto.Archetype("compensation_action") {
    pack = "flow.saga"
    term_kind = "behavior"
    title = "Idempotent Compensating Action"
    statement = "Semantically undoes a previously committed Saga Step via a new idempotent business transaction (e.g. refund, release)."
    avoid = ["db_rollback", "non_idempotent_undo"]
}

saga_log = onto.Archetype("saga_log") {
    pack = "flow.saga"
    term_kind = "data"
    title = "Durable Saga Execution Log"
    statement = "Persistent record of completed steps and compensation state enabling crash recovery."
    avoid = ["ephemeral_step_state"]
}

every_step_has_compensation = onto.Rule("saga_every_step_requires_compensation") {
    pack = "flow.saga"
    title = "Every Reversible Saga Step Declares a Compensating Action"
    statement = "No forward step before the pivot transaction may commit without a paired idempotent Compensation Action."
    for_each = onto.Selector { archetypes = [onto.arch_ref("saga_step")] }
    requires = [
        onto.CompanionRequirement {
            role = onto.arch_ref("compensation_action")
            relation = "compensated_by"
            note = "Must be idempotent and safe to retry until completion."
        }
    ]
}

saga_pipeline = onto.Pipeline("saga_forward_and_compensate") {
    pack = "flow.saga"
    title = "Saga Forward Execution & Backward Compensation"
    statement = "Executes local transactions sequentially and runs reverse compensations if any downstream step fails."
    participants = {
        orchestrator = onto.arch_ref("saga_orchestrator")
        step = onto.arch_ref("saga_step")
        compensator = onto.arch_ref("compensation_action")
        log = onto.arch_ref("saga_log")
    }
    stages = [
        onto.Stage {
            id = "execute_forward_steps"
            actor = onto.arch_ref("saga_step")
            boundary = "same_transaction"
            compensation = "Invoke paired compensation_action in reverse order."
            guarantees = "Each step commits locally and records completion in saga_log."
        }
        onto.Stage {
            id = "backward_compensation"
            actor = onto.arch_ref("compensation_action")
            boundary = "async_handoff"
            guarantees = "All prior committed steps are semantically undone idempotently with retries."
        }
    ]
    required_verifiers = [
        "Injecting failure at step N triggers reverse compensations N-1..1.",
        "Re-running a compensation action twice is idempotent.",
    ]
}

saga_pattern = onto.Pattern("saga") {
    pack = "flow.saga"
    title = "Distributed Saga with Compensations"
    statement = "Coordinates multi-service business transactions via local steps, durable progress logs, and idempotent compensations."
    enforces_rules = [onto.rule_ref("saga_every_step_requires_compensation")]
    enforces_pipelines = [onto.pipe_ref("saga_forward_and_compensate")]
}
