"""Pack: `data.ddd_tactical` — Tactical & Strategic Domain-Driven Design (DDD).

References: Eric Evans (DDD), Vaughn Vernon (IDDD), jMolecules DDD + ArchUnit rules, ContextMapper.
- Bounded Contexts isolate Ubiquitous Language.
- Aggregate Roots enforce consistency boundaries and are the ONLY entities with Repositories.
- Cross-aggregate references MUST be by strongly-typed Identifier/Association, never direct object graphs.
- Value Objects are immutable and never hold references to Identifiable Entities/Aggregates.
"""
import onto

bounded_context = onto.Archetype("bounded_context") {
    pack = "data.ddd_tactical"
    term_kind = "container"
    title = "Bounded Context"
    statement = "Explicit semantic boundary within which a domain model and its ubiquitous language hold consistent meaning."
    avoid = ["shared_domain", "global_model"]
}

aggregate_root = onto.Archetype("aggregate_root") {
    pack = "data.ddd_tactical"
    term_kind = "data"
    title = "Aggregate Root"
    statement = "Consistency boundary root entity controlling all invariants and external access to its child Entities and Value Objects."
    avoid = ["god_entity", "table_model"]
}

ddd_entity = onto.Archetype("ddd_entity") {
    pack = "data.ddd_tactical"
    term_kind = "data"
    title = "Domain Entity"
    statement = "Object defined by a continuous identity within an Aggregate rather than solely by its attributes."
    avoid = ["row", "dto"]
}

value_object = onto.Archetype("value_object") {
    pack = "data.ddd_tactical"
    term_kind = "data"
    title = "Value Object"
    statement = "Immutable, identity-less descriptor defined purely by its attribute values (e.g. Money, Email, DateRange)."
    avoid = ["mutable_bag", "entity_without_id"]
}

identifier = onto.Archetype("identifier") {
    pack = "data.ddd_tactical"
    term_kind = "data"
    title = "Typed Aggregate Identifier"
    statement = "Dedicated value type uniquely identifying one Aggregate Root type to prevent mixing raw IDs."
    avoid = ["raw_uuid", "untyped_int_id"]
}

ddd_repository = onto.Archetype("ddd_repository") {
    pack = "data.ddd_tactical"
    term_kind = "contract"
    title = "Aggregate Repository"
    statement = "Collection-like persistence contract mediating strictly for one Aggregate Root."
    avoid = ["entity_dao", "child_table_repo"]
}

domain_service = onto.Archetype("domain_service") {
    pack = "data.ddd_tactical"
    term_kind = "behavior"
    title = "Domain Service"
    statement = "Stateless domain operation spanning multiple Aggregates that does not naturally belong to one Entity."
    avoid = ["anemic_manager", "app_controller"]
}

domain_event = onto.Archetype("domain_event") {
    pack = "data.ddd_tactical"
    term_kind = "signal"
    title = "Domain Event"
    statement = "Immutable past-tense record of a meaningful state transition emitted by an Aggregate Root."
    avoid = ["command_payload", "db_trigger"]
}

# --- jMolecules-Inspired DDD Rules ---

aggregate_has_id_and_repo = onto.Rule("ddd_aggregate_requires_id_and_repository") {
    pack = "data.ddd_tactical"
    title = "Every Aggregate Root Has a Typed Identifier & Repository"
    statement = "Each Aggregate Root owns a dedicated Identifier type and is persisted exclusively via its Aggregate Repository."
    for_each = onto.Selector { archetypes = [onto.arch_ref("aggregate_root")] }
    requires = [
        onto.CompanionRequirement { role = onto.arch_ref("identifier"), relation = "identified_by" }
        onto.CompanionRequirement { role = onto.arch_ref("ddd_repository"), relation = "persisted_by" }
    ]
}

value_object_no_entity_ref = onto.Rule("ddd_value_object_forbids_entity_references") {
    pack = "data.ddd_tactical"
    title = "Value Objects Never Reference Entities or Aggregate Roots"
    statement = "Value Objects remain pure immutable values and must not hold live references to mutable Entities or Aggregates."
    for_each = onto.Selector { archetypes = [onto.arch_ref("value_object")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("aggregate_root"), onto.arch_ref("ddd_entity")] }
            reason = "Value Objects must remain side-effect-free and identity-independent (reference by Identifier if needed)."
        }
    ]
}

cross_aggregate_by_id_only = onto.Rule("ddd_cross_aggregate_reference_by_id") {
    pack = "data.ddd_tactical"
    title = "Aggregates Reference Other Aggregates Strictly by Identifier"
    statement = "An Aggregate Root must not hold direct object references to another Aggregate Root; reference its Identifier instead."
    for_each = onto.Selector { archetypes = [onto.arch_ref("aggregate_root")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("aggregate_root")], other_instance = True }
            reason = "Keeps aggregate transaction boundaries small and decoupled (Vernon / jMolecules rule)."
        }
    ]
}

ddd_tactical_pattern = onto.Pattern("ddd_tactical") {
    pack = "data.ddd_tactical"
    title = "Tactical DDD Building Blocks"
    statement = "Enforces Aggregate Root consistency boundaries, typed Identifiers, Repositories per Aggregate, and pure Value Objects."
    enforces_rules = [
        onto.rule_ref("ddd_aggregate_requires_id_and_repository"),
        onto.rule_ref("ddd_value_object_forbids_entity_references"),
        onto.rule_ref("ddd_cross_aggregate_reference_by_id"),
    ]
}
