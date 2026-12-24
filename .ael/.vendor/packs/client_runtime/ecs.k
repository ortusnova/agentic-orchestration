"""Pack: `client_runtime.ecs` — Entity-Component-System (ECS).

References: Data-Oriented Design, Bevy, Unity DOTS, formal ECS concurrency models.
- Entity = opaque ID; Component = pure passive data bucket (ZERO business methods or system deps);
  System = stateless query/transform function operating over sets of Components; Resource = global singleton data.
- Systems NEVER call other Systems directly; all inter-system communication flows through Components or Events.
"""
import onto

ecs_entity = onto.Archetype("ecs_entity") {
    pack = "client_runtime.ecs"
    term_kind = "concept"
    title = "ECS Entity (Identity)"
    statement = "Opaque lightweight ID associating a dynamic composition of pure data Components."
    avoid = ["god_object", "inheritance_hierarchy"]
}

ecs_component = onto.Archetype("ecs_component") {
    pack = "client_runtime.ecs"
    term_kind = "data"
    title = "ECS Component (Pure Data)"
    statement = "Cache-friendly passive data struct attached to Entities with zero behavioral methods or System dependencies."
    avoid = ["monobehaviour", "smart_entity"]
}

ecs_system = onto.Archetype("ecs_system") {
    pack = "client_runtime.ecs"
    term_kind = "behavior"
    title = "ECS System (Query + Transform)"
    statement = "Stateless processing pass querying matching Component tuples and mutating them or emitting Events."
    avoid = ["object_method", "stateful_manager"]
}

ecs_resource = onto.Archetype("ecs_resource") {
    pack = "client_runtime.ecs"
    term_kind = "data"
    title = "ECS Resource (World Singleton)"
    statement = "Unique world-level data value (clock, input state, asset table) accessed via explicit System queries."
    avoid = ["global_mutable_var"]
}

ecs_event = onto.Archetype("ecs_event") {
    pack = "client_runtime.ecs"
    term_kind = "signal"
    title = "ECS Event"
    statement = "Buffered discrete signal enabling decoupled one-to-many communication between Systems."
    avoid = ["direct_system_callback"]
}

components_are_pure_data = onto.Rule("ecs_components_forbid_system_deps") {
    pack = "client_runtime.ecs"
    title = "ECS Components Never Depend on Systems"
    statement = "Components remain pure passive data so Entities compose freely without dependency tangles."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ecs_component")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("ecs_system")] }
            reason = "Data-oriented separation: Systems depend on Components, never the reverse."
        }
    ]
}

systems_never_call_systems = onto.Rule("ecs_systems_isolated") {
    pack = "client_runtime.ecs"
    title = "ECS Systems Never Call Other Systems Directly"
    statement = "Systems communicate solely by mutating Components or emitting ECS Events, preserving parallel schedule execution."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ecs_system")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { archetypes = [onto.arch_ref("ecs_system")], other_instance = True }
            reason = "Direct System-to-System calls break scheduler parallelism and data-oriented decoupling."
        }
    ]
}

ecs_pattern = onto.Pattern("ecs") {
    pack = "client_runtime.ecs"
    title = "Entity-Component-System (ECS)"
    statement = "Separates identity, pure data Components, and parallelizable stateless Systems."
    enforces_rules = [
        onto.rule_ref("ecs_components_forbid_system_deps"),
        onto.rule_ref("ecs_systems_isolated"),
    ]
}
