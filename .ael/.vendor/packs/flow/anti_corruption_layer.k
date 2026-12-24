"""Pack: `flow.anti_corruption_layer` — Anti-Corruption Layer (ACL).

References: Eric Evans (DDD), Azure Architecture Center, AWS Prescriptive Guidance.
- Insulates an internal domain model from cryptic legacy or third-party upstream schemas.
- External upstream models/clients may ONLY be imported inside the `acl_translator`.
- Internal domain & application code interacts solely with clean internal models and ACL interfaces.
"""
import onto

external_upstream = onto.Archetype("external_upstream") {
    pack = "flow.anti_corruption_layer"
    term_kind = "data"
    title = "External / Legacy Upstream Model"
    statement = "Third-party or legacy schema whose semantics, naming, or lifecycle must not leak into internal domain code."
    avoid = ["internal_domain_model"]
}

acl_translator = onto.Archetype("acl_translator") {
    pack = "flow.anti_corruption_layer"
    term_kind = "behavior"
    title = "Anti-Corruption Layer Translator"
    statement = "Dedicated boundary adapter translating bidirectionally between External Upstream schemas and internal Domain Data."
    avoid = ["passthrough_client", "shared_legacy_dto"]
}

upstream_isolated_to_acl = onto.Rule("acl_external_models_isolated_to_translator") {
    pack = "flow.anti_corruption_layer"
    title = "External Upstream Models May Only Be Imported by the ACL Translator"
    statement = "Prevents legacy or third-party data shapes from contaminating internal business logic and domain vocabulary."
    for_each = onto.Selector { archetypes = [onto.arch_ref("external_upstream")] }
    exclusive = [
        onto.ExclusiveCapability {
            predicate = "imports"
            only_in = [onto.arch_ref("acl_translator")]
            reason = "All translation from upstream semantics into ubiquitous internal language happens strictly in the ACL."
        }
    ]
}

anti_corruption_layer_pattern = onto.Pattern("anti_corruption_layer") {
    pack = "flow.anti_corruption_layer"
    title = "Anti-Corruption Layer (ACL)"
    statement = "Quarantines legacy and external schemas strictly inside a boundary translator."
    enforces_rules = [onto.rule_ref("acl_external_models_isolated_to_translator")]
}
