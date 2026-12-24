"""Pack: `client_runtime.bff` — Backend for Frontend (BFF).

References: Sam Newman (Building Microservices), Phil Calçado (SoundCloud BFF).
- Creates one tailored aggregation backend per client experience (Web BFF, Mobile BFF, CLI BFF).
- BFFs compose and shape downstream domain APIs for their client surface; they NEVER own
  authoritative domain databases or import sibling BFFs.
"""
import onto

bff_surface = onto.Archetype("bff_surface") {
    pack = "client_runtime.bff"
    term_kind = "container"
    title = "Backend for Frontend (BFF)"
    statement = "Client-specific edge aggregation service shaping downstream APIs for one client type (Web, Mobile, TV)."
    avoid = ["shared_gateway", "domain_service"]
}

downstream_api = onto.Archetype("downstream_api") {
    pack = "client_runtime.bff"
    term_kind = "contract"
    title = "Downstream Domain API"
    statement = "Authoritative core service API consumed and composed by one or more BFFs."
    avoid = ["client_specific_core_endpoint"]
}

bff_isolation = onto.Rule("bff_no_cross_bff_or_direct_db") {
    pack = "client_runtime.bff"
    title = "BFFs Never Couple to Sibling BFFs or Own Authoritative Tables"
    statement = "Each BFF stays independent per client team and delegates authoritative writes to Downstream Domain APIs."
    for_each = onto.Selector { archetypes = [onto.arch_ref("bff_surface")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("bff_surface")], other_instance = True }
            reason = "Web and Mobile BFFs must evolve independently without coupling client teams."
        }
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("disk_format"), onto.arch_ref("data_mapper")] }
            reason = "BFFs aggregate and adapt downstream APIs; they never bypass domain services into databases."
        }
    ]
}

bff_pattern = onto.Pattern("bff") {
    pack = "client_runtime.bff"
    title = "Backend for Frontend (BFF)"
    statement = "Gives each client experience an isolated, non-authoritative aggregation layer over downstream domain APIs."
    enforces_rules = [onto.rule_ref("bff_no_cross_bff_or_direct_db")]
}
