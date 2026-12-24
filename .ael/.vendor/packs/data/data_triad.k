"""Pack: `data.data_triad` — Canonical Domain Datum Triad (Memory / Wire / Disk) + Data Mapper & Unit of Work.

References: Martin Fowler PoEAA (Data Mapper, Repository, Unit of Work, DTO), ael packs.data.
- Separates every Domain Datum cleanly into three isolated representations:
  1. `data_class`  (runtime memory) — pure domain object with zero SQL/serde/HTTP coupling
  2. `wire_format` (wire serde/DTO) — serialized transport shape converting ONLY with `data_class`
  3. `disk_format` (ORM / DB row)   — persistent schema bridged ONLY by an associated `data_mapper`
- Enforces: every `disk_format` MUST have an associated `data_mapper` repository.
- Composable traits (`has_data_class`, `has_wire_format`, `has_disk_format`, `append_only`) allow
  transient or config-backed data to opt in cleanly without forcing unnecessary tables or DTOs.
"""
import onto

# --- Archetypes ---

domain_datum = onto.Archetype("domain_datum") {
    pack = "data.data_triad"
    term_kind = "data"
    title = "Domain Datum"
    statement = "Canonical business concept with identity and relationships independent of wire or disk representation."
    avoid = ["record", "payload", "table_object"]
}

data_class = onto.Archetype("data_class") {
    pack = "data.data_triad"
    term_kind = "data"
    title = "Data Class (Runtime Memory)"
    statement = "Pure in-memory struct/class representing a Domain Datum with zero ORM, SQL, or transport coupling."
    avoid = ["orm_entity", "domain_dto", "db_model"]
}

wire_format = onto.Archetype("wire_format") {
    pack = "data.data_triad"
    term_kind = "data"
    title = "Wire Format (Serde / DTO)"
    statement = "Serialized request, response, or event envelope crossing an external boundary."
    avoid = ["domain_model", "db_row", "raw_map"]
}

disk_format = onto.Archetype("disk_format") {
    pack = "data.data_triad"
    term_kind = "data"
    title = "Disk Format (ORM / DB Schema)"
    statement = "Database table, SQL row struct, or ORM model owned strictly by persistence."
    avoid = ["domain_entity", "api_response"]
}

data_mapper = onto.Archetype("data_mapper") {
    pack = "data.data_triad"
    term_kind = "behavior"
    title = "Data Mapper Repository"
    statement = "Persistence collaborator translating bidirectionally between Disk Format and Data Class."
    avoid = ["dao", "db_helper", "active_record", "store_util"]
}

unit_of_work = onto.Archetype("unit_of_work") {
    pack = "data.data_triad"
    term_kind = "contract"
    title = "Unit of Work (Transaction Boundary)"
    statement = "Coordinates atomic commits across one or more Data Mappers within a single business transaction."
    avoid = ["raw_tx", "global_db_handle"]
}

# --- Composable Traits ---

has_data_class = onto.Trait("has_data_class") {
    pack = "data.data_triad"
    title = "Has Runtime Data Class"
    statement = "Materializes a pure in-memory Data Class representation."
    applies_to = ["data"]
}

has_data_mapper = onto.Trait("has_data_mapper") {
    pack = "data.data_triad"
    title = "Has Data Mapper Repository"
    statement = "Materializes a Data Mapper repository bridging Disk Format and Data Class."
    applies_to = ["data"]
    requires = [onto.trait_ref("has_data_class")]
}

has_disk_format = onto.Trait("has_disk_format") {
    pack = "data.data_triad"
    title = "Has Persistent Disk Format"
    statement = "Materializes a DB table/ORM Disk Format and automatically implies a Data Mapper."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class"), onto.trait_ref("has_data_mapper")]
}

has_wire_format = onto.Trait("has_wire_format") {
    pack = "data.data_triad"
    title = "Has Wire Format Serde"
    statement = "Materializes a Wire Format DTO converting strictly to/from the Data Class."
    applies_to = ["data"]
    implies = [onto.trait_ref("has_data_class")]
}

append_only = onto.Trait("append_only") {
    pack = "data.data_triad"
    title = "Append-Only Immutable History"
    statement = "Refines a persisted datum so its Data Mapper forbids in-place Update or Delete methods."
    applies_to = ["data"]
    requires = [onto.trait_ref("has_disk_format")]
}

# --- Structural Rules ---

disk_requires_mapper = onto.Rule("data_triad_disk_requires_mapper") {
    pack = "data.data_triad"
    title = "Every Disk Format Has an Associated Data Mapper"
    statement = "Every ORM model or database table must be paired with a Data Mapper repository."
    for_each = onto.Selector { archetypes = [onto.arch_ref("disk_format")] }
    requires = [
        onto.CompanionRequirement {
            role = onto.arch_ref("data_mapper")
            relation = "maps_between"
            note = "Translates between this Disk Format and its corresponding Data Class."
        }
    ]
}

data_class_stays_pure = onto.Rule("data_triad_data_class_pure") {
    pack = "data.data_triad"
    title = "Runtime Data Class Stays Free of Wire & Disk Coupling"
    statement = "Data Classes never import Wire Formats, Disk Formats, or Data Mappers."
    for_each = onto.Selector { archetypes = [onto.arch_ref("data_class")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector {
                archetypes = [onto.arch_ref("wire_format"), onto.arch_ref("disk_format"), onto.arch_ref("data_mapper")]
            }
            reason = "Runtime memory domain objects remain independent of serialization and storage schemas."
        }
    ]
}

wire_never_touches_disk = onto.Rule("data_triad_wire_never_couples_to_disk") {
    pack = "data.data_triad"
    title = "Wire Format Never Couples Directly to Disk Format"
    statement = "Wire serde DTOs convert only with Data Classes and never reference ORM/DB schemas directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("wire_format")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("disk_format")] }
            reason = "API wire compatibility must evolve independently of database tables."
        }
    ]
}

append_only_forbids_mutation = onto.Rule("data_triad_append_only_no_update_delete") {
    pack = "data.data_triad"
    title = "Append-Only Data Mappers Forbid Update & Delete"
    statement = "Mappers for append-only audit/ledger data must only insert and read, never mutate or delete rows."
    for_each = onto.Selector { traits = [onto.trait_ref("append_only")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "naming"
            target = onto.Selector { archetypes = [onto.arch_ref("data_mapper")], same_owner = True }
            patterns = ["Update*", "Delete*", "Remove*", "Mutate*"]
            reason = "Immutable audit logs record corrections as reversing entries, never in-place edits."
        }
    ]
}

canonical_triad = onto.Pattern("canonical_triad") {
    pack = "data.data_triad"
    title = "Canonical Domain Datum Triad"
    statement = "Combines runtime Data Class, Wire Format serde, and Disk Format + Data Mapper with strict isolation."
    applies_to = ["data"]
    composes_traits = [
        onto.trait_ref("has_data_class"),
        onto.trait_ref("has_wire_format"),
        onto.trait_ref("has_disk_format"),
    ]
    enforces_rules = [
        onto.rule_ref("data_triad_disk_requires_mapper"),
        onto.rule_ref("data_triad_data_class_pure"),
        onto.rule_ref("data_triad_wire_never_couples_to_disk"),
    ]
}
