"""Pack: `data.active_record` — Active Record (Pragmatic Contrast Pack).

References: Martin Fowler PoEAA (Active Record — Rails, Django ORM, Eloquent).
- Deliberately contrasts with `data.data_triad`: here a single Active Record Model wraps a DB
  table row AND owns persistence/domain methods directly (no separate Data Mapper ceremony!).
- Still prevents common agent sprawl: HTTP Controllers/Views may NOT embed raw SQL, and
  multi-model workflows still route through explicit Workflow/Service objects.
"""
import onto

active_record_model = onto.Archetype("active_record_model") {
    pack = "data.active_record"
    term_kind = "data"
    title = "Active Record Model"
    statement = "Class wrapping a database table row that encapsulates both persistence access and single-record domain rules."
    avoid = ["raw_sql_dict", "table_helper"]
}

ar_controller = onto.Archetype("ar_controller") {
    pack = "data.active_record"
    term_kind = "behavior"
    title = "Thin Active Record Controller"
    statement = "Request handler delegating queries and mutations to Active Record Models or Workflows with zero raw SQL."
    avoid = ["fat_controller"]
}

ar_workflow = onto.Archetype("ar_workflow") {
    pack = "data.active_record"
    term_kind = "behavior"
    title = "Multi-Record Workflow / Form Object"
    statement = "Coordinates multi-model transactions or complex business steps that do not fit inside one Active Record Model."
    avoid = ["model_callback_hell"]
}

no_raw_sql_in_controllers = onto.Rule("active_record_no_raw_sql_in_controllers") {
    pack = "data.active_record"
    title = "Controllers Never Execute Raw SQL"
    statement = "All database queries stay encapsulated in Active Record Models or Workflows, never inline in controllers."
    for_each = onto.Selector { archetypes = [onto.arch_ref("ar_controller")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "calls"
            target = onto.Selector { term_kinds = ["contract"] }
            patterns = ["*execute_sql*", "*raw_query*", "*cursor*"]
            reason = "Keep SQL encapsulated inside Active Record scopes/methods or dedicated Workflows."
        }
    ]
}

active_record_pattern = onto.Pattern("active_record") {
    pack = "data.active_record"
    title = "Active Record (Pragmatic CRUD)"
    statement = "Co-locates persistence and domain rules on table-backed models while keeping controllers free of raw SQL."
    enforces_rules = [onto.rule_ref("active_record_no_raw_sql_in_controllers")]
}
