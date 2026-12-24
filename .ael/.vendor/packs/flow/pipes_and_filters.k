"""Pack: `flow.pipes_and_filters` — Pipes & Filters / Compiler & ETL Pipelines.

References: Shaw & Garlan, Richards & Ford, Hohpe & Woolf (EIP), compiler pass pipelines, Medallion ETL.
- Processing is decomposed into unidirectional stages: Source -> Filter/Transformer -> Sink.
- Filters are independent: they share ZERO mutable state and never import sibling Filters,
  coupling only to the immutable Pipe/IR format they read and write.
"""
import onto

pipe_source = onto.Archetype("pipe_source") {
    pack = "flow.pipes_and_filters"
    term_kind = "behavior"
    title = "Pipeline Source (Producer)"
    statement = "Entry stage ingesting external input and emitting typed records/IR into the first Pipe."
    avoid = ["monolithic_importer"]
}

pipe_filter = onto.Archetype("pipe_filter") {
    pack = "flow.pipes_and_filters"
    term_kind = "behavior"
    title = "Independent Filter / Pass"
    statement = "Stateless or single-pass transformation consuming one Pipe format and producing the next without knowing its neighbors."
    avoid = ["stateful_god_processor"]
}

pipe_channel = onto.Archetype("pipe_channel") {
    pack = "flow.pipes_and_filters"
    term_kind = "data"
    title = "Pipe / Intermediate Representation (IR)"
    statement = "Typed data format or stream schema passed unidirectionally between adjacent stages."
    avoid = ["shared_mutable_context"]
}

pipe_sink = onto.Archetype("pipe_sink") {
    pack = "flow.pipes_and_filters"
    term_kind = "behavior"
    title = "Pipeline Sink (Consumer)"
    statement = "Terminal stage emitting final artifacts, metrics, or persisted output."
    avoid = ["side_effect_in_filter"]
}

filters_independent = onto.Rule("pipes_filters_never_import_siblings") {
    pack = "flow.pipes_and_filters"
    title = "Filters Never Import Other Filters"
    statement = "Filters depend solely on their input/output Pipe formats, enabling reordering, testing, and parallel execution."
    for_each = onto.Selector { archetypes = [onto.arch_ref("pipe_filter")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("pipe_filter")], other_instance = True }
            reason = "Filters must remain composable and ignorant of upstream/downstream filter implementations."
        }
    ]
    acyclic = True
}

pipe_pipeline = onto.Pipeline("pipes_and_filters_chain") {
    pack = "flow.pipes_and_filters"
    title = "Unidirectional Source -> Filter -> Sink Chain"
    statement = "Streams typed records through isolated transformation passes into a terminal sink."
    participants = {
        source = onto.arch_ref("pipe_source")
        stage_filter = onto.arch_ref("pipe_filter")
        pipe = onto.arch_ref("pipe_channel")
        sink = onto.arch_ref("pipe_sink")
    }
    stages = [
        onto.Stage {
            id = "produce"
            actor = onto.arch_ref("pipe_source")
            produces = [onto.arch_ref("pipe_channel")]
            guarantees = "Validates raw input into typed Pipe records."
        }
        onto.Stage {
            id = "transform"
            actor = onto.arch_ref("pipe_filter")
            consumes = [onto.arch_ref("pipe_channel")]
            produces = [onto.arch_ref("pipe_channel")]
            guarantees = "Zero shared mutable state across filter passes."
        }
        onto.Stage {
            id = "emit"
            actor = onto.arch_ref("pipe_sink")
            consumes = [onto.arch_ref("pipe_channel")]
            guarantees = "Persists or outputs final result deterministically."
        }
    ]
}

pipes_and_filters_pattern = onto.Pattern("pipes_and_filters") {
    pack = "flow.pipes_and_filters"
    title = "Pipes and Filters"
    statement = "Chains isolated, acyclic transformation passes connected solely by typed data pipes."
    enforces_rules = [onto.rule_ref("pipes_filters_never_import_siblings")]
    enforces_pipelines = [onto.pipe_ref("pipes_and_filters_chain")]
}
