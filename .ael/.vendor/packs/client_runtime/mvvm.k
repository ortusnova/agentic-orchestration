"""Pack: `client_runtime.mvvm` — Model-View-ViewModel (MVVM).

References: SwiftUI, Jetpack Compose/Android, Qt/QML, WPF, Vue/Svelte reactive stores.
- View binds declaratively to ViewModel state and commands; View NEVER accesses Domain Model or Services directly.
- ViewModel exposes UI-ready observable state and delegates to Core Services; ViewModel NEVER imports UI widget toolkits.
"""
import onto

mvvm_model = onto.Archetype("mvvm_model") {
    pack = "client_runtime.mvvm"
    term_kind = "data"
    title = "Client Domain Model"
    statement = "Domain state and client-side services independent of presentation formatting."
    avoid = ["view_state", "widget_model"]
}

mvvm_viewmodel = onto.Archetype("mvvm_viewmodel") {
    pack = "client_runtime.mvvm"
    term_kind = "behavior"
    title = "ViewModel"
    statement = "Observable presentation adapter transforming Model state into UI-ready bindings and exposing user commands."
    avoid = ["view_controller", "widget_helper"]
}

mvvm_view = onto.Archetype("mvvm_view") {
    pack = "client_runtime.mvvm"
    term_kind = "behavior"
    title = "Bound View"
    statement = "Declarative UI screen bound solely to a ViewModel with zero direct business logic or API/DB calls."
    avoid = ["fat_screen", "service_calling_view"]
}

view_only_talks_to_viewmodel = onto.Rule("mvvm_view_routes_through_viewmodel") {
    pack = "client_runtime.mvvm"
    title = "Views Depend Only on ViewModels (Never Directly on Models/Services)"
    statement = "Presentation screens bind exclusively to ViewModels and never bypass them to call services or models directly."
    for_each = onto.Selector { archetypes = [onto.arch_ref("mvvm_view")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("mvvm_model")] }
            reason = "Keep presentation logic testable in ViewModels by routing all data and actions through them."
        }
    ]
}

viewmodel_never_imports_view = onto.Rule("mvvm_viewmodel_forbids_view") {
    pack = "client_runtime.mvvm"
    title = "ViewModel Never Imports Views or UI Widget Toolkits"
    statement = "ViewModels remain headless and unit-testable without instantiating UI views or widgets."
    for_each = onto.Selector { archetypes = [onto.arch_ref("mvvm_viewmodel")] }
    forbids = [
        onto.EdgeConstraint {
            predicate = "imports"
            target = onto.Selector { archetypes = [onto.arch_ref("mvvm_view")] }
            reason = "Dependencies flow strictly View -> ViewModel -> Model."
        }
    ]
}

mvvm_pattern = onto.Pattern("mvvm") {
    pack = "client_runtime.mvvm"
    title = "Model-View-ViewModel (MVVM)"
    statement = "Separates declarative UI bindings, headless testable ViewModels, and domain Models."
    enforces_rules = [
        onto.rule_ref("mvvm_view_routes_through_viewmodel"),
        onto.rule_ref("mvvm_viewmodel_forbids_view"),
    ]
}
