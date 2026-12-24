"""Pack: `layout.test_pairing` — Companion Test Organization (Colocated vs. Mirrored).

Provides two reusable companion-test layouts so agents cannot add new services, mappers,
or handlers without creating their paired unit/contract test file (`layout/missing-companion`):
- `test_colocated` — Go / Rust / Vitest style: `{dir}/{name}_test.{ext}` right beside source.
- `test_mirror`    — Python / Java / pytest style: `tests/{rel_dir}/test_{name}.{ext}`.
"""
import onto

test_colocated = onto.LayoutPattern("test_colocated") {
    pack = "layout.test_pairing"
    title = "Colocated Companion Tests (Go / Vitest style)"
    statement = "Requires every behavioral source file in scope to pair with a colocated `{name}_test.{ext}` file."
    slots = [
        onto.Slot {
            id = "colocated_behavior_with_test"
            archetypes = [
                onto.arch_ref("core_service"),
                onto.arch_ref("data_mapper"),
                onto.arch_ref("frontend_controller"),
                onto.arch_ref("slice_handler"),
            ]
            path_template = "{dir}/{name:snake}.{ext}"
            companions = ["{dir}/{name:snake}_test.{ext}"]
            vocabulary = "open"
        }
    ]
}

test_mirror = onto.LayoutPattern("test_mirror") {
    pack = "layout.test_pairing"
    title = "Mirrored Test Tree (Python / Java style)"
    statement = "Requires every behavioral source file under `src/` to pair with a mirrored `tests/{rel_dir}/test_{name}.{ext}` file."
    slots = [
        onto.Slot {
            id = "mirrored_behavior_with_test"
            archetypes = [
                onto.arch_ref("core_service"),
                onto.arch_ref("data_mapper"),
                onto.arch_ref("frontend_controller"),
                onto.arch_ref("slice_handler"),
            ]
            path_template = "src/{rel_dir}/{name:snake}.{ext}"
            companions = ["tests/{rel_dir}/test_{name:snake}.{ext}"]
            vocabulary = "open"
        }
    ]
}
