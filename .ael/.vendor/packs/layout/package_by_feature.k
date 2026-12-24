"""Pack: `layout.package_by_feature` — Vertical Feature / Slice Directory Organization.

Pairs naturally with `structure.vertical_slice` and `data.cqrs`:
- Each capability lives in its own folder `features/{slice:snake}/` containing its
  `command`/`query`, `validator`, and `handler` files side-by-side.
- Explicitly forbids horizontal `controllers/`, `services/`, and `repositories/` dumping grounds!
"""
import onto

package_by_feature = onto.LayoutPattern("package_by_feature") {
    pack = "layout.package_by_feature"
    title = "Package by Feature (Vertical Slice Folders)"
    statement = "Co-locates each feature's request, validator, and handler in one slice folder and blocks horizontal layer folders."
    strict_tree = True
    forbid_paths = [
        "**/controllers/**",
        "**/services/**",
        "**/utils/**",
        "**/helpers/**",
    ]
    slots = [
        onto.Slot {
            id = "slice_request_file"
            archetypes = [onto.arch_ref("slice_request")]
            path_template = "{root}/slices/{slice:snake}/request.{ext}"
            exports = ["{slice:pascal}Command", "{slice:pascal}Query"]
            vocabulary = "compound"
        }
        onto.Slot {
            id = "slice_validator_file"
            archetypes = [onto.arch_ref("slice_validator")]
            path_template = "{root}/slices/{slice:snake}/validator.{ext}"
            exports = ["{slice:pascal}Validator"]
            vocabulary = "compound"
        }
        onto.Slot {
            id = "slice_handler_file"
            archetypes = [onto.arch_ref("slice_handler")]
            path_template = "{root}/slices/{slice:snake}/handler.{ext}"
            exports = ["{slice:pascal}Handler"]
            vocabulary = "compound"
        }
    ]
}
