<script lang="ts">
  import HomePage from "../src/components/HomePage.svelte";
  import type { EgressUsage } from "../src/lib/api";
  import type { MergedGraph } from "../src/lib/types";

  let {
    initial,
    egress = null,
    onapprove = async () => null,
    onreject,
    oncancel,
    ongatedecide,
  }: {
    initial: MergedGraph;
    egress?: EgressUsage | null;
    onapprove?: (storyId: string, reason?: string) => Promise<string | null>;
    onreject?: (storyId: string, reason?: string) => Promise<string | null>;
    oncancel?: (storyId: string, reason?: string) => Promise<string | null>;
    ongatedecide?: (gateId: string, decision: "approve" | "reject", reason?: string) => Promise<string | null>;
  } = $props();
  // svelte-ignore state_referenced_locally
  let doc = $state(initial);
  let marks: Set<string> = $state(new Set());

  export function setDoc(next: MergedGraph) { doc = next; }
  export function mark(keys: string[]) { marks = new Set(keys); }
</script>

<div style="display:flex;flex-direction:column;height:900px">
  <HomePage
    {doc}
    slug="example-app"
    projectName="Example App"
    {marks}
    {egress}
    {onapprove}
    {onreject}
    {oncancel}
    {ongatedecide}
    tabs={[
      { label: "Home", href: "#/p/example-app", current: true },
      { label: "Graph", href: "#/p/example-app/graph", current: false },
      { label: "Workers", href: "#/p/example-app/workers", current: false },
    ]}
  />
</div>
