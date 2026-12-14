<script lang="ts">
  import ContextCard from "../src/components/ContextCard.svelte";
  import WorkerPane from "../src/components/WorkerPane.svelte";
  import { GraphModel } from "../src/lib/model";
  import type { SpecReader } from "../src/lib/spec";
  import type { StoryActions } from "../src/lib/sync";
  import type { GraphNode, MergedGraph, ViewState } from "../src/lib/types";

  let {
    initial,
    actions = undefined,
    specs = undefined,
    oninspect = undefined,
    initialView = undefined,
  }: {
    initial: MergedGraph;
    actions?: StoryActions;
    specs?: SpecReader;
    oninspect?: (n: GraphNode) => void;
    initialView?: ViewState;
  } = $props();

  // svelte-ignore state_referenced_locally
  let doc = $state(initial);
  // svelte-ignore state_referenced_locally
  let view: ViewState = $state(initialView ?? { epic: null, selected: null, showCross: true });
  let inspecting: string | null = $state(null);

  const model = $derived(new GraphModel(doc));
  const inspectedNode = $derived(inspecting ? model.node(inspecting) : undefined);

  export function select(key: string | null) { view.selected = key; }
  export function setEpic(key: string | null) { view.epic = key; }
  export function setDoc(next: MergedGraph) { doc = next; }
  export function inspect(key: string | null) { inspecting = key; }
</script>

<div style="display:flex;flex-direction:column;height:800px">
  <ContextCard
    {model}
    {view}
    {actions}
    {specs}
    {inspecting}
    oninspect={(n) => { inspecting = n.plan_key; oninspect?.(n); }}
    onselect={(k) => (view.selected = k)}
  />
  {#if inspectedNode}
    <WorkerPane node={inspectedNode} fleet={doc.fleet} {actions} onclose={() => (inspecting = null)} />
  {/if}
</div>
