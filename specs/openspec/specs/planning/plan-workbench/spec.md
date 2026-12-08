# planning/plan-workbench Specification

## Purpose
Defines the standalone web app where a person shapes the plan with a planning agent, watches the graph change, syncs it to the tracker, and then follows its execution. It shows draft, synced, and in-flight work as one graph.

## Requirements

### Requirement: Two-pane layout
The workbench SHALL show a graph pane and a chat pane side by side. On viewports at least 1200px wide, the graph pane SHALL take 60% of the width and the chat pane 40%. On narrower viewports, the panes SHALL stack, with the graph first. The chat pane SHALL hold the planning session, or a worker's session that a person watches (`planning/worker-sessions`), and SHALL say which it holds. The workbench SHALL be a standalone application. It SHALL NOT be embedded in Sortie or in the tracker.

#### Scenario: Desktop layout
- **WHEN** the workbench opens at 1440px wide
- **THEN** the graph pane is 864px wide and the chat pane 576px

#### Scenario: The chat pane holds a worker
- **WHEN** a person watches the worker of `billing/b1`
- **THEN** the chat pane's header names `billing/b1` and its tracker identifier, and offers a return to planning

### Requirement: Graph flows from ready to done
The graph pane SHALL place each node in a column by the length of its longest chain of dependencies within the current view. Nodes with no dependencies in the view SHALL sit in the leftmost column. The view SHALL end on the right at a completion marker. The pane SHALL scroll horizontally when the columns do not fit. Edges SHALL run from blocking node to blocked node.

#### Scenario: A chain of three
- **WHEN** C depends on B and B depends on A
- **THEN** A, B, and C sit in three columns from left to right

### Requirement: Two levels of detail
The project level SHALL show only epics and the dependencies between epics. Opening an epic SHALL show only that epic's stories and the dependencies between them. A story's dependencies on stories in other epics SHALL be shown at the story level as references to those stories, and the person SHALL be able to hide them. The person SHALL be able to return to the project level in one action.

#### Scenario: Drilling down
- **WHEN** the person opens epic `billing`
- **THEN** the graph shows only `billing`'s stories
- **AND** a story that depends on `accounts-api/accounts-close` shows that dependency as a reference to it

### Requirement: Node encoding
Every node SHALL show its plan key or tracker identifier, its title, and its state. The border colour SHALL encode done, in progress, or not started. A node without a spec SHALL be visibly distinct from a node with one, by fill and not only by colour. An epic node SHALL show its stories' progress as done out of total. A node with Sortie runtime state SHALL show it as a badge: running, retrying, or budget held. A story SHALL also show its plan status: draft, held, ready, released, frozen, or needs re-review.

#### Scenario: An unplanned story
- **WHEN** a story has no spec coverage
- **THEN** its node has the unplanned fill and a "no spec" marker

#### Scenario: A running agent
- **WHEN** Sortie reports a running worker on a story
- **THEN** that story's node shows a running badge
- **AND** its epic shows that an agent is running in it

#### Scenario: A held story
- **WHEN** a story is approved but a blocker is not
- **THEN** its node reads "held"

### Requirement: One graph from three sources
The workbench backend SHALL build the graph from three sources, matching nodes by plan key:
- the validated plan graph, from running the plan validator on the store;
- Sortie's `/api/v1/plan/graph`;
- Sortie's runtime state.

A node only in the store SHALL appear as a draft. A node in both SHALL appear as synced and SHALL show the tracker's state. A node in the tracker but no longer in the store SHALL appear as orphaned. The backend SHALL never call a tracker directly.

#### Scenario: Draft beside synced
- **WHEN** `billing/invoice` is synced and the agent has just added `billing/tax` to the breakdown
- **THEN** both appear in the `billing` epic
- **AND** `billing/tax` is marked as a draft

### Requirement: Live redraw
When a file in the store's `openspec/` tree changes, the graph pane SHALL redraw within two seconds without a page reload, and SHALL keep the person's current level, selection, and scroll position. The graph pane SHALL refresh Sortie runtime state at least every ten seconds.

#### Scenario: The agent adds a deliverable
- **WHEN** the planning agent saves a breakdown with a new deliverable
- **THEN** the new node appears within two seconds
- **AND** the view stays on the same epic

### Requirement: Invalid plans are shown, not hidden
When the plan or a breakdown fails validation, the workbench SHALL keep showing the last valid graph. It SHALL show every validation error with the deliverable or change it names. Selecting an error SHALL select the affected node when that node exists.

#### Scenario: The agent introduces a cycle
- **WHEN** a saved breakdown contains a dependency cycle
- **THEN** the graph keeps its previous state
- **AND** the workbench lists the cycle with the deliverables involved

### Requirement: Selection details
Selecting a node SHALL show its details:
- spec reference and acceptance criteria;
- dependencies and what it unblocks;
- tracker link when synced;
- runtime state, and, for a running story whose broker reported, an offer to watch its worker;
- for a story, its plan status and why: the blockers that hold it, the reason it needs re-review, or that it is frozen; its approver and review gate.

To a person with the `approver` role, a selected story SHALL offer the actions its status allows: approve a draft, pull back a released story that has not started, cancel, and confirm a supersede that its replacement declares. A selected epic with no approved story SHALL offer to approve the epic. The epic view SHALL let an approver approve every draft story of the epic at once.

Selecting a node SHALL also offer it to the chat as context. With nothing selected, the workbench SHALL list what is ready to start, where agents are active, and which nodes lack a spec.

#### Scenario: Nothing selected
- **WHEN** no node is selected at the project level
- **THEN** the workbench lists the epics that are ready to start, those with agent activity, and those without a spec

#### Scenario: A planner selects a draft
- **WHEN** a person with only the `planner` role selects a draft story
- **THEN** no approve action is offered

#### Scenario: A running story offers its worker
- **WHEN** a person selects a story whose worker runs and whose broker reported
- **THEN** its details offer to watch the worker

### Requirement: Access
The workbench SHALL require a person to sign in before showing any plan or chat. Sign-in and roles SHALL follow `planning/workbench-identity`. It SHALL use its own server-side credentials for Sortie and `acp-broker`, and SHALL never expose those credentials, or any identity provider token, to the browser.

#### Scenario: Credentials stay server-side
- **WHEN** a person uses the workbench
- **THEN** no response to the browser contains the Sortie or broker token

#### Scenario: Signed out
- **WHEN** a person without a session opens a project
- **THEN** the workbench shows no plan or chat before they sign in

### Requirement: The approved plan syncs on its own
The workbench SHALL sync a project's plan to the tracker, through Sortie's preview and apply, without asking for confirmation. It SHALL start a sync no more than 2 seconds after any of these: an approval, a pull-back, a cancel, a confirmed supersede, or a change to the project's validated graph. It SHALL run at most one sync of a project at a time. A trigger during a sync SHALL cause exactly one more sync after it. The graph it sends SHALL carry, for each story, its approval, `release`, `review`, `approved_by`, and `approved_at`. While the plan is invalid, the workbench SHALL NOT sync it. When Sortie reports a missing tracker capability, it SHALL NOT apply.

#### Scenario: Approval starts the work
- **WHEN** an approver approves story `billing/b1`, whose blockers are all approved or merged
- **THEN** within 2 seconds the workbench syncs, and `billing/b1` is released
- **AND** no dialog asks the person to confirm

#### Scenario: Several approvals in a row
- **WHEN** an approver approves three stories, one after another, while a sync runs
- **THEN** the workbench runs one more sync after the running one, and that sync carries all three approvals

#### Scenario: An invalid plan
- **WHEN** the planning agent leaves the plan invalid
- **THEN** no sync runs until the plan is valid again
- **AND** the top bar says the tracker is not updated because the plan is invalid

### Requirement: A release asks Sortie to poll at once
After a sync that released at least one story, the workbench SHALL ask Sortie to poll its tracker at once (`POST /api/v1/refresh`, with Sortie's control token). A failure of that request SHALL NOT fail the sync; the story then starts at Sortie's next poll.

#### Scenario: A released story starts without waiting for the poll
- **WHEN** a sync releases `billing/b1`
- **THEN** the workbench calls Sortie's refresh once
- **AND** Sortie dispatches `billing/b1` on that poll, not on the next timed poll

### Requirement: The tracker is never shown out of date
Syncing SHALL be invisible. The workbench SHALL NOT show a sync status, a sync time, or the word "sync" while the tracker matches the plan, or while a sync runs. A story that is not approved SHALL read "Not approved", never "Not synced". When a sync fails, the top bar SHALL say that the tracker is not updated, and why, in words a person acts on; opening it SHALL show the failed write, if any, and when the next try runs. A failed sync SHALL be retried with backoff of at most 60 seconds, and at the next trigger. A person with the `planner` role SHALL be able to retry a failed sync at once. The notice SHALL disappear when a sync succeeds. A read-only workbench SHALL say it is read-only.

#### Scenario: Sortie is unreachable
- **WHEN** a sync fails because Sortie does not answer
- **THEN** the top bar says the tracker is not updated, because Sortie is unreachable
- **AND** the workbench retries within 60 seconds, and the notice disappears once a sync succeeds

#### Scenario: Nothing to say
- **WHEN** the last sync succeeded, or a sync is running, or none has run yet
- **THEN** the top bar shows nothing about the tracker

#### Scenario: A story nobody approved
- **WHEN** `billing/tax` is a draft
- **THEN** its node reads "Not approved"

### Requirement: A delivered story reads as done
The workbench SHALL look up each pull request a story names, on GitHub, with a token from its environment. When every one is merged, the story SHALL read as Done, with a link to each pull request and its merge commit, wherever and however the work was done. It SHALL count as done for its epic's progress and as approved and done for the release gate, so a story that depends on it can be released. It SHALL offer no Approve, and a sync SHALL NOT release it. When a pull request is open, closed without merging, or cannot be looked up, the story SHALL read "Delivery not confirmed", with the pull request and the reason, and SHALL count as not done. The workbench SHALL look a pull request up again at least every ten minutes until it is merged, and never again after.

#### Scenario: Merged by hand
- **WHEN** `homelab-image` names `ortusnova/homelab#85`, which is merged
- **THEN** its node reads Done, links to `ortusnova/homelab#85`, and offers no Approve
- **AND** a sync does not release it

#### Scenario: A dependent is released
- **WHEN** `homelab-pilot` is approved and depends on `taichi-instance` and `smolvm-machine-shape`
- **AND** `taichi-instance` is delivered and `smolvm-machine-shape` is approved
- **THEN** `homelab-pilot` is ready

#### Scenario: Not merged yet
- **WHEN** a story names a pull request that is still open
- **THEN** it reads "Delivery not confirmed", naming the pull request and that it is open
- **AND** it reads Done within ten minutes of the merge, without a reload
