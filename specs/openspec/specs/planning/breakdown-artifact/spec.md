# planning/breakdown-artifact Specification

## Purpose
Records how one OpenSpec change will be built, as a typed, versioned data file. The file lists the change's deliverables and the dependencies among them. People can review it and every tool can check it against the same published schema.

## Requirements

### Requirement: Breakdown file in every planned change
A change that uses the planning schema SHALL have a `breakdown.yaml` artifact in its change directory. The schema SHALL make `breakdown.yaml` depend on the specs and design, so it can be written only once both exist. A change without a `breakdown.yaml` SHALL count as unplanned.

#### Scenario: Status lists the breakdown
- **WHEN** a person runs `openspec status` for a change that uses the planning schema
- **THEN** `breakdown` appears among the change's artifacts
- **AND** it is blocked until the specs and design are complete

#### Scenario: A change with no breakdown
- **WHEN** a change has a proposal but no `breakdown.yaml`
- **THEN** every tool that reads the plan treats the change as unplanned

### Requirement: Published schema
The breakdown format SHALL be defined by a versioned JSON Schema file, checked into the spec store. Every breakdown SHALL carry `schema_version`. The schema SHALL define these fields:
- the top-level `status` and `approved_digest`, both optional and deprecated: they are read only to import approvals made before approvals moved to the workbench;
- the top-level `repository`, optional and kebab-case: the repository every deliverable lands in, by the name configured in the control plane's project repository registry;
- a list `deliverables`.

Each deliverable SHALL have these fields:
- `id`, kebab-case;
- `title`;
- `kind`, either `story` or `enabler`;
- `depends_on`, a list of refs. A ref is a deliverable id in the same change, or `<change-name>/<id>` for a deliverable in another change;
- `covers`, a list of requirement refs in the form `<capability-path>#<requirement name>`;
- `acceptance_criteria`, a list of at least one string;
- `notes`, an optional string;
- `review`, optional, `human` or `criteria`;
- `supersedes`, optional, a ref to the deliverable it replaces;
- `repository`, optional and kebab-case, which overrides the top-level `repository`.

Unknown fields SHALL be rejected.

#### Scenario: A file that breaks the schema
- **WHEN** a deliverable has `kind: task`
- **THEN** checking the file against the schema fails
- **AND** the error names the deliverable and the field

#### Scenario: An unsupported version
- **WHEN** a breakdown's `schema_version` is newer than the version a tool supports
- **THEN** the tool refuses to read the file and names both versions

#### Scenario: A breakdown without status
- **WHEN** a breakdown has no `status`
- **THEN** it passes the schema

#### Scenario: A repository name with a space
- **WHEN** a deliverable has `repository: Not OK`
- **THEN** checking the file against the schema fails
- **AND** the error names the deliverable and `repository`

### Requirement: Story approval before sync
Approval SHALL be recorded per story by the plan workbench (`planning/story-approval`), never in the breakdown file. Only stories that read as approved SHALL be synced. A breakdown's `status` SHALL NOT approve anything.

#### Scenario: Draft stories are not synced
- **WHEN** a story has no approval, or its content changed since its approval
- **THEN** a sync skips that story and reports it as a draft

#### Scenario: A status in the file
- **WHEN** a breakdown says `status: approved` and the workbench holds no approval for its stories, after the one-time import
- **THEN** its stories read as draft

### Requirement: A story names the pull request that delivered it
A breakdown's deliverable SHALL accept an optional `delivered_by`: a list of one or more pull requests, each `owner/repo#number`. The plan validator SHALL refuse any other form, naming the deliverable and the value. The breakdown schema SHALL declare the field. `delivered_by` SHALL NOT count toward the digest a story's approval covers, so naming the pull request neither returns an approved story to draft nor counts as an edit to a started one.

#### Scenario: Built by hand
- **WHEN** `deploy-pipeline/service-image` carries `delivered_by: [example-org/service#85]`
- **THEN** the plan validates

#### Scenario: Not a pull request
- **WHEN** a deliverable carries `delivered_by: [service#85]`
- **THEN** validation fails, naming the deliverable and `service#85`

#### Scenario: A store whose schema predates the field
- **WHEN** the workbench opens a project whose store holds the workbench's older breakdown schema
- **THEN** it writes the current schema into the store, and `delivered_by` validates
