# Engineering constitution

Build a small messaging service that a second application could use without teaching it about Campusly. Both direct and group conversations can contain humans, agents or services. Keep conversation type, discoverability, admission and member capabilities independent. The owner's generic-engine clarification supersedes the historical rules about activities, link-only joins, student roles and private inquiries. Existing integrations keep their own product contracts.

## Ownership and trust

Core owns people, organizations, activities and business eligibility. It issues short-lived credentials or authorizes its adapter to provision resources. Messaging verifies identity locally and owns the final decision on every resource operation. AI owns its tools, memory and inference. A machine speaks as itself. Delegation requires a separately designed, auditable grant. The services may share a PostgreSQL installation, but each has its own database and credentials. Never read another service's tables. Ordinary writes and history must work through an issuer outage while a valid credential lasts.

Explicit owner decisions govern scope. Accepted ADRs govern intended design. Checked-in source and revision-specific runtime evidence govern claims about behavior. A plan, historical report or passing mock does not establish a current guarantee. Record disagreements and test the smallest question that resolves them.

## Implementation and operations

Use gofmt, standard Go naming, context-aware I/O, bounded requests, parameterized SQL and explicit transaction boundaries. Keep entry points in cmd, private packages under internal and external contracts in api and docs/contracts. Add a package when it owns a concrete responsibility. Pin dependencies, commit go.sum and explain material additions. Keep migrations ordered and immutable after release. Apply migrations transactionally, serialize competing migrators and check compatibility before serving. Review rollback, backups and data loss before evolving a deployed schema.

Version HTTP paths and event types. Add optional fields compatibly, and introduce a new version for breaking semantics. Document stable client errors and uncertain commit outcomes. Bound resource use. Log categories and operation outcomes in structured form. Keep tokens, user content, resource identifiers and database URLs out of logs, metric labels and evidence. Use synthetic accounts locally. Keep development signing keys away from the service. Require TLS at trusted ingress before any shared deployment.

## Evidence and handoff

Inspect the current implementation and alternatives before editing. Update ADRs and diagrams for boundary changes. Run focused tests for each affected path including denial, retry, concurrency or partial failure when relevant. Use disposable PostgreSQL for database guarantees. Record command, environment, commit, output and omissions. Keep contextual local commits. Develop each task on a branch in an isolated worktree rather than directly on `development`, merge code, schema or infrastructure changes only after verification passes on a clean tree, and mark verified milestone baselines (code plus evidence and handoff) with immutable annotated local tags (`<milestone>-<state>`). Never touch Core branches, deploy, publish, push, spend, submit or advance beyond an authorized milestone by implication.

Before measurement, freeze hypotheses, workload, functional equivalence, exclusions and analysis. Save raw failures and provenance. A graph must resolve to a revision, manifest, raw samples and analysis. Keep historical evidence separate. Every substantive milestone updates the living report, engineering log or handoff, and a problem-oriented blog or story-driven learning chapter under `docs/learning/`. Include what a reader can reproduce and what could disprove an interpretation.

IMPLEMENTED means source exists. TESTED names a check that ran. OBSERVED records its outcome. VERIFIED requires evidence for a bounded claim. PROPOSED identifies a design awaiting implementation or decision. PENDING names an open item. A milestone exit needs an executable handoff, test outcomes, an immutable annotated baseline tag and limitations. OWNER ACCEPTANCE REQUIRED remains until the owner explicitly accepts. Track owner teach-back and academic review separately.
