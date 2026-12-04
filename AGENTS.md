# Campusly Messaging

This is a generic messaging engine. Human and machine DMs and groups are first-class. Visibility, discovery, admission and authority are separate policies. The founding clarification supersedes the old activity-room rules. Campusly-specific decisions belong in Core's adapter.

Read in order: [constitution](docs/engineering/constitution.md), [decisions](docs/decisions/foundation.md), [contracts](docs/contracts/protocol.md), [roadmap](docs/engineering/roadmap.md), [current handoff](docs/handoff/F0.md), then the selected task's code and tests. Run git status and inspect history before editing. The roadmap describes possible work. An owner request selects a task. Keep local verification, experiments, owner acceptance and submission distinct.

## Repository workflow

- **Branches and worktrees:** Start each task from `main` on a task branch (for example `t3/<task>` or `<milestone>/<task>`) in its own worktree; do not develop directly on `main`. Run `make down` before switching branches on the default port (Compose project and PostgreSQL volume are branch-scoped via `Makefile`).
- **Verification and merge gate:** Merge code, schema, or infra work into `main` only after `make check` and `make verify` pass on a clean tree (prepend the README Go toolchain path if `go` is not on `PATH`). Commit code first, verify at that exact SHA, then record the SHA, commands, and outcomes in `docs/engineering/evidence/` and update the current handoff and report before claiming a milestone.
- **Tags:** Create annotated local tags only on a verified milestone baseline accompanied by its evidence and handoff commit, named `<milestone>-<state>` (for example `f0-hardened`, `f0-verified`, `f1-verified`). Never move or delete an existing tag.
- **Migrations:** New migrations take the next ordinal (`002_<name>.sql`, …) and are append-only — never edit a released migration (`001_foundation.sql`, etc.). Register each migration in `migrations/migrate.go` (`registry` with SHA-256 checksum and explicit `MinSupportedVersion`/`MaxSupportedVersion`), verify fresh and upgrade paths against real PostgreSQL in `tests/integration.py`, and document rollback, backup, and data-loss handling (no destructive down migrations).
- **Authorization boundaries:** Never push, publish, deploy, open a PR, or touch Core branches without explicit owner authorization (normative rules live in [constitution.md](docs/engineering/constitution.md)).
