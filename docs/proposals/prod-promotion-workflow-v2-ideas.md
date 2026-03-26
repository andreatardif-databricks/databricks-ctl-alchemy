
# Deployment Scenarios & Solutions

**Project:** Alchemy
**Author:** Data Engineering
**Date:** 2026-03-25
**Status:** Draft — recorded for team discussion

---

## Workflows Referenced

| Workflow | Purpose |
|---|---|
| `promote-release.yml` | Standard promotion: branch → stage → validate → tag → prod |
| `deploy-from-tag.yml` | Selective deployment: existing tag → stage or prod independently |

---

## Scenario 1: Standard Release

### Situation

```
source: dev branch (latest)
stage:  v1.1.0
prod:   v1.1.0
goal:   ship v1.2.0
```

### Solution: `promote-release.yml`

```
workflow_dispatch(SOURCE_BRANCH: dev, VERSION_INCREMENT: minor)
         │
         ▼
    unit tests (from dev)
         │
         ▼
    publish wheels → deploy to ctl-stage (from dev branch)
         │
         ▼
    wait-for-pipeline-health (stage)
         │
         ▼
    smoke-tests (stage)  ← BLOCKING
         │
         ▼
    CREATE TAG v1.2.0  ← tag only exists after stage passed
         │
         ▼
    human approval gate
    "Deploying v1.2.0 to prod. Stage: ✅"
         │
         ▼
    publish wheels → deploy to ctl-prod (from tag v1.2.0)
         │
         ▼
    wait-for-pipeline-health (prod)
         │
         ▼
    smoke-tests (prod)  ← BLOCKING
         │
         ▼
    Slack: ✅ prod is now v1.2.0
```

### State after

```
stage:  v1.2.0
prod:   v1.2.0
```

---

## Scenario 2: Stage Ahead — Promote Older Version to Prod

### Situation

Stage has moved ahead to v2.0 but prod still needs to catch up
incrementally (e.g., v1.5 → v1.6 → v1.7 → v1.8).
Skipping versions may break schema migrations or data transformations
designed to run incrementally.

```
stage:  v2.0
prod:   v1.5.0
goal:   promote v1.6.0 → v1.7.0 → v1.8.0 one at a time
```

### Solution: `deploy-from-tag.yml` (repeated per version)

```
workflow_dispatch(version: v1.6.0, target: prod)
         │
         ▼
    VALIDATE
    "prod is at v1.5.0 → promoting v1.6.0"
    "stage is at v2.0 — not affected"
         │
         ▼
    unit tests (against tag v1.6.0)
         │
         ▼
    human approval gate
         │
         ▼
    publish wheels → deploy to ctl-prod (tag v1.6.0)
         │
         ▼
    wait-for-pipeline-health (prod)
         │
         ▼
    smoke-tests (prod)  ← BLOCKING
         │
         ▼
    Slack: ✅ prod is now v1.6.0

── repeat for v1.7.0, v1.8.0 ──
```

### State after (each step)

```
stage:  v2.0          (unchanged throughout)
prod:   v1.6.0 → v1.7.0 → v1.8.0
```

### Key guarantee

Stage is never touched. The tag was previously created by
`promote-release.yml`, meaning it already passed stage smoke tests
at the time it was originally validated.

---

## Scenario 3: Hotfix — Prod Needs a Fix While Stage is Ahead

### Situation

Stage is running v2.0 with breaking changes. Prod has a critical
bug at v1.9.0 that cannot wait for v2.0 to stabilise.

```
stage:  v2.0   ← ongoing development, must not be disturbed
prod:   v1.9.0 ← has a critical bug
goal:   ship v1.9.1 to prod only
```

### Solution: hotfix branch + `deploy-from-tag.yml`

**Step 1 — Create the hotfix locally:**

```bash
git checkout -b hotfix/v1.9.1 v1.9.0   # branch from the prod tag
# apply fix
git commit -m "fix: ..."
git push origin hotfix/v1.9.1
```

**Step 2 — Validate on stage (optional but recommended):**

```
workflow_dispatch(version: hotfix/v1.9.1, target: stage)
```

This deploys the hotfix branch to stage to validate it without
creating a tag yet. Stage moves temporarily to the hotfix code but
v2.0 is safely on a separate branch.

**Step 3 — Promote to prod:**

```
workflow_dispatch(version: v1.9.1, target: prod, skip_stage_validation: true)
         │
         ▼
    VALIDATE
    "prod is at v1.9.0 → promoting v1.9.1 (HOTFIX)"
    "stage is at v2.0 — stage validation skipped"
    ⚠️  requires explicit team agreement (Slack thread)
         │
         ▼
    unit tests (against tag v1.9.1)
         │
         ▼
    human approval gate   ← required even in hotfix mode
         │
         ▼
    publish wheels → deploy to ctl-prod (tag v1.9.1)
         │
         ▼
    wait-for-pipeline-health (prod)
         │
         ▼
    smoke-tests (prod)  ← BLOCKING
         │
         ▼
    Slack: ✅ prod is now v1.9.1 (HOTFIX — stage at v2.0)
            @oncall notified
```

### State after

```
stage:  v2.0    (completely untouched)
prod:   v1.9.1  (hotfix applied)
```

### The invariant holds

The invariant "prod ≤ stage" holds: v1.9.1 < v2.0 ✅

---

## Scenario 4: Rollback — Prod is Broken, Revert to Previous Version

### Situation

v1.8.0 was deployed to prod and something is wrong.
Need to go back to v1.7.0 immediately.

```
stage:  v1.8.0
prod:   v1.8.0  ← broken
goal:   roll back prod to v1.7.0
```

### Solution: `deploy-from-tag.yml` with a previous tag

```
workflow_dispatch(version: v1.7.0, target: prod, skip_stage_validation: true)
         │
         ▼
    VALIDATE
    "prod is at v1.8.0 → ROLLING BACK to v1.7.0"
    ⚠️  rollback mode — Slack thread required before approval
         │
         ▼
    unit tests (against tag v1.7.0)
         │
         ▼
    human approval gate
         │
         ▼
    publish wheels → deploy to ctl-prod (tag v1.7.0)
         │
         ▼
    wait-for-pipeline-health (prod)
         │
         ▼
    smoke-tests (prod)  ← BLOCKING
         │
         ▼
    Slack: ⬇️ prod ROLLED BACK to v1.7.0
            Previous: v1.8.0 | Reason: [link to incident]
```

### Important: rollback does not revert data

`databricks bundle deploy` redeploys code only. Data already
written by v1.8.0 is not reverted. For data issues:

- **Bronze:** reprocess from S3 (immutable raw source)
- **Silver:** reprocess from Bronze
- **Gold:** reprocess from Silver

---

## Scenario 5: Re-validate a Tag on Stage (No Prod Touch)

### Situation

A tag was created but the team wants to re-run stage smoke tests
against it before approving the prod gate (e.g., after an
infrastructure change in stage).

```
stage:  v1.5.0
prod:   v1.4.0
goal:   re-run stage validation for v1.5.0 without re-deploying prod
```

### Solution: `deploy-from-tag.yml` targeting stage only

```
workflow_dispatch(version: v1.5.0, target: stage)
         │
         ▼
    unit tests (against tag v1.5.0)
         │
         ▼
    publish wheels → deploy to ctl-stage (tag v1.5.0)
         │
         ▼
    wait-for-pipeline-health (stage)
         │
         ▼
    smoke-tests (stage)  ← BLOCKING
         │
         ▼
    Summary posted — no prod action taken
```

---

## Concurrency Rule (applies to all scenarios)

Only one promotion or targeted deploy should run at a time per
environment. Both workflows must declare:

```yaml
concurrency:
  group: deploy-${{ inputs.target_environment }}
  cancel-in-progress: false   # queue, never cancel mid-flight
```

This prevents two engineers from simultaneously deploying different
versions to the same environment and producing ambiguous pipeline
health evidence.

---

## Decision Tree: Which Workflow to Use?

```
Do you want to release new code from a branch?
    YES → promote-release.yml
            (builds, validates stage, creates tag, promotes to prod)

Do you need to deploy a specific existing tag?
    YES → deploy-from-tag.yml
            ├── to stage only?       target: stage
            ├── to prod (catch-up)?  target: prod
            ├── hotfix (bypass stg)? target: prod + skip_stage_validation: true
            └── rollback?            target: prod + previous tag
```

---

## Open Questions

1. Should `skip_stage_validation` require a named approver beyond
   the standard environment protection rule?
2. Should the version picker in `deploy-from-tag.yml` be restricted
   to tags that were created by `promote-release.yml`
   (i.e., already stage-validated), or allow any tag?
3. Should hotfix tags require a `hotfix/*` naming convention to be
   eligible for `skip_stage_validation`?
4. Should sequential catch-up (Scenario 2) be automated in a loop,
   or always one-version-at-a-time as a manual decision?
5. Should Slack notifications tag `@oncall` specifically for
   hotfixes and rollbacks?

---

## Future Ideas (to be discussed as a team)

### Open Questions from the Hotfix / Canary Discussion

- Should `skip_stage_validation` be an explicit input or an
  automatic behaviour when the target tag is older than the
  current stage version?
- Should hotfix tags require a specific naming convention
  (e.g., `hotfix/*`) to be eligible for `skip_stage_validation`?
- Should the Slack notification tag `@oncall` or `@data-eng`
  when a hotfix bypasses stage?

---

## Extra Option: Version-Tagged Canary Deployment in Stage

> **Status:** Not in scope — recorded as an alternative option for future
> discussion alongside `deploy-from-tag.yml`. The team will evaluate both
> approaches and decide on the best fit before implementation.
> **Raised by:** Alex, 2026-03-25
> **Inspired by:** The existing `dev_local` user-prefix isolation mechanism

### The Problem

When `deploy-from-tag.yml` promotes a version directly to prod
(catch-up scenario, hotfix, or rollback), that version may never
have touched the live stage environment at all. The tag was
created by `promote-release.yml` at some point in the past, but
stage has since moved to a newer version. Prod receives code that
has not been validated against the *current* stage infrastructure,
schemas, and Databricks runtime.

```
stage:  v2.0   (running now, fully validated)
prod:   v1.5.0
goal:   deploy v1.7.0 to prod

Problem: v1.7.0 was validated on stage months ago.
         Stage runtime may have changed since then.
         Deploying v1.7.0 to prod without re-validating is a risk.
```

### The Existing Mechanism: `user_prefix` in `dev_local`

The codebase already solves an identical isolation problem for
local development. In `environments/dev_local.yml`:

```yaml
targets:
  dev_local:
    mode: development
    bundle_env: dev
    user_prefix: ${workspace.current_user.short_name}_
```

This sets `user_prefix` to the developer's name (e.g.,
`amaramaldo_`), which flows through the DAB variables into
`pipelines.yml` Spark config, and is read in `pipeline_entry.py`
to prefix every DLT table name:

```
Normal stage table:   follow_up_prompts_ctl
Developer's table:    amaramaldo_follow_up_prompts_ctl
```

Both exist in the same `ctl_stage_bronze.chimeradb` schema.
The developer's work is fully isolated. Live stage is untouched.

**The proposal reuses this exact mechanism, replacing the
username with a sanitized version tag.**

### Proposed Solution: `stage_canary` DAB Target

#### New file: `environments/stage_canary.yml`

```yaml
targets:
  stage_canary:
    mode: development          # Same as dev_local — allows isolated deploy
    bundle_env: stage          # Reuses ctl-stage workspace and catalogs
    bundle_source_path: /Workspace/Shared/.bundle/${bundle.name}/canary-${var.version_tag}/files
    serverless: false
    user_prefix: ${var.version_tag}_   # e.g. "v1_7_0_"
    affiliate_suffix: "ctl"
    service_credential_name: "ctl-stage-us-east-1-aws-secrets-manager"
    name_prefix: "[stage-canary-${var.version_tag}]"
```

#### New variable: `version_tag` in `databricks.yml`

```yaml
variables:
  version_tag:
    default: "canary"
    description: "Sanitized version tag used as table/pipeline prefix (e.g. v1_7_0)"
```

#### How version tag sanitization works

Version `v1.7.0` is not valid as a SQL identifier prefix (dots
are illegal). The CI workflow sanitizes it before passing it to
DAB:

```bash
# In the GitHub Actions workflow:
VERSION="v1.7.0"
VERSION_TAG=$(echo "$VERSION" | sed 's/\./_/g')  # → "v1_7_0"
```

Then DAB is invoked with the variable override:

```bash
databricks bundle deploy \
  --target stage_canary \
  --var "version_tag=${VERSION_TAG}"
```

#### What gets created in the stage workspace

| Resource | Canary name | Normal stage name |
|---|---|---|
| Pipeline (Bronze) | `[stage-canary-v1.7.0] chimeradb-bronze-dlt-pipeline` | `[stage] chimeradb-bronze-dlt-pipeline` |
| Pipeline (Silver) | `[stage-canary-v1.7.0] chimeradb-silver-dlt-pipeline` | `[stage] chimeradb-silver-dlt-pipeline` |
| Bronze table | `ctl_stage_bronze.chimeradb.v1_7_0_follow_up_prompts_ctl` | `ctl_stage_bronze.chimeradb.follow_up_prompts_ctl` |
| Silver table | `ctl_stage_silver.chimeradb.v1_7_0_follow_up_prompts_ctl` | `ctl_stage_silver.chimeradb.follow_up_prompts_ctl` |

**Live stage tables and pipelines are completely untouched.**
Both run in parallel in the same workspace.

### How This Fits Into `deploy-from-tag.yml`

```
workflow_dispatch(version: v1.7.0, target: prod)
         │
         ▼
    unit tests (against tag v1.7.0)
         │
         ▼
┌────────────────────────────────────────────────────┐
│  CANARY PHASE  (new — runs in ctl-stage workspace) │
│                                                    │
│  1. databricks bundle deploy                       │
│     --target stage_canary                          │
│     --var "version_tag=v1_7_0"                     │
│                                                    │
│  2. wait-for-pipeline-health                       │
│     (polls [stage-canary-v1.7.0] pipelines)        │
│                                                    │
│  3. smoke-tests                                    │
│     TABLE_PREFIX=v1_7_0_ DATABRICKS_WORKSPACE=     │
│     ctl-stage  ← BLOCKING                         │
│                                                    │
│  Live stage (v2.0) untouched throughout            │
└──────────────────────┬─────────────────────────────┘
                       │
                       ▼
    human approval gate
    "Deploying v1.7.0 to PROD"
    "Canary on stage: ✅ passed"
    "Live stage version: v2.0 (unaffected)"
                       │
                       ▼
    publish wheels → deploy to ctl-prod (tag v1.7.0)
                       │
                       ▼
    wait-for-pipeline-health (prod)
                       │
                       ▼
    smoke-tests (prod) ← BLOCKING
                       │
                       ▼
    databricks bundle destroy --target stage_canary
    (teardown: removes canary pipelines and tables)
                       │
                       ▼
    Slack: ✅ prod is now v1.7.0
           Canary stage validation: passed
           Canary cleaned up: ✅
```

### What Requires Code Changes

| Change | Effort | Notes |
|---|---|---|
| `environments/stage_canary.yml` | ~30 min | New DAB target, copies `dev_local` pattern |
| `databricks.yml` — add `version_tag` variable | ~5 min | Default: `"canary"` |
| `deploy-from-tag.yml` — canary deploy/destroy jobs | ~2 hrs | New jobs wrapping existing `deploy-databricks.yml` |
| `smoke-tests.yml` — accept `table_prefix` input | ~30 min | Pass `TABLE_PREFIX` env var; canary smoke tests filter by prefix |
| `tests/smoke/conftest.py` — `table_prefix` fixture | ~30 min | Read `TABLE_PREFIX` env var; prepend to table name lookups |

**No changes needed to `pipeline_entry.py` or `config_loader.py`.**
The `user_prefix` mechanism already handles arbitrary string prefixes.

### Key Properties

- **Zero impact on live stage.** Canary uses isolated table names
  and isolated pipeline names in the same workspace.
- **Current-runtime validation.** The canary runs against the
  stage Databricks runtime at the moment of deployment, not at
  the time the tag was originally created.
- **Reuses existing infrastructure.** No new Databricks workspace
  or Unity Catalog needed.
- **Automatic teardown.** `bundle destroy` removes the canary
  pipelines and tables after prod smoke tests pass.
- **Consistent with the `dev_local` pattern.** The team already
  understands and maintains this mechanism.

### Lifecycle of a Canary Deployment

```
time ──────────────────────────────────────────────────────►

STAGE (live)    v2.0 ──────────────────────────────────────►
                       (completely unaffected)

STAGE (canary)         v1.7.0 deploy → bake → smoke → DESTROY
                       [stage-canary-v1.7.0] pipelines spin up
                       and spin down within the same workflow run

PROD                                          v1.7.0 ───────►
```

### Open Questions

- Should the canary be destroyed immediately after prod smoke
  tests pass, or kept for a configurable soak period for
  post-incident analysis?
- Should the `stage_canary` target reuse the same UC compute
  cluster as normal stage, or request a dedicated serverless
  compute to avoid resource contention?
- For the hotfix scenario (v1.9.1 while stage is at v2.0), does
  the canary need to validate v1.9.1 against stage schemas that
  were written by v2.0? Could there be schema incompatibilities
  that would cause a false negative?
- Should `databricks bundle destroy` be run with `--force` or
  require confirmation, given it permanently deletes tables?
