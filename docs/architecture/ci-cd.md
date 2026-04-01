# CI/CD Architecture

> **Workflows:** `.github/workflows/`
> **Helper scripts:** `.github/scripts/`

---

## Overview

Alchemy uses GitHub Actions for all CI/CD automation. The system is built around reusable
workflows that handle individual concerns (test, publish wheels, deploy, smoke test) and
orchestration workflows that compose them into deployment pipelines.

---

## Workflow Inventory

### Orchestration Workflows

| Workflow | Trigger | Purpose |
|----------|---------|---------|
| `promote-release.yml` | `workflow_dispatch` | **Primary release path.** Sequential promotion: branch → stage → validate → tag → prod → validate |
| `deploy-from-tag.yml` | `workflow_dispatch` | **Rollback.** Deploy a previous version tag directly to prod |
| `create-release-from-tag.yml` | `workflow_dispatch`, `push: tags v*` | **Legacy.** Original parallel release workflow. Superseded by `promote-release.yml` |
| `ctl-dev-deploy.yml` | `push: dev`, `pull_request: dev`, `workflow_dispatch` | Auto-deploy to ctl-dev on merge |
| `ctl-external-contractors-deploy.yml` | `push: dev`, `pull_request: dev`, `workflow_dispatch` | Auto-deploy to external contractors |
| `ctl-stage-deploy.yml` | `workflow_dispatch` | Manual standalone stage deploy |
| `ctl-prod-deploy.yml` | `workflow_dispatch` | Manual break-glass prod deploy (emergency rollback) |
| `tai-prod-deploy.yml` | `workflow_dispatch` | Manual TAI Ireland prod deploy |

### Reusable Workflows

| Workflow | Interface | Purpose |
|----------|-----------|---------|
| `unit-tests.yml` | `workflow_call` | pytest + ruff lint/format (two parallel jobs: `test` + `lint`) |
| `deploy-databricks.yml` | `workflow_call` | Validate credentials → `databricks bundle deploy`. Outputs `deploy_timestamp` |
| `publish-public-wheels.yml` | `workflow_call` | Download PyPI wheels (pycryptodome, phonenumbers) → upload to UC Volume |
| `publish-private-wheels.yml` | `workflow_call` | `uv build` Alchemy wheel → upload to UC Volume |
| `smoke-tests.yml` | `workflow_call` | Run post-deploy CDC smoke tests. Accepts optional `deploy_timestamp` |
| `wait-for-pipeline-health.yml` | `workflow_call` | Poll Databricks Pipelines API until all DLT pipelines have a post-deploy successful update |

---

## Standard Release: `promote-release.yml`

The primary path for shipping new code to production. Replaces the old parallel fan-out
with a single sequential workflow.

### Inputs

| Input | Type | Default | Description |
|-------|------|---------|-------------|
| `VERSION_INCREMENT` | choice | `minor` | `major`, `minor`, or `patch` |
| `SOURCE_BRANCH` | string | `dev` | Branch to build and deploy from |

### Concurrency

```yaml
concurrency:
  group: deploy-prod        # shared with deploy-from-tag.yml
  cancel-in-progress: false  # queues, never cancels in-flight
```

### Job Dependency Chain

```
unit-tests
    ├── publish-public-wheels-stage ─┐
    └── publish-private-wheel-stage ─┤
                                     ▼
                              deploy-stage
                                     │
                                     ▼
                     wait-for-pipeline-health-stage
                                     │
                                     ▼
                           smoke-test-stage          ← BLOCKING GATE
                                     │
                                     ▼
                  create-version-tag-and-release      ← tag only after validation
                                     │
                                     ▼
                          [PROD APPROVAL GATE]        ← GitHub environment protection
                                     │
    ├── publish-public-wheels-prod ──┐
    └── publish-private-wheel-prod ──┤
                                     ▼
                           deploy-ctl-prod
                                     │
                                     ▼
                     wait-for-pipeline-health-prod
                                     │
                                     ▼
                           smoke-test-prod           ← BLOCKING GATE
                                     │
                                     ▼
                        post-release-summary          ← updates GitHub Release body
```

### Key Design Decisions

**Tag created after stage validation.** The tag and GitHub Release are created only after
stage deploy + pipeline health + smoke tests all pass. Every tagged version is known-good in stage.
Failed stage runs never produce a tag.

**Stage builds from branch, prod builds from tag.** Stage publish jobs use `SOURCE_BRANCH`
as the git ref (the tag doesn't exist yet). Prod publish jobs use the newly created tag.
Wheels are rebuilt per environment — immutable artifact promotion is deferred.

**Approval gate via GitHub environment.** The prod publish jobs target `ctl-databricks/ctl-prod`,
which has environment protection rules requiring reviewer approval. The approver can see all
stage jobs are green before deciding.

**Post-release summary runs `if: always()`.** Even if prod smoke tests fail, the summary
job updates the GitHub Release body with the status of each stage.

---

## Rollback: `deploy-from-tag.yml`

Deploys a previous version tag directly to prod, bypassing stage. Used when prod is broken
and needs to revert immediately.

### Inputs

| Input | Type | Description |
|-------|------|-------------|
| `version` | string (required) | Version tag to roll back to (e.g., `v1.7.0`) |

### Flow

```
validate (log rollback context, remind about Slack thread)
    ↓
unit-tests (against the tag)
    ↓
[PROD APPROVAL GATE]
    ↓
publish-public-wheels-prod + publish-private-wheel-prod
    ↓
deploy-ctl-prod
    ↓
wait-for-pipeline-health-prod
    ↓
smoke-test-prod
    ↓
summary
```

### When to Use

1. Post in `#build-data-eng-internal`: "Rolling back prod to vX.Y.Z — [reason]"
2. Trigger `deploy-from-tag.yml` with `version: vX.Y.Z`
3. Wait for unit tests to pass
4. Approve the prod environment gate
5. Monitor pipeline health and smoke tests

### Important

Rollback redeploys code only. Data written by the broken version is not reverted. For data
issues: reprocess from S3 (Bronze) → Bronze (Silver) → Silver (Gold).

---

## Pipeline Health Check: `wait-for-pipeline-health.yml`

### Why It Exists

Streaming DLT pipelines run continuously. After `databricks bundle deploy`, the pipeline
picks up new code on its next micro-batch — seconds or minutes later. Without this check,
smoke tests may validate pre-deploy data.

### How It Works

1. Discovers all pipelines matching the environment prefix (e.g., `[stage]`, `[prod]`)
2. Polls the Databricks Pipelines API every 30 seconds
3. For each pipeline, checks:
   - **Failure:** `FAILED` state or `UNHEALTHY` health → immediate failure
   - **Success:** At least one update completed after `deploy_timestamp` → healthy
4. Succeeds when all pipelines have a post-deploy successful update
5. Fails on timeout (default 10 minutes)

### Inputs

| Input | Default | Description |
|-------|---------|-------------|
| `environment` | required | Databricks environment (e.g., `ctl-stage`) |
| `github_environment` | required | GitHub environment for credential access |
| `deploy_timestamp` | required | ISO8601 timestamp of deploy start |
| `timeout_minutes` | `10` | Maximum wait time |
| `poll_interval_seconds` | `30` | Polling interval |

---

## Dev Deploy: `ctl-dev-deploy.yml`

Triggered automatically on push to `dev` (merge) and on pull requests to `dev`.

```
publish-public-wheels ─┐
publish-private-wheel ─┤
                       ▼
                      test (unit-tests.yml)
                       │
                       ▼
                   deploy-dev (deploy-databricks.yml)
```

This means every PR triggers a full deploy to the dev workspace — a known issue documented
in the CI/CD gaps analysis. Multiple concurrent PRs can overwrite each other's deployments.

---

## Reusable Deploy: `deploy-databricks.yml`

The shared deployment core used by all orchestration workflows.

### Jobs

1. **validate**: Fetches AWS credentials via OIDC, retrieves Databricks token from Secrets
   Manager, validates bundle configuration
2. **deploy**: Runs `databricks bundle deploy -t {dab_target} --force --auto-approve`, sends
   Datadog DORA deployment events (start + finish/failure)

### Inputs

| Input | Description |
|-------|-------------|
| `environment` | Target (e.g., `ctl-stage`, `ctl-prod`) |
| `dab_target` | DAB target name (e.g., `stage`, `prod`) |
| `aws_region` | AWS region for secrets |
| `git_ref` | Branch, tag, or SHA to checkout |
| `github_environment` | GitHub environment for protection rules |
| `auto_approve` | Skip interactive prompts (default: `true`) |

### Outputs

| Output | Description |
|--------|-------------|
| `deploy_timestamp` | ISO8601 timestamp of deploy start (`YYYY-MM-DDTHH:MM:SSZ`) |

---

## Wheel Publishing

Two reusable workflows handle wheel publishing to Databricks UC Volumes:

### `publish-public-wheels.yml`

Downloads third-party wheels from PyPI and uploads to the target environment's UC Volume:
- `pycryptodome==3.23.0`
- `phonenumbers==9.0.21`

Target: `dbfs:/Volumes/ctl_{project_packages_group}_silver/commons/external_libraries/`

### `publish-private-wheels.yml`

Builds the Alchemy wheel (`uv build`) and uploads to the same UC Volume. Accepts an optional
`git_ref` to build from a specific branch/tag/SHA.

---

## Concurrency Rules

Both prod-targeting workflows share a concurrency group:

| Workflow | Group | Cancel |
|----------|-------|--------|
| `promote-release.yml` | `deploy-prod` | `false` (queues) |
| `deploy-from-tag.yml` | `deploy-prod` | `false` (queues) |

This prevents simultaneous deployments to prod from different workflows.

---

## Observability

### Datadog DORA Events

`deploy-databricks.yml` sends deployment lifecycle events to Datadog:
- **Start event:** Sent before `databricks bundle deploy`
- **Finish event:** Sent on success
- **Failure event:** Sent on failure via `.github/scripts/report_failure_events.js`

Service: `alchemy`, Team: `data-engineering`

### GitHub Actions Artifacts

| Workflow | Artifact | Retention |
|----------|----------|-----------|
| `unit-tests.yml` | `test-results.xml`, `coverage.xml` | 30 days |
| `smoke-tests.yml` | `smoke-results.xml` | 30 days |

---

## Trigger Summary

| Event | What Runs |
|-------|-----------|
| PR opened to `dev` | `unit-tests.yml` (lint + test), `ctl-dev-deploy.yml`, `ctl-external-contractors-deploy.yml` |
| Push to `dev` (merge) | `ctl-dev-deploy.yml`, `ctl-external-contractors-deploy.yml` |
| Manual: promote release | `promote-release.yml` (full sequential pipeline) |
| Manual: rollback | `deploy-from-tag.yml` (tag → prod) |
| Manual: stage deploy | `ctl-stage-deploy.yml` (standalone) |
| Manual: prod deploy (break-glass) | `ctl-prod-deploy.yml` |
| Manual: tai-prod deploy | `tai-prod-deploy.yml` |
