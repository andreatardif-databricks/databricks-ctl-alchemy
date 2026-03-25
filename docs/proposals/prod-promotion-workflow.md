# Proposal: Sequential Production Promotion Workflow

**Author:** Ankit / Data Engineering
**Date:** 2026-03-25
**Status:** Draft — ready for team review
**Ticket:** (create ticket before implementation)

---

## Problem Statement

The current release workflow (`create-release-from-tag.yml`) triggers stage and production
deployments **in parallel**. Both `deploy-ctl-prod` and `deploy-tai-prod` depend only on
`create-version-tag-and-release` — they do not depend on `deploy-stage` or any post-deploy
validation.

This means:

1. A reviewer can approve prod deployment **before stage has finished deploying**
2. Smoke tests are advisory — their results don't gate anything
3. Stage tests can be skipped via the `skip_tests` flag
4. There is no post-deploy verification for production

The `__DeleteVersion` incident (2026-03-23) proved this matters: a Databricks runtime upgrade
broke streaming table schemas in `ctl-stage` with zero code changes. Unit tests could not
have caught it. If prod had been approved before stage validation, the same breakage would
have hit production.

### Current Flow

```
create-release-from-tag.yml (workflow_dispatch)
    |
    v
unit tests --> create tag + release
    |
    +---> publish wheels (stage) --> deploy stage --> smoke tests (ADVISORY)
    |
    +---> ctl-prod-deploy.yml (PARALLEL — no dependency on stage)
    |         publish wheels (prod) --> unit tests --> deploy ctl-prod
    |
    +---> tai-prod-deploy.yml (PARALLEL — no dependency on stage)
```

---

## Proposed Solution

Replace the parallel fan-out with a **single sequential promotion workflow** that reuses
all existing reusable workflows but changes the orchestration.

### Core Principles

1. **Sequential promotion** — each environment depends on the previous one succeeding
2. **Automated quality gates** — smoke tests are blocking, not advisory
3. **Structured human gates** — prod approval backed by a documented checklist
4. **Post-deploy verification everywhere** — stage AND prod get smoke-tested
5. **Pipeline health validation** — wait for streaming pipelines to stabilize before
   running smoke tests (ensures tests validate new code, not stale pre-deploy state)
6. **Tag only what's validated** — git tags and GitHub Releases are created only after
   stage passes all quality gates, so every tagged version is known-good in stage

### Target Flow

```
promote-release.yml (single workflow, workflow_dispatch)
    |
    v
BUILD: unit tests + lint
    |
    v
STAGE DEPLOY: publish wheels (from commit SHA) --> deploy to ctl-stage
    |
    v
STAGE BAKE: wait for pipelines to process ≥1 update post-deploy
    |
    v
STAGE VALIDATE: smoke tests + post-deploy data quality (BLOCKING)
    |
    v
TAG: create git tag + GitHub Release (only after stage is validated)
    |
    v
PROD GATE: GitHub environment approval (ctl-databricks/ctl-prod)
           Approver follows documented checklist.
           Cannot approve until all stage jobs are green.
    |
    v
PROD DEPLOY: publish wheels (from tag) --> deploy to ctl-prod
    |
    v
PROD BAKE: wait for pipelines to process ≥1 update post-deploy
    |
    v
PROD VALIDATE: smoke tests + post-deploy data quality (BLOCKING)
    |
    v
DONE: summary posted to GitHub Release
```

---

## Detailed Design

### Job Dependency Graph

```mermaid
flowchart TD
    subgraph "BUILD"
        A[unit-tests]
    end

    subgraph "STAGE"
        A --> C1[publish-public-wheels-stage]
        A --> C2[publish-private-wheel-stage]
        C1 --> D[deploy-stage]
        C2 --> D
    end

    subgraph "STAGE VALIDATE"
        D --> E[wait-for-pipeline-health-stage]
        E --> F[smoke-test-stage]
    end

    subgraph "TAG"
        F --> B[create-version-tag-and-release]
    end

    subgraph "PROD GATE"
        B --> G["GitHub environment approval\n(ctl-databricks/ctl-prod)"]
    end

    subgraph "PROD"
        G --> H1[publish-public-wheels-prod]
        G --> H2[publish-private-wheel-prod]
        H1 --> I[deploy-ctl-prod]
        H2 --> I
    end

    subgraph "PROD VALIDATE"
        I --> J[wait-for-pipeline-health-prod]
        J --> K[smoke-test-prod]
    end

    K --> L[post-release-summary]

    style F fill:#ff6b6b,color:#fff
    style B fill:#51cf66,color:#fff
    style G fill:#f9ca24,color:#333
    style K fill:#ff6b6b,color:#fff
```

### Job Specifications

Each job below reuses an existing reusable workflow or introduces a small new one.

#### 1. `unit-tests`

- **Reuses:** `.github/workflows/unit-tests.yml` (unchanged)
- **Environment:** `ctl-databricks/ctl-stage`
- **Change from current:** No `skip_tests` flag. Tests always run.

#### 2. `publish-public-wheels-stage` + `publish-private-wheel-stage`

- **Reuses:** `.github/workflows/publish-public-wheels.yml`, `.github/workflows/publish-private-wheels.yml`
- **Depends on:** `unit-tests`
- **Parallel:** These two run in parallel with each other
- **Git ref:** Commit SHA from the workflow trigger (tag does not exist yet)
- **Change needed:** Publish workflows must accept a commit SHA ref in addition to a tag.
  The version string for the wheel can be derived from the calculated version output
  (passed as an input) rather than from the git tag.

#### 3. `deploy-stage`

- **Reuses:** `.github/workflows/deploy-databricks.yml` (unchanged)
- **Depends on:** Both stage publish jobs
- **Target:** `dab_target: stage`, `environment: ctl-stage`

#### 4. `wait-for-pipeline-health-stage` (NEW)

- **Depends on:** `deploy-stage`
- **Purpose:** Wait for streaming DLT pipelines to process at least one successful update
  after the deploy timestamp, confirming the new code is running and healthy
- **Mechanism:** Poll the Databricks Pipelines API every 30 seconds for up to 10 minutes
- **Success criteria:** All expected pipelines have `state: RUNNING` and their latest update
  completed successfully with a timestamp after the deploy
- **Failure:** If any pipeline is `FAILED` or `UNHEALTHY`, or if the timeout expires without
  a successful post-deploy update, the job fails and the workflow stops
- **Why this matters:** Without this step, smoke tests may validate stale pre-deploy data.
  For streaming pipelines, the pipeline must process at least one micro-batch under the new
  code before we can trust any data quality checks

See [Pipeline Health Check — Implementation Detail](#pipeline-health-check) below.

#### 5. `smoke-test-stage` (BLOCKING)

- **Reuses:** `.github/workflows/smoke-tests.yml` (unchanged)
- **Depends on:** `wait-for-pipeline-health-stage`
- **Critical change:** This job is in the `needs` chain for all prod jobs. If smoke tests
  fail, the workflow stops — no tag is created and prod never starts.
- **Extended with:** Post-deploy data quality checks (see [Data Quality Checks](#post-deploy-data-quality-checks) below)

#### 6. `create-version-tag-and-release`

- **Reuses:** Existing version calculation + tag + release logic from `create-release-from-tag.yml`
- **Depends on:** `smoke-test-stage`
- **Outputs:** `new_version` (e.g., `v1.2.0`)
- **Why it moved here:** The tag is created only after stage has been fully validated
  (deploy + pipeline health + smoke tests). This guarantees every tagged version has
  passed all automated quality gates in stage. Failed stage runs never produce a tag,
  keeping the tag history clean.

#### 7. `publish-public-wheels-prod` + `publish-private-wheel-prod`

- **Reuses:** Same publish workflows
- **Depends on:** `create-version-tag-and-release`
- **Environment:** `ctl-databricks/ctl-prod` — this triggers the GitHub environment
  protection rule. The approval prompt appears here, naturally, after all stage jobs are green.
- **Git ref:** Tag from step 6 (the newly created, stage-validated tag)

#### 8. `deploy-ctl-prod`

- **Reuses:** `.github/workflows/deploy-databricks.yml` (unchanged)
- **Depends on:** Both prod publish jobs
- **Target:** `dab_target: prod`, `environment: ctl-prod`

#### 9. `wait-for-pipeline-health-prod` (NEW)

- **Same implementation as stage variant**, targeting prod pipelines
- **Depends on:** `deploy-ctl-prod`

#### 10. `smoke-test-prod` (BLOCKING)

- **Reuses:** `.github/workflows/smoke-tests.yml`
- **Depends on:** `wait-for-pipeline-health-prod`
- **Change needed:** Add `ctl-prod` as a valid environment in `smoke-tests.yml` workflow_dispatch options
- **If this fails:** Workflow is marked failed. Team is immediately alerted that prod is unhealthy.

#### 11. `post-release-summary`

- **Depends on:** `smoke-test-prod`
- **Action:** Updates the GitHub Release body with deployment status across all environments
- **Runs:** `if: always()` so it reports even on partial failure

---

## Pipeline Health Check

### Why It Exists

Streaming DLT pipelines run continuously. After a `databricks bundle deploy`, the pipeline
picks up the new code on its next micro-batch — which could be seconds or minutes later.
Running smoke tests immediately after deploy risks validating pre-deploy data.

The health check ensures:
- The pipeline transitioned through the deploy
- At least one micro-batch completed successfully under the new code
- No error state was introduced

### Implementation

New reusable workflow: `.github/workflows/wait-for-pipeline-health.yml`

```yaml
name: Wait for Pipeline Health

on:
  workflow_call:
    inputs:
      environment:
        required: true
        type: string
      github_environment:
        required: true
        type: string
      deploy_timestamp:
        description: 'ISO8601 timestamp of deploy completion'
        required: true
        type: string
      timeout_minutes:
        required: false
        type: number
        default: 10
      poll_interval_seconds:
        required: false
        type: number
        default: 30

jobs:
  wait:
    name: Wait for Pipeline Health
    runs-on: ubuntu-latest
    environment: ${{ inputs.github_environment }}
    permissions:
      id-token: write
      contents: read

    steps:
      - name: Checkout code
        uses: actions/checkout@v4

      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version-file: '.python-version'

      - name: Install uv and dependencies
        uses: astral-sh/setup-uv@v3
        with:
          enable-cache: true
      - run: uv sync --group dev

      - name: Configure AWS credentials
        uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: ${{ vars.GH_AWS_ROLE_ARN }}
          aws-region: us-east-1

      - name: Get Databricks credentials
        id: creds
        run: |
          ENV="${{ inputs.environment }}"
          SECRET_VALUE=$(aws secretsmanager get-secret-value \
            --secret-id "${ENV}-us-east-1/${ENV}-us-east-1-github-actions/credentials" \
            --query SecretString --output text)
          echo "::add-mask::$(echo $SECRET_VALUE | jq -r '.token')"
          echo "DATABRICKS_HOST=$(echo $SECRET_VALUE | jq -r '.host')" >> $GITHUB_ENV
          echo "DATABRICKS_TOKEN=$(echo $SECRET_VALUE | jq -r '.token')" >> $GITHUB_ENV

      - name: Wait for pipelines to stabilize
        env:
          DEPLOY_TIMESTAMP: ${{ inputs.deploy_timestamp }}
          TIMEOUT_MINUTES: ${{ inputs.timeout_minutes }}
          POLL_INTERVAL: ${{ inputs.poll_interval_seconds }}
          DATABRICKS_WORKSPACE: ${{ inputs.environment }}
        run: |
          uv run python -c "
          import os, sys, time
          from datetime import datetime, timezone
          from databricks.sdk import WorkspaceClient
          from databricks.sdk.service.pipelines import PipelineState, GetPipelineResponseHealth

          host = os.environ['DATABRICKS_HOST']
          token = os.environ['DATABRICKS_TOKEN']
          deploy_ts = os.environ['DEPLOY_TIMESTAMP']
          timeout = int(os.environ['TIMEOUT_MINUTES']) * 60
          interval = int(os.environ['POLL_INTERVAL'])
          env = os.environ['DATABRICKS_WORKSPACE']

          # Determine environment prefix for pipeline name matching
          parts = env.split('-', 1)
          bundle_env = parts[1] if len(parts) > 1 else env
          prefix = f'[{bundle_env}]'

          w = WorkspaceClient(host=host, token=token)
          deploy_time = datetime.fromisoformat(deploy_ts).replace(tzinfo=timezone.utc)

          # Find our pipelines
          pipelines = [
              p for p in w.pipelines.list_pipelines()
              if p.name and p.name.startswith(prefix)
          ]

          if not pipelines:
              print(f'ERROR: No pipelines found with prefix {prefix}')
              sys.exit(1)

          print(f'Monitoring {len(pipelines)} pipelines (prefix={prefix})')
          print(f'Deploy timestamp: {deploy_ts}')
          print(f'Timeout: {timeout}s, Poll interval: {interval}s')

          start = time.time()
          while time.time() - start < timeout:
              all_healthy = True
              for p in pipelines:
                  detail = w.pipelines.get(pipeline_id=p.pipeline_id)

                  # Check for error state
                  if detail.state == PipelineState.FAILED:
                      print(f'FAILED: {p.name} is in FAILED state')
                      sys.exit(1)
                  if detail.health == GetPipelineResponseHealth.UNHEALTHY:
                      print(f'FAILED: {p.name} is UNHEALTHY')
                      sys.exit(1)

                  # Check for successful post-deploy update
                  has_post_deploy_update = False
                  if detail.latest_updates:
                      for update in detail.latest_updates:
                          if update.creation_time and update.state:
                              update_time = datetime.fromtimestamp(
                                  update.creation_time / 1000, tz=timezone.utc
                              )
                              if update_time > deploy_time and str(update.state) == 'COMPLETED':
                                  has_post_deploy_update = True
                                  break

                  if not has_post_deploy_update:
                      all_healthy = False
                      print(f'WAITING: {p.name} — no successful post-deploy update yet')

              if all_healthy:
                  print('All pipelines healthy with post-deploy updates.')
                  sys.exit(0)

              print(f'Sleeping {interval}s...')
              time.sleep(interval)

          print(f'TIMEOUT: Not all pipelines stabilized within {timeout}s')
          sys.exit(1)
          "
```

### Timeout Considerations

| Pipeline Type | Expected Stabilization | Recommended Timeout |
|---------------|----------------------|---------------------|
| Streaming DLT (continuous) | 1-3 minutes | 10 minutes |
| Triggered DLT (on-demand) | Depends on trigger | 15 minutes |
| Scheduled batch | May not run for hours | Skip health check; rely on smoke tests only |

For Alchemy's current streaming DLT pipelines, 10 minutes is sufficient. If batch pipelines
are added later, the health check should be configurable to either extend the timeout or
skip specific pipelines.

---

## Post-Deploy Data Quality Checks

### Motivation

Pipeline health (running, not errored) is necessary but not sufficient. A pipeline can be
"healthy" while silently producing bad data — e.g., a transformer bug that sets every field
to null, or an encryption change that breaks downstream decryption. Data quality checks
catch these issues.

### New Smoke Tests

Add to `tests/smoke/test_post_deploy_quality.py`:

```python
"""Post-Deploy Data Quality Smoke Tests
========================================
Validates data correctness after a deployment by comparing pre-deploy
and post-deploy states within the same environment.

These tests require the DEPLOY_TIMESTAMP environment variable, set
automatically by the CI/CD workflow.

Tables validated: same as test_cdc_data_integrity.py (Chimera CDC tables).
"""

import os
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession

pytestmark = pytest.mark.smoke

_TABLE_TEMPLATES = [
    "follow_up_prompts_{affiliate_suffix}",
    "follow_up_attempts_{affiliate_suffix}",
]
_SCHEMA = "chimeradb"
_MAX_ERROR_RATE = 0.05  # 5%


def _tables(affiliate_suffix: str) -> list[str]:
    return [t.format(affiliate_suffix=affiliate_suffix) for t in _TABLE_TEMPLATES]


@pytest.fixture(scope="session")
def deploy_timestamp() -> str | None:
    """ISO8601 timestamp of when the deployment completed.

    Set by CI/CD workflow as DEPLOY_TIMESTAMP env var.
    Returns None when running locally (tests skip gracefully).
    """
    return os.getenv("DEPLOY_TIMESTAMP")


class TestPostDeployDataQuality:
    """Data quality checks that compare post-deploy state to pre-deploy baseline."""

    def test_bronze_receiving_new_data(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Bronze tables have received new rows since the deployment.

        Confirms the pipeline is actively ingesting under the new code,
        not just running idle on pre-existing data.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        failures = []

        for table in _tables(affiliate_suffix):
            count = spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {bronze_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """
            ).collect()[0]["cnt"]

            if count == 0:
                failures.append(
                    f"{bronze_catalog}.{_SCHEMA}.{table}: "
                    f"0 new rows since deploy ({deploy_timestamp})"
                )

        assert not failures, (
            "No new data ingested since deployment — pipeline may not be processing:\n"
            + "\n".join(failures)
        )

    def test_silver_receiving_new_data(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Silver tables have received new rows since the deployment.

        If Bronze is growing but Silver is not, the Silver layer is stalled
        or its transformers are failing.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            count = spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {silver_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """
            ).collect()[0]["cnt"]

            if count == 0:
                failures.append(
                    f"{silver_catalog}.{_SCHEMA}.{table}: "
                    f"0 new rows since deploy ({deploy_timestamp})"
                )

        assert not failures, (
            "Silver not processing new data since deployment — "
            "check Silver pipeline and transformer logs:\n"
            + "\n".join(failures)
        )

    def test_post_deploy_error_rate_stable(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Error rate in Silver has not spiked since the deployment.

        Silver's `expect_all_or_drop` quarantines rows where
        `error_details IS NOT NULL`. A spike in the error rate after deploy
        indicates the new code is introducing transformation failures.

        This test uses the __quarantine table that DLT creates for
        `expect_all_or_drop` expectations. If the quarantine table doesn't
        exist (no errors ever), the test passes.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        failures = []

        for table in _tables(affiliate_suffix):
            fqn = f"{silver_catalog}.{_SCHEMA}.{table}"

            # Count total rows and error rows since deploy
            result = spark.sql(
                f"""
                SELECT
                    COUNT(*) AS total,
                    COUNT_IF(error_details IS NOT NULL) AS errors
                FROM {fqn}
                WHERE load_ts > '{deploy_timestamp}'
                """
            ).collect()[0]

            total = result["total"]
            errors = result["errors"]

            if total == 0:
                # No new data yet — test_silver_receiving_new_data will catch this
                continue

            error_rate = errors / total
            if error_rate > _MAX_ERROR_RATE:
                failures.append(
                    f"{fqn}: error rate {error_rate:.1%} "
                    f"({errors}/{total} rows) exceeds {_MAX_ERROR_RATE:.0%} threshold"
                )

        assert not failures, (
            "Error rate spiked after deployment — new code may be breaking transformations:\n"
            + "\n".join(failures)
        )

    def test_cross_layer_parity_post_deploy(
        self,
        spark: SparkSession,
        catalog_prefix: str,
        bundle_env: str,
        affiliate_suffix: str,
        deploy_timestamp: str | None,
    ):
        """Bronze-to-Silver row count parity holds for post-deploy data.

        Checks that for rows ingested after the deploy, Bronze and Silver
        counts are within tolerance. A large gap indicates Silver is dropping
        or failing to process new rows.
        """
        if deploy_timestamp is None:
            pytest.skip("DEPLOY_TIMESTAMP not set — skipping post-deploy check")

        bronze_catalog = f"{catalog_prefix}_{bundle_env}_bronze"
        silver_catalog = f"{catalog_prefix}_{bundle_env}_silver"
        max_variance_pct = 10.0  # Slightly more tolerant for post-deploy window
        failures = []

        for table in _tables(affiliate_suffix):
            bronze_count = spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {bronze_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """
            ).collect()[0]["cnt"]

            silver_count = spark.sql(
                f"""
                SELECT COUNT(*) AS cnt
                FROM {silver_catalog}.{_SCHEMA}.{table}
                WHERE load_ts > '{deploy_timestamp}'
                """
            ).collect()[0]["cnt"]

            if bronze_count == 0:
                continue  # test_bronze_receiving_new_data will catch this

            diff_pct = abs(bronze_count - silver_count) / bronze_count * 100
            if diff_pct > max_variance_pct:
                failures.append(
                    f"{table}: post-deploy bronze={bronze_count}, silver={silver_count} "
                    f"({diff_pct:.1f}% variance > {max_variance_pct}%)"
                )

        assert not failures, (
            "Post-deploy Bronze→Silver parity exceeded threshold:\n"
            + "\n".join(failures)
        )
```

### Passing `DEPLOY_TIMESTAMP` to Smoke Tests

The deploy job already records `DEPLOY_START_TIME` (see `deploy-databricks.yml` line 152).
The smoke test workflow needs to forward this as an environment variable:

```yaml
# In smoke-tests.yml, add to the "Run CDC smoke tests" step:
env:
  DEPLOY_TIMESTAMP: ${{ inputs.deploy_timestamp }}
```

And add `deploy_timestamp` as an input to `smoke-tests.yml`:

```yaml
inputs:
  deploy_timestamp:
    description: 'ISO8601 timestamp of deploy completion (for post-deploy quality checks)'
    required: false
    type: string
```

When `DEPLOY_TIMESTAMP` is not set (manual runs, local dev), the post-deploy tests
skip gracefully via `pytest.skip()`.

---

## Prod Approval Checklist

When the workflow reaches the `ctl-databricks/ctl-prod` environment, GitHub pauses execution
and notifies the required reviewers. The approver must verify:

### Automated Gates (visible in this workflow run)

- [ ] Unit tests passed
- [ ] Stage deployment succeeded
- [ ] Pipeline health check passed (all pipelines have post-deploy successful updates)
- [ ] Stage smoke tests passed (including post-deploy data quality)
- [ ] Git tag and GitHub Release created (confirms stage validation passed)

### Manual Verification

- [ ] DLT pipelines in `ctl-stage` have been running without errors since deploy
      (Databricks UI → Pipelines → filter by `[stage]` → check event log)
- [ ] Reviewed release notes — no high-risk changes requiring extended soak
- [ ] If schema changes: verified streaming table schemas in stage match expectations
- [ ] No active incidents in progress
- [ ] Not deploying during peak hours (avoid 9am-11am ET weekdays)

### Rollback Plan

- **Normal rollback:** Re-run `promote-release.yml` with previous version's source branch
- **Emergency rollback:** Trigger `ctl-prod-deploy.yml` manually with previous version tag
  (break-glass — bypasses stage validation, requires team agreement in Slack)

Store this checklist at `.github/PROD_PROMOTION_CHECKLIST.md` and link it from the
GitHub environment configuration.

---

## Rollback Strategy

### Normal Rollback

Trigger `promote-release.yml` with:
- `VERSION_INCREMENT: patch`
- `SOURCE_BRANCH`: the commit/branch of the last known-good release

This goes through the full promotion cycle: stage → validate → approve → prod → validate.
It's the safe path.

### Emergency Rollback (Break-Glass)

For active incidents where you can't wait for stage validation:

1. Post in `#build-data-eng-internal`: "Rolling back prod to vX.Y.Z via break-glass"
2. Trigger `ctl-prod-deploy.yml` via `workflow_dispatch` with `version: vX.Y.Z`
3. Monitor prod pipelines manually

The standalone `ctl-prod-deploy.yml` retains its `workflow_dispatch` trigger specifically
for this scenario. It's not the normal path, but it must exist.

### Data Rollback

DAB rollback redeploys code. It does not roll back data. For data issues:

- **Bronze:** Data is append-via-merge from S3 (immutable raw layer). Reprocess from S3
  source files if Bronze is corrupted.
- **Silver:** Reprocess from Bronze. Silver is always recoverable.
- **Gold:** Reprocess from Silver. Same principle.

The key insight: because S3 is the immutable raw layer, any data issue downstream is
recoverable by reprocessing from source. Document the reprocessing procedure separately.

---

## Changes Required

### New Files

| File | Purpose |
|------|---------|
| `.github/workflows/promote-release.yml` | Single orchestration workflow |
| `.github/workflows/wait-for-pipeline-health.yml` | Post-deploy pipeline stabilization check |
| `tests/smoke/test_post_deploy_quality.py` | Post-deploy data quality assertions |
| `.github/PROD_PROMOTION_CHECKLIST.md` | Approval checklist for prod reviewers |

### Modified Files

| File | Change |
|------|--------|
| `.github/workflows/ctl-stage-deploy.yml` | Remove `release: types: [published]` trigger |
| `.github/workflows/ctl-prod-deploy.yml` | Remove `release: types: [published]` trigger; remove `skip_tests` input |
| `.github/workflows/smoke-tests.yml` | Add `ctl-prod` to environment options; add `deploy_timestamp` input |
| `.github/workflows/publish-public-wheels.yml` | Accept commit SHA ref (not just tags) for stage deploys; accept version string as input |
| `.github/workflows/publish-private-wheels.yml` | Accept commit SHA ref (not just tags) for stage deploys; accept version string as input |
| `.github/workflows/tai-prod-deploy.yml` | Remove `release` trigger (deferred to Q3+) |

### Unchanged Files

| File | Why |
|------|-----|
| `.github/workflows/deploy-databricks.yml` | Reusable core — no changes needed |
| `.github/workflows/unit-tests.yml` | Unchanged |
| `.github/workflows/ctl-dev-deploy.yml` | Dev auto-deploy stays as-is |
| `tests/smoke/test_deployment_health.py` | Existing tests unchanged |
| `tests/smoke/test_cdc_data_integrity.py` | Existing tests unchanged |
| `tests/smoke/conftest.py` | Already supports `ctl-prod` via `_AFFILIATE_SUFFIX_MAP` |

---

## Implementation Sequence

| Step | Effort | Dependency |
|------|--------|------------|
| 1. Write `test_post_deploy_quality.py` + unit tests | 2-3 hours | None |
| 2. Write `wait-for-pipeline-health.yml` | 2-3 hours | None |
| 3. Assemble `promote-release.yml` from existing reusable workflows | 3-4 hours | Steps 1-2 |
| 4. Remove `release` trigger from stage/prod standalone workflows | 10 minutes | Step 3 |
| 5. Remove `skip_tests` from `ctl-stage-deploy.yml` | 5 minutes | Step 3 |
| 6. Add `deploy_timestamp` input to `smoke-tests.yml` | 15 minutes | Step 1 |
| 7. Create `.github/PROD_PROMOTION_CHECKLIST.md` | 30 minutes | None |
| 8. Configure GitHub environment reviewers for `ctl-databricks/ctl-prod` | 10 minutes | None |
| 9. Dry run: trigger against `ctl-stage` only (comment out prod jobs) | 1 hour | Steps 1-6 |
| 10. Full run: end-to-end promotion through prod | 1 hour | Steps 1-9 |

**Total effort: ~2 days of focused work.**

Steps 1, 2, 7, and 8 can be parallelized across team members.

---

## What This Resolves

| Gap | Before | After |
|-----|--------|-------|
| Stage/prod parallel | Prod starts before stage finishes | Prod `needs: smoke-test-stage` — blocked until stage validates |
| Smoke tests advisory | Failure doesn't block prod | Failure stops the workflow — prod never starts |
| `skip_tests` flag | Stage tests skippable | Flag removed — tests always run |
| No review criteria | Approver clicks approve with no guidance | Documented checklist linked from environment config |
| No prod post-deploy check | Prod deploys blind | `smoke-test-prod` runs after deploy with data quality checks |
| Stale data validation | Smoke tests may validate pre-deploy data | `wait-for-pipeline-health` ensures new code has processed before testing |
| No error rate monitoring | Silent data corruption possible | `test_post_deploy_error_rate_stable` catches transformation regressions |
| `__DeleteVersion` class failures | Would reach prod undetected | Pipeline health check + smoke tests catch runtime failures in stage |
| Tags for broken code | Tag created before any validation | Tag created only after stage passes all quality gates — every tag is known-good |

---

## Future Enhancements (Not in Scope)

| Enhancement | When | Why |
|-------------|------|-----|
| Immutable artifact promotion | Next sprint | Build wheel once, download in each stage instead of rebuilding |
| tai-prod sequential deployment | Q3+ | Add tai-prod after ctl-prod in the workflow |
| Slack notification on approval | Next sprint | Post to `#build-data-eng-internal` when waiting for approval |
| Auto-rollback on prod smoke failure | Q3+ | Automatically redeploy previous version if prod smoke tests fail |
| DLT event log error check | Next sprint | Query pipeline event log for ERROR events post-deploy |
| Configurable soak period | Q3+ | `workflow_dispatch` input for minimum soak hours before prod approval |

---

## Open Questions for Team Review

1. **Soak period duration:** Should we require a minimum time between stage deploy and prod
   approval (e.g., 1 hour, 4 hours, 24 hours)? Or is "pipeline processed at least one
   update + smoke tests passed" sufficient?

2. **Error rate threshold:** The proposal uses 5% as the max acceptable error rate post-deploy.
   Is this the right threshold for our data? Should it be configurable per table?

3. **Pipeline health timeout:** 10 minutes is proposed for streaming DLT. Is this sufficient
   for our pipeline startup time? Should it be longer for first-time deployments where
   tables need to be created?

4. **Break-glass frequency:** How often do we expect to use the emergency rollback path?
   If frequently, we should invest in making it safer (automated Slack notification,
   post-rollback smoke tests).

5. **Checklist enforcement:** Should we use a GitHub Actions step that posts the checklist
   as a PR comment and requires explicit check-off, or is the environment approval prompt
   sufficient?
