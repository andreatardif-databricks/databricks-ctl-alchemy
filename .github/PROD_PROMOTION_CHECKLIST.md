# Production Promotion Guide

How to promote code to production and how to roll back if something goes wrong.

---

## Standard Release

Use this when you're shipping new code from the `dev` branch to production.

### Steps

1. **Go to GitHub Actions** — open the [Actions tab](https://github.com/CrisisTextLine/alchemy/actions) in the Alchemy repo.

2. **Select "Promote Release"** from the workflow list on the left sidebar.

3. **Click "Run workflow"** and fill in:
   - **VERSION_INCREMENT**: `minor` (default), `major`, or `patch`
   - **SOURCE_BRANCH**: `dev` (default) — the branch to build from

4. **Wait for stage validation** — the workflow will automatically:
   - Run unit tests + lint
   - Publish wheels to stage UC volumes
   - Deploy to `ctl-stage`
   - Wait for DLT pipelines to process at least one update (~1-3 minutes)
   - Run smoke tests + post-deploy data quality checks

   If any of these fail, the workflow stops. No tag is created. No prod deployment happens.

5. **Review the approval request** — once stage passes, the workflow creates a git tag and
   GitHub Release, then pauses at the `ctl-databricks/ctl-prod` environment gate. GitHub
   sends a notification to the required reviewers.

   Before approving, verify:

   **Automated gates (visible in the workflow run):**
   - [ ] Unit tests passed
   - [ ] Stage deployment succeeded
   - [ ] Pipeline health check passed (all pipelines have post-deploy successful updates)
   - [ ] Stage smoke tests passed (including post-deploy data quality)
   - [ ] Git tag and GitHub Release created

   **Manual verification:**
   - [ ] DLT pipelines in `ctl-stage` running without errors since deploy
         (Databricks UI > Pipelines > filter by `[stage]` > check event log)
   - [ ] Reviewed release notes — no high-risk changes requiring extended soak
   - [ ] If schema changes: verified streaming table schemas in stage match expectations
   - [ ] No active incidents in progress
   - [ ] Not deploying during peak hours (avoid 9am-11am ET weekdays)

6. **Approve the deployment** — click "Approve and deploy" in GitHub.

7. **Wait for prod validation** — the workflow will automatically:
   - Publish wheels to prod UC volumes
   - Deploy to `ctl-prod`
   - Wait for DLT pipelines to process at least one update
   - Run smoke tests + post-deploy data quality checks
   - Update the GitHub Release with a deployment summary

8. **Verify** — if prod smoke tests pass, the workflow completes green. You're done.
   If prod smoke tests fail, the workflow fails and the team is alerted. See Rollback below.

---

## Rollback

Use this when production is broken and you need to revert to a previous version.

### Steps

1. **Post in `#build-data-eng-internal`:**
   > "Rolling back prod to vX.Y.Z — [brief reason]"

   Get explicit agreement from the team before proceeding.

2. **Find the previous good version tag** — check the
   [Releases page](https://github.com/CrisisTextLine/alchemy/releases) for the last
   known-good version (e.g., `v1.7.0`).

3. **Go to GitHub Actions** — open the [Actions tab](https://github.com/CrisisTextLine/alchemy/actions).

4. **Select "Rollback Prod to Tag"** from the workflow list on the left sidebar.

5. **Click "Run workflow"** and fill in:
   - **version**: the tag to roll back to (e.g., `v1.7.0`)

6. **Wait for unit tests** — the workflow runs unit tests against the tag to confirm the
   code is sound.

7. **Approve the deployment** — the workflow pauses at the `ctl-databricks/ctl-prod`
   environment gate. Approve it.

8. **Wait for prod validation** — the workflow will:
   - Publish wheels to prod UC volumes
   - Deploy to `ctl-prod`
   - Wait for DLT pipelines to process at least one update
   - Run smoke tests

9. **Confirm in Slack:**
   > "Prod rolled back to vX.Y.Z. Smoke tests: [passed/failed]. Monitoring."

### Important: Rollback does not revert data

`databricks bundle deploy` redeploys code only. Data already written by the broken version
is not reverted. If you need to fix data:

- **Bronze:** Reprocess from S3 (immutable raw source)
- **Silver:** Reprocess from Bronze
- **Gold:** Reprocess from Silver
