# Production Promotion Checklist

When the `promote-release.yml` workflow reaches the `ctl-databricks/ctl-prod` environment,
GitHub pauses execution and notifies the required reviewers. Use this checklist before
approving.

## Automated Gates (visible in this workflow run)

- [ ] Unit tests passed
- [ ] Stage deployment succeeded
- [ ] Pipeline health check passed (all pipelines have post-deploy successful updates)
- [ ] Stage smoke tests passed (including post-deploy data quality)
- [ ] Git tag and GitHub Release created (confirms stage validation passed)

## Manual Verification

- [ ] DLT pipelines in `ctl-stage` have been running without errors since deploy
      (Databricks UI > Pipelines > filter by `[stage]` > check event log)
- [ ] Reviewed release notes — no high-risk changes requiring extended soak
- [ ] If schema changes: verified streaming table schemas in stage match expectations
- [ ] No active incidents in progress
- [ ] Not deploying during peak hours (avoid 9am-11am ET weekdays)

## Rollback Plan

- **Normal rollback:** Re-run `promote-release.yml` with previous version's source branch
- **Emergency rollback:** Trigger `ctl-prod-deploy.yml` manually with previous version tag
  (break-glass — bypasses stage validation, requires team agreement in Slack)
