# GitHub Actions Setup Guide

This guide walks you through setting up GitHub Actions workflows for automated Databricks deployments.

## Overview

We have 3 deployment workflows:

| Workflow | File | Trigger | Target Environment |
|----------|------|---------|-------------------|
| Deploy to Dev | `deploy-dev.yml` | Push to `dev` branch | ctl-dev + ctl-external-contractors |
| Deploy to Staging | `deploy-stage.yml` | GitHub Release created from `dev` | ctl-stage |
| Deploy to Production | `deploy-prod.yml` | Manual trigger (with approval) | ctl-prod |

## Prerequisites

You need **3 Service Principals** (one per workspace):
1. Service Principal for ctl-dev workspace
2. Service Principal for ctl-stage workspace
3. Service Principal for ctl-prod workspace

Each Service Principal needs:
- `CAN_MANAGE` permissions on the Databricks workspace
- Ability to create and manage bundles
- Access to necessary catalogs, schemas, and compute resources

## Step 1: Configure GitHub Secrets

Navigate to: **GitHub Repository → Settings → Secrets and variables → Actions**

### Required Secrets

#### For ctl-dev Deployment
```
DEV_DATABRICKS_HOST
  Value: https://dbc-e9387fef-8cf9.cloud.databricks.com

DEV_DATABRICKS_CLIENT_ID
  Value: <Service Principal Application ID for ctl-dev>

DEV_DATABRICKS_CLIENT_SECRET
  Value: <Service Principal Secret for ctl-dev>
```

#### For ctl-external-contractors Deployment
```
DEV_EXTERNAL_DATABRICKS_HOST
  Value: <Databricks workspace URL for ctl-external-contractors>

DEV_EXTERNAL_DATABRICKS_CLIENT_ID
  Value: <Service Principal Application ID for ctl-external-contractors>

DEV_EXTERNAL_DATABRICKS_CLIENT_SECRET
  Value: <Service Principal Secret for ctl-external-contractors>
```

#### For ctl-stage Deployment
```
STAGING_DATABRICKS_HOST
  Value: <Databricks workspace URL for ctl-stage>

STAGING_DATABRICKS_CLIENT_ID
  Value: <Service Principal Application ID for ctl-stage>

STAGING_DATABRICKS_CLIENT_SECRET
  Value: <Service Principal Secret for ctl-stage>
```

#### For ctl-prod Deployment
```
PROD_DATABRICKS_HOST
  Value: <Databricks workspace URL for ctl-prod>

PROD_DATABRICKS_CLIENT_ID
  Value: <Service Principal Application ID for ctl-prod>

PROD_DATABRICKS_CLIENT_SECRET
  Value: <Service Principal Secret for ctl-prod>
```

### How to Create Service Principal Secrets

If you need to create a new secret for a Service Principal:

1. Go to Databricks workspace → **Settings** → **Identity and access** → **Service principals**
2. Find or create your Service Principal
3. Click on the Service Principal name
4. Go to **OAuth secrets** tab
5. Click **Generate secret**
6. Copy the `Client ID` and `Secret` (secret is only shown once!)
7. Add these values to GitHub Secrets

## Step 2: Configure GitHub Environments

Navigate to: **GitHub Repository → Settings → Environments**

### Create "development" Environment
1. Click **New environment**
2. Name: `development`
3. No protection rules needed (auto-deploy)
4. Click **Configure environment**

### Create "staging" Environment
1. Click **New environment**
2. Name: `staging`
3. (Optional) Add protection rules:
   - Wait timer: 0 minutes
   - Required reviewers: None (or add if you want approval for staging)
4. Click **Configure environment**

### Create "production" Environment
1. Click **New environment**
2. Name: `production`
3. **Protection rules** (REQUIRED):
   - ✅ **Required reviewers**: Add team members who can approve prod deployments
     - Example: Tech Leads, Engineering Managers
     - Require at least 1-2 reviewers
   - (Optional) **Wait timer**: Add 5-10 minute delay before approval is even allowed
   - (Optional) **Deployment branches**: Select "Protected branches only" to require main branch
4. Environment URL (optional): `https://dbc-e9387fef-8cf9.cloud.databricks.com`
5. Click **Save protection rules**

## Step 3: Configure Branch Protection

Navigate to: **GitHub Repository → Settings → Branches**

### Protect `main` Branch
1. Click **Add rule** or edit existing rule
2. Branch name pattern: `main`
3. Configure:
   - ✅ Require a pull request before merging
   - ✅ Require approvals: 1 (or more)
   - ✅ Dismiss stale pull request approvals when new commits are pushed
   - ✅ Require status checks to pass before merging (once you have tests)
   - ✅ Require conversation resolution before merging
   - ✅ Do not allow bypassing the above settings
   - ✅ Restrict who can push to matching branches (optional)
4. Click **Create** or **Save changes**

### Protect `dev` Branch
1. Click **Add rule**
2. Branch name pattern: `dev`
3. Configure:
   - ✅ Require a pull request before merging
   - ✅ Require approvals: 1
   - ✅ Require status checks to pass before merging
4. Click **Create**

## Step 4: Test the Workflows

### Test Dev Deployment
```bash
git checkout dev
git pull origin dev

# Make a small change
echo "# Test" >> README.md
git add README.md
git commit -m "Test dev deployment"
git push origin dev
```

Watch the workflow in: **Actions** tab → **Deploy to Dev Environments**

Expected: Deploys to both `ctl-dev` and `ctl-external-contractors` workspaces.

### Test Staging Deployment
```bash
# From GitHub UI
# 1. Go to Releases → Draft a new release
# 2. Tag: v0.1.0
# 3. Target: dev
# 4. Title: Test Release v0.1.0
# 5. Publish release
```

Watch the workflow in: **Actions** tab → **Deploy to Staging**

Expected: Deploys to `ctl-stage` workspace.

### Test Production Deployment
```bash
# First, merge dev to main
git checkout main
git pull origin main
git merge dev
git push origin main

# Then, manually trigger production deployment
# 1. Go to Actions tab
# 2. Select "Deploy to Production" workflow
# 3. Click "Run workflow"
# 4. Enter version: v0.1.0
# 5. Click "Run workflow"
```

Expected:
1. Workflow starts
2. Validation passes
3. Pauses at "production" environment (waiting for approval)
4. Designated reviewer approves
5. Deploys to `ctl-prod` workspace

## Workflow Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│ Developer creates feature branch from main                      │
│   ↓                                                              │
│ Opens PR to dev → Code Review → Merge                          │
└────────────────────────┬────────────────────────────────────────┘
                         ↓
           ┌─────────────────────────────┐
           │   Push to dev branch        │
           │   Triggers: deploy-dev.yml  │
           └─────────────┬───────────────┘
                         ↓
           ┌──────────────────────────────────────┐
           │ Deploy to ctl-dev + ctl-external... │
           └─────────────┬────────────────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ Create GitHub Release v1.0.0 from dev  │
           │ Triggers: deploy-stage.yml              │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌─────────────────────────────┐
           │ Deploy to ctl-stage         │
           └─────────────┬───────────────┘
                         ↓
           ┌─────────────────────────────┐
           │ Validate in staging         │
           │ - Run tests                 │
           │ - Check data quality        │
           └─────────────┬───────────────┘
                         ↓
           ┌────────────────────────────────────┐
           │ Merge dev → main (PR + approval)   │
           └─────────────┬──────────────────────┘
                         ↓
           ┌──────────────────────────────────────────┐
           │ Manual trigger: deploy-prod.yml          │
           │ Input: version v1.0.0                    │
           └─────────────┬────────────────────────────┘
                         ↓
           ┌────────────────────────────────────────┐
           │ Validation checks                      │
           │ - Tag exists?                          │
           │ - Merged to main?                      │
           └─────────────┬──────────────────────────┘
                         ↓
           ┌──────────────────────────────────────────┐
           │ ⏸️  PAUSED - Waiting for approval        │
           │    (production environment protection)    │
           └─────────────┬────────────────────────────┘
                         ↓
           ┌──────────────────────────────┐
           │ ✅ Reviewer approves          │
           └─────────────┬────────────────┘
                         ↓
           ┌──────────────────────────────┐
           │ Deploy to ctl-prod           │
           └──────────────────────────────┘
```

## Troubleshooting

### Workflow fails with "Authentication failed"
- Check that GitHub Secrets are correctly set
- Verify Service Principal has necessary permissions in Databricks workspace
- Ensure Service Principal secret hasn't expired

### "Tag does not exist" error in prod deployment
- Make sure you created a GitHub Release with the exact tag name
- Verify the tag exists: `git tag -l`

### Approval not showing up for prod deployment
- Check that "production" environment exists
- Verify required reviewers are added to the environment
- Ensure the approver has necessary GitHub permissions

### Deployment succeeds but bundle not visible in Databricks
- Check the `root_path` in `databricks.yml` for the target
- Verify Service Principal has access to the workspace folder
- Check Databricks workspace logs for errors

## Security Best Practices

1. **Rotate Service Principal secrets regularly** (every 90 days)
2. **Use separate Service Principals per environment** (never reuse)
3. **Limit Service Principal permissions** (principle of least privilege)
4. **Audit production approvals** (review who approved what)
5. **Use GitHub audit log** to track secret access
6. **Enable branch protection** on main and dev branches
7. **Require code reviews** for all changes

## Next Steps

After setting up GitHub Actions:

1. Update `databricks.yml` with correct workspace configurations
2. Test each workflow in order (dev → staging → prod)
3. Document your team's approval process
4. Set up monitoring/alerts for failed deployments
5. Create runbooks for common deployment issues

## Additional Resources

- [GitHub Environments Documentation](https://docs.github.com/en/actions/deployment/targeting-different-environments/using-environments-for-deployment)
- [GitHub Actions Secrets](https://docs.github.com/en/actions/security-guides/encrypted-secrets)
- [Databricks CLI Authentication](https://docs.databricks.com/dev-tools/cli/authentication.html)
- [Databricks Asset Bundles CI/CD](https://docs.databricks.com/dev-tools/bundles/ci-cd.html)
