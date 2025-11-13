# Gitflow and Deployment Strategy for Alchemy

## Overview

This document describes the git workflow and deployment strategy for the Alchemy Databricks project. We use a simplified gitflow with semantic versioning and GitHub Actions for automated deployments.

## Branch Structure

- **`main`** - Production branch (protected, deploys to `ctl-prod`)
- **`dev`** - Development/integration branch (deploys to `ctl-dev` + `ctl-external-contractors`)
- **`feature/*`** - Feature branches (created from `main`, merged to `dev`)

## Environments

| Environment | Workspace | Deployed From | Trigger |
|-------------|-----------|---------------|---------|
| Development | `ctl-dev` + `ctl-external-contractors` | `dev` branch | Push to `dev` |
| Staging | `ctl-stage` | `dev` branch | GitHub Release created |
| Production | `ctl-prod` | `main` branch | Manual approval after merge |

## Complete Workflow

### Step 1: Feature Development

```bash
# Start from main branch
git checkout main
git pull origin main

# Create feature branch
git checkout -b feature/DATA-1234-add-new-pipeline

# Make changes, commit
git add .
git commit -m "Add new pipeline for user events"
git push origin feature/DATA-1234-add-new-pipeline
```

### Step 2: Code Review and Merge to Dev

1. **Create Pull Request** from `feature/DATA-1234-add-new-pipeline` → `dev`
2. **Code Review** by team members
3. **Merge PR** to `dev` branch
4. **Automatic Deployment**: GitHub Actions automatically deploys to:
   - `ctl-dev` workspace
   - `ctl-external-contractors` workspace

### Step 3: Deploy to Staging

Once the code is tested in dev and ready for staging validation:

```bash
# Ensure dev branch is up to date
git checkout dev
git pull origin dev
```

**Create a GitHub Release:**

1. Go to GitHub → **Releases** → **Draft a new release**
2. Click **Choose a tag** → Enter `v1.0.0` (follows semantic versioning)
3. **Target**: Select `dev` branch
4. **Release title**: `Release v1.0.0`
5. **Description**: Add release notes describing changes
6. Click **Publish release**

**Result**: GitHub Actions automatically deploys `v1.0.0` to `ctl-stage` workspace

### Step 4: Validate in Staging

Test the deployment in `ctl-stage`:
- Run end-to-end tests
- Validate data quality
- Check pipeline execution
- Verify no regressions

### Step 5: Merge to Main (Production Ready)

Once staging validation is successful:

```bash
# Create PR from dev to main
git checkout dev
git pull origin dev
git checkout main
git pull origin main
```

1. **Create Pull Request** from `dev` → `main`
2. **Code Review** (final approval)
3. **Merge PR** to `main` branch (preferably fast-forward merge to keep same commit SHA)

### Step 6: Deploy to Production

After merge to `main`:

1. **Manual Trigger Required**: Navigate to GitHub Actions
2. Find the **"Deploy to Production"** workflow
3. **Approval Required**: Designated approvers will see a pending approval
4. **Review**: Check that `v1.0.0` was tested in staging
5. **Approve**: Click "Review deployments" → "Approve and deploy"
6. **Result**: Same `v1.0.0` commit deploys to `ctl-prod` workspace

## Semantic Versioning Strategy

We follow [Semantic Versioning](https://semver.org/) with the format: `vMAJOR.MINOR.PATCH`

- **MAJOR** (`v2.0.0`): Breaking changes to pipeline schemas, incompatible API changes
- **MINOR** (`v1.1.0`): New features, new pipelines, backward-compatible changes
- **PATCH** (`v1.0.1`): Bug fixes, hotfixes, no new features

### Examples

- `v1.0.0` - Initial release
- `v1.1.0` - Added new CDC pipeline for users table
- `v1.1.1` - Fixed bug in data quality checks
- `v2.0.0` - Changed schema breaking backward compatibility

### Version Bumping Guide

| Change Type | Example | Version Bump |
|-------------|---------|--------------|
| New pipeline added | Add transaction CDC pipeline | `v1.0.0` → `v1.1.0` |
| Bug fix in existing pipeline | Fix null handling | `v1.0.0` → `v1.0.1` |
| Schema change (breaking) | Change column data type | `v1.0.0` → `v2.0.0` |
| New transformation logic | Add aggregation step | `v1.0.0` → `v1.1.0` |
| Performance optimization | Optimize join query | `v1.0.0` → `v1.0.1` |

## Hotfix Process

If a critical bug is found in production:

```bash
# Create hotfix branch from main
git checkout main
git pull origin main
git checkout -b hotfix/v1.0.1-fix-critical-bug

# Make fix, commit
git add .
git commit -m "Fix critical bug in data validation"
git push origin hotfix/v1.0.1-fix-critical-bug
```

1. **Create PR** from `hotfix/v1.0.1-fix-critical-bug` → `main`
2. **Emergency Review** and merge
3. **Create Release** `v1.0.1` from `main` → deploys to staging
4. **Validate** in staging
5. **Approve** production deployment
6. **Backport**: Create PR from `main` → `dev` to sync the fix

## GitHub Actions Workflows

We use **2 GitHub Actions workflows**:

### Workflow 1: Deploy to Dev and Staging
- **File**: `.github/workflows/deploy.yml`
- **Triggers**:
  - Push to `dev` branch → Deploy to `ctl-dev` + `ctl-external-contractors`
  - Release created → Deploy to `ctl-stage`

### Workflow 2: Deploy to Production
- **File**: `.github/workflows/deploy-prod.yml`
- **Triggers**:
  - Manual trigger only (`workflow_dispatch`)
  - **Requires approval** via GitHub Environments
- **Approval Gate**: Only designated team members can approve

## Branch Protection Rules

Configure in GitHub Settings → Branches:

### `main` branch
- Require pull request reviews (at least 1 approval)
- Require status checks to pass
- Do not allow force push
- Do not allow deletions

### `dev` branch
- Require pull request reviews (at least 1 approval)
- Require status checks to pass

## FAQ

**Q: Can I deploy to staging multiple times with the same version?**
No. Each staging deployment should have a unique version. If you need to redeploy, create `v1.0.1`.

**Q: What if staging tests fail?**
Do not merge to `main`. Fix the issues in `dev`, create a new release `v1.0.1`, and retest in staging.

**Q: Can I skip staging and deploy directly to prod?**
No. All production deployments must be validated in staging first.

**Q: Who can approve production deployments?**
This is configured in GitHub repository settings under Environments. Typically: Tech Leads, Data Engineering Managers.

**Q: What if I need to rollback production?**
Create a new release from the previous working version tag and deploy it through the normal process.

**Q: How do I know what version is running in each environment?**
Check GitHub Releases page or use Databricks workspace tags. Each deployment tags the workspace with the version.

## Additional Resources

- [Semantic Versioning Specification](https://semver.org/)
- [Databricks Asset Bundles Documentation](https://docs.databricks.com/dev-tools/bundles/)
- [GitHub Actions Documentation](https://docs.github.com/en/actions)
- [GitHub Environments and Approvals](https://docs.github.com/en/actions/deployment/targeting-different-environments/using-environments-for-deployment)
