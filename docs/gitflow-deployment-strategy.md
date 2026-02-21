# Gitflow and Deployment Strategy for Alchemy

## Overview

This document describes the git workflow and deployment strategy for the Alchemy Databricks project. We use a simplified gitflow with semantic versioning and GitHub Actions for automated deployments.

## Branch Structure

- **`main`** - Production branch (protected, represents production state)
- **`dev`** - Development/integration branch (auto-deploys to dev environments)
- **`feature/*`** - Feature branches (created from `dev`, merged to `dev` via PR)

## Environments

| Environment | Workspace | Deployed From | Trigger |
|-------------|-----------|---------------|---------|
| Development | `ctl-dev` + `ctl-external-contractors` | `dev` branch | Push to `dev` or PR to `dev` |
| Staging | `ctl-stage` | Release tag from `dev` | GitHub Release created from `dev` |
| Production (Ireland) | `tai-prod` | Release tag | Release published (requires approval) |
| Production (US) | `ctl-prod` | Release tag | Release published (requires approval) |

## Complete Workflow

### Step 1: Clone Repository

```bash
# Clone the repository
git clone <repository-url>
cd alchemy
```

### Step 2: Create Feature Branch from Dev

```bash
# Start from dev branch
git checkout dev
git pull origin dev

# Create feature branch
git checkout -b feature/DATA-1234-add-new-pipeline

# Make changes, commit
git add .
git commit -m "Add new pipeline for user events"
git push origin feature/DATA-1234-add-new-pipeline
```

### Step 3: Create Pull Request to Dev

1. **Create Pull Request** from `feature/DATA-1234-add-new-pipeline` → `dev`
2. **Code Review** by team members
3. **Automatic Deployment**: GitHub Actions automatically validates and deploys to development environments:
   - `ctl-dev` workspace
   - `ctl-external-contractors` workspace

### Step 4: Merge to Dev

Once code review is complete and dev testing is successful:

1. **Merge PR** to `dev` branch
2. **Auto-deploy**: Merging triggers automatic deployment to both dev environments
3. Code is now in dev and ready for staging release

### Step 5: Cut Release for Staging from Dev

Create a GitHub Release from the dev branch to deploy to staging:

1. Go to GitHub → **Releases** → **Draft a new release**
2. Click **Choose a tag** → Enter `v1.0.0` (follows semantic versioning)
3. **Target**: Select `dev` branch (important!)
4. **Release title**: `Release v1.0.0`
5. **Description**: Add release notes describing changes
6. Click **Publish release**

**Result**: Publishing the release triggers THREE workflows:
- `ctl-stage-deploy.yml` → Deploys immediately to ctl-stage ✅
- `tai-prod-deploy.yml` → **Pauses waiting for approval** ⏸️
- `ctl-prod-deploy.yml` → **Pauses waiting for approval** ⏸️

### Step 6: Test in Staging

Test the deployment in `ctl-stage`:
- Run end-to-end tests
- Validate data quality
- Check pipeline execution
- Verify no regressions

### Step 7: A/B Test in tai-prod (Ireland - Lower Traffic)

Once staging validation is successful, approve deployment to Ireland first:

1. **Navigate to GitHub Actions**
2. Find the **"Deploy to tai-prod"** workflow (waiting for approval)
3. **Approve deployment**
4. Code deploys to `tai-prod` workspace
5. **Monitor** with lower Ireland traffic
6. **Validate** no issues with production workload

### Step 8: Deploy to ctl-prod (US Production)

After tai-prod validation, approve US production:

1. **Navigate to GitHub Actions**
2. Find the **"Deploy to ctl-prod"** workflow (waiting for approval)
3. **Approve deployment**
4. Same `v1.0.0` deploys to `ctl-prod` workspace

**Why A/B test in tai-prod first?**
- Lower traffic in Ireland = safer testing ground
- Catch production-specific issues before US deployment
- Can rollback tai-prod without affecting ctl-prod

### Step 9: Merge Dev to Main

After successful production deployment, merge dev to main to keep main in sync:

1. **Create Pull Request** from `dev` → `main`
2. **Code Review** (final verification)
3. **Merge PR** to `main`
4. Main branch now represents production state

**Why merge to main?**
- Main represents what's actually in production
- Provides clean history and audit trail
- Future features branch from production-ready code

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
# Create hotfix branch from main (production code)
git checkout main
git pull origin main
git checkout -b hotfix/v1.0.1-fix-critical-bug

# Make fix, commit
git add .
git commit -m "Fix critical bug in data validation"
git push origin hotfix/v1.0.1-fix-critical-bug
```

1. **Create PR** from `hotfix/v1.0.1-fix-critical-bug` → `main`
2. **Code Review** (can be expedited for critical issues)
3. **Merge to `main`**
4. **Create Release** `v1.0.1` from `main` → deploys to staging automatically
5. **Validate** in staging (expedited testing)
6. **Approve** tai-prod and ctl-prod deployments via GitHub Actions UI
7. **Cherry-pick to dev** so dev doesn't regress:

```bash
git checkout dev
git pull origin dev
git cherry-pick <hotfix-commit-sha>
git push origin dev
```

This ensures dev stays up to date with the fix without pulling in all of main.

## GitHub Actions Workflows

We use a **reusable workflow** approach with environment-specific caller workflows:

### Workflow 1: Deploy to Dev Environments
- **Files**:
  - `.github/workflows/ctl-dev-deploy.yml`
  - `.github/workflows/ctl-external-contractors-deploy.yml`
- **Triggers**:
  - Push to `dev` branch → Auto-deploy to dev environments
  - Pull request to `dev` → Validate deployment
  - Manual trigger via `workflow_dispatch`

### Workflow 2: Deploy to Staging
- **File**: `.github/workflows/ctl-stage-deploy.yml`
- **Triggers**:
  - GitHub Release published (from `dev` branch) → Auto-deploy to `ctl-stage`
  - Manual trigger via `workflow_dispatch`
- **Note**: No approval required, deploys immediately

### Workflow 3: Deploy to Production (Ireland)
- **File**: `.github/workflows/tai-prod-deploy.yml`
- **Triggers**:
  - GitHub Release published → **Waits for approval**
  - Manual trigger via `workflow_dispatch`
- **Deploys to**: `tai-prod` workspace (Ireland)
- **Approval Gate**: Required via GitHub Environment protection
- **Use case**: A/B testing with lower traffic before US deployment

### Workflow 4: Deploy to Production (US)
- **File**: `.github/workflows/ctl-prod-deploy.yml`
- **Triggers**:
  - GitHub Release published → **Waits for approval**
  - Manual trigger via `workflow_dispatch`
- **Deploys to**: `ctl-prod` workspace (US)
- **Approval Gate**: Required via GitHub Environment protection

### Reusable Workflow
- **File**: `.github/workflows/deploy-databricks.yml`
- **Purpose**: Contains all common deployment logic (validation, AWS auth, Databricks deployment)
- **Called by**: All environment-specific workflows above

## Branch Protection Rules

Configure in GitHub Settings → Branches:

### `main` branch
- Require pull request reviews (at least 1 approval)
- Require status checks to pass (dev deployments must succeed)
- Do not allow force push
- Do not allow deletions
- Require linear history (recommended)

## FAQ

**Q: Why do we deploy to dev on PR creation instead of on merge?**
Deploying on PR creation allows you to test your changes in the dev environments before merging to main. This catches issues early.

**Q: Can I deploy to staging multiple times with the same version?**
No. Each staging deployment should have a unique version. If you need to redeploy, create `v1.0.1`.

**Q: What if staging tests fail?**
Fix the issues in `dev`, create a new release with a bumped version (e.g., `v1.0.1`), and retest in staging.

**Q: Can I skip staging and deploy directly to prod?**
No. All production deployments must be validated in staging first.

**Q: Why use the same version number for prod as staging?**
This ensures the exact code tested in staging goes to production. It's the industry standard and simplifies traceability and rollback.

**Q: Who can approve production deployments?**
This is configured in GitHub repository settings under Environments. Typically: Tech Leads, Data Engineering Managers.

**Q: What if I need to rollback production?**
Trigger the production deployment workflow with the previous working version tag (e.g., `v1.0.0`).

**Q: How do I know what version is running in each environment?**
Check GitHub Releases page or use Databricks workspace tags. Each deployment tags the workspace with the version.

**Q: How does the Ireland (tai-prod) deployment work?**
The production workflow deploys to both `ctl-prod` (US) and `tai-prod` (Ireland) using the same version number.

## Additional Resources

- [Semantic Versioning Specification](https://semver.org/)
- [Databricks Asset Bundles Documentation](https://docs.databricks.com/dev-tools/bundles/)
- [GitHub Actions Documentation](https://docs.github.com/en/actions)
- [GitHub Environments and Approvals](https://docs.github.com/en/actions/deployment/targeting-different-environments/using-environments-for-deployment)
