# Gitflow and Deployment Strategy for Alchemy

## Overview

This document describes the git workflow and deployment strategy for the Alchemy Databricks project. We use a simplified gitflow with semantic versioning and GitHub Actions for automated deployments.

## Branch Structure

- **`main`** - Production branch (protected, represents production state)
- **`dev`** - Development/integration branch (auto-deploys to dev environments)
- **`feature/*`** - Feature branches (created from `main`, merged to `dev` via PR)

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

### Step 2: Create Feature Branch from Main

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

**Method 1: Automated Version Management (Recommended)**

Use GitHub Actions to automatically calculate and create the version:

1. Go to GitHub → **Actions** → **Create Release** workflow
2. Click **Run workflow**
3. Select options:
   - **VERSION_INCREMENT**: Choose `major`, `minor`, or `patch`
   - **SOURCE_BRANCH**: `dev` (default)
4. Click **Run workflow**

**What happens automatically:**
1. Workflow reads the latest tag (e.g., `v1.0.0`)
2. Calculates next version based on your choice:
   - `major`: `v1.0.0` → `v2.0.0` (breaking changes)
   - `minor`: `v1.0.0` → `v1.1.0` (new features)
   - `patch`: `v1.0.0` → `v1.0.1` (bug fixes)
3. Creates and pushes the new tag
4. Creates GitHub Release with changelog
5. **Automatically deploys to ctl-stage** ✅
   - Publishes Python wheels
   - Runs unit tests
   - Deploys bundle via DAB
6. Production deployments await approval:
   - `tai-prod-deploy.yml` → **Pauses waiting for approval** ⏸️
   - `ctl-prod-deploy.yml` → **Pauses waiting for approval** ⏸️

**Method 2: Manual Tag Push**

If you prefer to create tags manually:

```bash
# Make sure you're on the dev branch
git checkout dev
git pull origin dev

# Create and push a tag (follows semantic versioning)
git tag v1.0.0
git push origin v1.0.0
```

This will automatically create a GitHub Release and trigger the `ctl-stage-deploy.yml` workflow separately.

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
2. **Code Review** (can be expedited for critical issues)
3. **Merge to `main`**
4. **Create Release** `v1.0.1` from `main` → automatically deploys to staging
5. **Validate** in staging (expedited testing)
6. **Deploy to Production** using same `v1.0.1` version via manual workflow trigger

## GitHub Actions Workflows

We use a **reusable workflow** approach with environment-specific caller workflows:

### Workflow 0: Automated Release Creation from Tags
- **File**: `.github/workflows/create-release-from-tag.yml`
- **Triggers**:
  - Push to tags matching `v*` pattern (e.g., `v1.0.0`, `v2.1.3`)
- **Purpose**: Automatically creates GitHub Releases when tags are pushed
- **Note**: This eliminates manual release creation in GitHub UI
- **Result**: Created release triggers staging and production deployment workflows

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

**Q: How do I create a release now that it's automated?**
You have two options:
1. **Recommended**: Use GitHub Actions → Create Release workflow → Run workflow → Choose version increment (major/minor/patch). The workflow automatically reads the last tag and calculates the next version.
2. **Manual**: Push a tag from the dev branch: `git tag v1.0.0 && git push origin v1.0.0`. The workflow will automatically create the GitHub Release.

**Q: How does the automatic version calculation work?**
When you trigger the workflow manually, it:
1. Finds the latest tag (e.g., `v1.0.0`)
2. Increments based on your choice: major (`v2.0.0`), minor (`v1.1.0`), or patch (`v1.0.1`)
3. Creates the tag and release automatically

**Q: What happens if I push a tag with an invalid format?**
The workflow only triggers on tags matching the `v*` pattern (e.g., `v1.0.0`). Tags without the `v` prefix or non-version tags won't trigger the workflow.

**Q: Why do we deploy to dev on PR creation instead of on merge?**
Deploying on PR creation allows you to test your changes in the dev environments before merging to main. This catches issues early.

**Q: Can I deploy to staging multiple times with the same version?**
No. Each staging deployment should have a unique version. If you need to redeploy, create `v1.0.1`.

**Q: What if staging tests fail?**
Fix the issues in `main`, create a new release `v1.0.1`, and retest in staging.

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
