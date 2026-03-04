# GitHub Actions Setup Guide

This guide walks you through setting up GitHub Actions workflows for automated Databricks deployments.

## Overview

We use a **reusable workflow** approach to minimize code duplication. All deployment workflows call a shared reusable workflow (`deploy-databricks.yml`) with environment-specific parameters.

| Workflow | File | Trigger | Target Environment |
|----------|------|---------|-------------------|
| **Create Release & Deploy to Stage** | `create-release-from-tag.yml` | Manual trigger OR push to `v*` tags | Creates release, then deploys to ctl-stage (manual only) |
| Deploy to Dev | `ctl-dev-deploy.yml` | Push to `dev` or PR to `dev` | ctl-dev |
| Deploy to External Contractors | `ctl-external-contractors-deploy.yml` | Push to `dev` or PR to `dev` | ctl-external-contractors |
| Deploy to Staging | `ctl-stage-deploy.yml` | GitHub Release published (from `dev`) | ctl-stage |
| Deploy to Production (Ireland) | `tai-prod-deploy.yml` | GitHub Release published (with approval) | tai-prod |
| Deploy to Production (US) | `ctl-prod-deploy.yml` | GitHub Release published (with approval) | ctl-prod |
| **Reusable Workflow** | `deploy-databricks.yml` | Called by other workflows | Any environment |

## Prerequisites

You need **Service Principals** for each workspace:
1. Service Principal for ctl-dev workspace
2. Service Principal for ctl-external-contractors workspace
3. Service Principal for ctl-stage workspace
4. Service Principal for ctl-prod workspace (US)
5. Service Principal for tai-prod workspace (Ireland)

Each Service Principal needs:
- `CAN_MANAGE` permissions on the Databricks workspace
- Ability to create and manage bundles
- Access to necessary catalogs, schemas, and compute resources

**Note**: We use AWS OIDC authentication with Secrets Manager instead of direct service principal credentials in GitHub Secrets.

## Step 1: Configure AWS OIDC and Secrets Manager

We use **AWS OIDC authentication** instead of storing credentials directly in GitHub Secrets. This is more secure and follows AWS best practices.

### Architecture
1. GitHub Actions uses OIDC to assume an AWS IAM role
2. The IAM role has permissions to read from AWS Secrets Manager
3. Databricks credentials are stored in Secrets Manager for each environment
4. Workflows retrieve credentials at runtime

### Required AWS Resources

#### 1. GitHub OIDC Provider (already configured)
The AWS account should have an OIDC provider configured for GitHub Actions.

#### 2. IAM Role for GitHub Actions
- **Role Name**: Should be stored in GitHub variable `GH_AWS_ROLE_ARN`
- **Trust Policy**: Allows GitHub Actions from your repository to assume the role
- **Permissions**: `secretsmanager:GetSecretValue` for the environment-specific secrets

#### 3. Secrets in AWS Secrets Manager

Each environment needs a secret in AWS Secrets Manager with the following format:

**Secret Name Pattern**: `{environment}-us-east-1/{environment}-us-east-1-github-actions/credentials`

**Secret Value (JSON)**:
```json
{
  "host": "https://dbc-xxxxx.cloud.databricks.com",
  "token": "dapi..."
}
```

**Required Secrets**:
- `ctl-dev-us-east-1/ctl-dev-us-east-1-github-actions/credentials`
- `ctl-external-contractors-us-east-1/ctl-external-contractors-us-east-1-github-actions/credentials`
- `ctl-stage-us-east-1/ctl-stage-us-east-1-github-actions/credentials`
- `ctl-prod-us-east-1/ctl-prod-us-east-1-github-actions/credentials`
- `tai-prod-eu-west-1/tai-prod-eu-west-1-github-actions/credentials` (for Ireland)

### How to Get Databricks Token

1. Go to Databricks workspace → **Settings** → **Identity and access** → **Service principals**
2. Find or create your Service Principal for the environment
3. Click on the Service Principal name
4. Go to **Tokens** tab (or **OAuth secrets**)
5. Generate a token/secret
6. Store in AWS Secrets Manager

## Step 2: Configure GitHub Variables and Environments

Navigate to: **GitHub Repository → Settings**

### Configure Repository Variables
Go to **Secrets and variables → Actions → Variables**

1. Click **New repository variable**
2. **Name**: `GH_AWS_ROLE_ARN`
3. **Value**: `arn:aws:iam::{account-id}:role/{role-name}`
4. Click **Add variable**

### Configure GitHub Environments

Navigate to: **Settings → Environments**

### Create "ctl-databricks/ctl-dev" Environment
1. Click **New environment**
2. Name: `ctl-databricks/ctl-dev`
3. No protection rules needed (auto-deploy on PR)
4. Click **Configure environment**

### Create "ctl-databricks/ctl-external-contractors" Environment
1. Click **New environment**
2. Name: `ctl-databricks/ctl-external-contractors`
3. No protection rules needed (auto-deploy on PR)
4. Click **Configure environment**

### Create "ctl-databricks/ctl-stage" Environment
1. Click **New environment**
2. Name: `ctl-databricks/ctl-stage`
3. (Optional) Add protection rules:
   - Wait timer: 0 minutes
   - Required reviewers: None (or add if you want approval for staging)
4. Click **Configure environment**

### Create "ctl-databricks/ctl-prod" Environment
1. Click **New environment**
2. Name: `ctl-databricks/ctl-prod`
3. **Protection rules** (REQUIRED):
   - ✅ **Required reviewers**: Add team members who can approve prod deployments
     - Example: Tech Leads, Engineering Managers
     - Require at least 1-2 reviewers
   - (Optional) **Wait timer**: Add 5-10 minute delay before approval is even allowed
   - ✅ **Deployment branches**: Select "Protected branches only" - limit to `main` branch
4. Click **Save protection rules**

### Create "tai-databricks/tai-prod" Environment (Ireland)
1. Click **New environment**
2. Name: `tai-databricks/tai-prod`
3. **Protection rules** (REQUIRED):
   - ✅ **Required reviewers**: Same reviewers as ctl-prod
   - (Optional) **Wait timer**: Add 5-10 minute delay
   - ✅ **Deployment branches**: Select "Protected branches only" - limit to `main` branch
4. Click **Save protection rules**

## Step 3: Configure Branch Protection

Navigate to: **GitHub Repository → Settings → Branches**

### Protect `main` Branch
1. Click **Add rule** or edit existing rule
2. Branch name pattern: `main`
3. Configure:
   - ✅ Require a pull request before merging
   - ✅ Require approvals: 1 (or more)
   - ✅ Dismiss stale pull request approvals when new commits are pushed
   - ✅ Require status checks to pass before merging
     - Add status checks for dev deployments (once workflows are set up)
   - ✅ Require conversation resolution before merging
   - ✅ Require linear history (prevents merge commits)
   - ✅ Do not allow bypassing the above settings
   - ✅ Restrict who can push to matching branches (optional)
4. Click **Create** or **Save changes**

## Step 4: Test the Workflows

### Test Dev Deployment
```bash
git checkout main
git pull origin main

# Create feature branch
git checkout -b feature/test-deployment

# Make a small change
echo "# Test" >> README.md
git add README.md
git commit -m "Test dev deployment"
git push origin feature/test-deployment

# Create PR to main on GitHub
```

Watch the workflows in: **Actions** tab

Expected: Both workflows run and deploy to `ctl-dev` and `ctl-external-contractors` workspaces.

### Test Staging Deployment

**Method 1: Automated with Stage Deployment (Recommended)**
1. Go to GitHub → **Actions** → **Create Release & Deploy to Stage** workflow
2. Click **Run workflow**
3. Select:
   - **VERSION_INCREMENT**: `patch` (for testing)
   - **SOURCE_BRANCH**: `dev`
4. Click **Run workflow**
5. Workflow will automatically:
   - Read latest tag and calculate next version
   - Create and push the new tag
   - Create GitHub Release with changelog
   - Publish Python wheels for stage
   - Run unit tests
   - Deploy to `ctl-stage` via DAB

**Method 2: Manual Tag Push (Triggers Separate Workflow)**
```bash
# After merging the PR to dev
git checkout dev
git pull origin dev

# Create and push a tag
git tag v0.1.0
git push origin v0.1.0
```

Watch the workflows in: **Actions** tab → **Create Release** (for Method 1) or **Deploy to Staging** (for Method 2)

Expected: 
1. **Method 1**: Single workflow run that creates release and deploys to stage
2. **Method 2**: Two separate workflows - release creation, then stage deployment via `ctl-stage-deploy.yml`

### Test Production Deployment
```bash
# After staging is validated
# From GitHub UI:
# 1. Go to Actions tab
# 2. Select "Deploy to Production" workflow (once created)
# 3. Click "Run workflow"
# 4. Enter version: v0.1.0 (same as staging)
# 5. Click "Run workflow"
```

Expected:
1. Workflow starts
2. Validation passes
3. Pauses at production environments (waiting for approval)
4. Designated reviewer approves
5. Deploys to `ctl-prod` (US) and `tai-prod` (Ireland) workspaces

## Workflow Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│ 1. Clone repo                                                    │
│ 2. Create feature branch from main                              │
│ 3. Make changes and push                                         │
│ 4. Create PR to dev                                             │
└────────────────────────┬────────────────────────────────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ PR opened/updated triggers workflows    │
           │ - ctl-dev-deploy.yml                    │
           │ - ctl-external-contractors-deploy.yml   │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌──────────────────────────────────────┐
           │ Deploy to ctl-dev + ctl-external...  │
           │ (Auto-deploy for testing)            │
           └─────────────┬────────────────────────┘
                         ↓
           ┌─────────────────────────────┐
           │ Code Review → Merge to dev  │
           └─────────────┬───────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ Create Release (2 options):             │
           │                                         │
           │ A) Manual: GHA → Run workflow           │
           │    - Choose major/minor/patch           │
           │    - Auto-calculates next version       │
           │    - Creates tag + release              │
           │    - Deploys to stage (same workflow)   │
           │                                         │
           │ B) Manual: Push tag v1.0.0              │
           │    git tag v1.0.0                       │
           │    git push origin v1.0.0               │
           │    - Auto-creates release               │
           │    - Triggers separate stage workflow   │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ GitHub Release created (v1.0.0)         │
           │ (create-release-from-tag.yml)           │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ If Option A: Deploy to stage continues  │
           │ If Option B: Triggers ctl-stage-deploy  │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌─────────────────────────────────────────┐
           │ Stage Deployment:                       │
           │ - Publish Python wheels                 │
           │ - Run unit tests                        │
           │ - Deploy bundle via DAB                 │
           └─────────────┬───────────────────────────┘
                         ↓
           ┌─────────────────────────────┐
           │ Validate in staging         │
           │ - Run tests                 │
           │ - Check data quality        │
           └─────────────┬───────────────┘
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
           ┌────────────────────────────────┐
           │ Deploy to ctl-prod (US)        │
           │ Deploy to tai-prod (Ireland)   │
           └────────────────────────────────┘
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
