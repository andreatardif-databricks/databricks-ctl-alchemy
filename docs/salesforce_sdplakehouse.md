# Salesforce ingestion using Databricks Lakehouse Connect (Lakehouse SDK / SDP)

This document describes how we wire an SDP-style Salesforce ingestion using the `ingestion_definition` block in `src/pipeline_framework/pipelines/chimera/pipelines.yml`, and how the CI deploy pipeline can create or update the required Unity Catalog connection automatically.

Overview
- Goal: Pull Salesforce objects and land them into Unity Catalog tables (Bronze) using Databricks (Jobs or external processes).
- Approach: Use a Databricks-hosted job or an external container to:
  1. Read Salesforce via OAuth (client id/secret) or username/token
  2. Write data to Unity Catalog tables (via Databricks SQL or Lakehouse SDK)
  3. Ensure destination tables exist and are registered in Unity Catalog

Unity Catalog connection (automation)
- The reusable CI workflow `.github/workflows/deploy-databricks.yml` now supports automatic creation/updating of a Unity Catalog connection named `salesforce_connection` during deploy.
- Caller workflows (environment-specific) should forward these optional inputs to the reusable workflow:
  - `sf_secret_arn` — ARN of an AWS Secrets Manager secret containing Salesforce credentials
  - `sf_aws_region` — region of that secret (optional; defaults to the deploy's `aws_region` input)
  - `sf_client_id` — optional explicit Salesforce OAuth `client_id` to prefer/override values derived from Secrets Manager
  - `sf_domain` — optional Salesforce domain to include in the connection (e.g., `login.salesforce.com`)

Behavior
- If `sf_secret_arn` is provided, the deploy job will fetch the secret via AWS Secrets Manager and will parse JSON keys from the secret.
- Supported secret key patterns (pick one):
  - OAuth (preferred): `consumer_key` & `consumer_secret` (these will be mapped to `client_id`/`client_secret`), or `client_id` & `client_secret`
  - Username-based: `username`, `password`, optionally `security_token`
- If OAuth credentials exist, the deploy step will create/update the Unity Catalog connection using OAuth client credentials. Otherwise it will use username/password.
- If `sf_secret_arn` is not set, the step falls back to repository secrets:
  - `SF_CLIENT_ID`, `SF_CLIENT_SECRET`, `SF_USERNAME`, `SF_PASSWORD`, `SF_SECURITY_TOKEN` (if available)
- The connection creation/update is performed using the Databricks CLI:
  - `databricks unity-catalog connections create --json '<payload>'`
  - If create fails (already exists), the workflow will attempt an update:
    - `databricks unity-catalog connections update --name salesforce_connection --json '<payload>'`

Example Secrets Manager JSON (recommended structure)
```
{
  "client_id": "<oauth-client-id>",
  "client_secret": "<oauth-client-secret>"
}
```
Or for username/token:
```
{
  "username": "sf_user@example.com",
  "password": "<password>",
  "security_token": "<security-token>"
}
```
If your existing secret uses `consumer_key`/`consumer_secret`, the deploy script will map those to `client_id`/`client_secret` automatically.

How to forward inputs from an environment workflow
- Example (already applied in `ctl-external-contractors-deploy.yml`):
```yaml
with:
  environment: ctl-external-contractors
  dab_target: external_contractors_v4c
  aws_region: us-east-1
  github_environment: ctl-databricks/ctl-external-contractors
  sf_secret_arn: ${{ secrets.SF_SECRET_ARN }}   # Optional: ARN stored in repo/environment secrets
  sf_aws_region: us-east-1                      # Optional
```

Where the pipeline config lives
- The SF ingestion pipeline configuration lives at `src/pipeline_framework/pipelines/chimera/pipelines.yml` and contains a `pipeline_sfdc` entry that references `connection_name: salesforce_connection`.

Verification & troubleshooting
- Verify the connection exists with:
  - `databricks unity-catalog connections get --name salesforce_connection`
  - or view Connections in the Databricks UI
- The deploy job prints helpful debug output; ensure proper secrets/permissions exist in AWS Secrets Manager and in GitHub environment/repo secrets.

Security notes
- Keep Secrets Manager secrets and GitHub secrets protected (least privilege and environment protections recommended).
- Databricks API calls in the workflow rely on the same credentials used to deploy bundles; make sure the deploy identity has permission to create/update Unity Catalog connections.

If you want, I can:
- Add a small helper script that generates the expected Secrets Manager JSON payload and documents the exact keys and usage, or
- Add a lightweight post-creation connectivity check (e.g., a Databricks Job run or an API test) to validate the connection after creation.
