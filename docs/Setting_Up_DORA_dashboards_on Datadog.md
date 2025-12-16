# GitHub Actions: reusable-deploy.yml — DORA dashboards workflow


## Overview / Purpose
- The reusable workflow (`reusable-deploy.yml`) defines a CI/CD flow that runs on caller workflows to produce DORA metrics dashboards.

- The workflow is designed to be reusable by other workflows (triggered via `uses:`) or invoked directly on push / pull-request / manual dispatch (depending on the configuration in <workspace>-deploy.yml file).

---

## High-level functional flow

1. Workflow trigger is configured to run on specific events (`workflow_call` for reusability).
2. Checkout repository to get code.
3. Validate Databricks credentials and connectivity for the target environment (validate job).
- Deploy a Databricks bundle to the configured DAB target (deploy job).
- Notify Datadog at deploy START and FINISH (using datadog-ci).
- Report failures via a repository script on failure.

---

## Datadog integration points (what the workflow does)

- Uses the datadog-ci package (invoked with `npx --yes @datadog/datadog-ci@latest dora deployment`) to notify Datadog of:
  - Deployment START (before bundle deploy)
  - Deployment FINISH (on success)
- On failure, a repository script `.github/scripts/report_failure_events.js` is executed to post failure events to Datadog (this allows clear error reporting).
- Key env/secrets for Datadog:
  - `DATADOG_CI_ALCHEMY` (repo secret) — used by datadog-ci commands
  - `DD_SITE` (workflow env) — defaults to `datadoghq.com`
  - `DEPLOY_ENV` input — logical environment label used in Datadog events

## Jobs & step-by-step flow

Follow these simple, actionable steps to run the reusable Databricks deploy workflow along with sending metrics to datadog:

1. Verify repository variables and secrets exist:
   - Repository variable: GH_AWS_ROLE_ARN.
   - Secrets: DATADOG_CI_ALCHEMY (Datadog API key). 

2. Prepare caller inputs before invoking the reusable workflow.

3. Trigger the workflow from a caller job or the Actions UI

4. Watch the validate job run first. 

5. Proceed to deploy job only if validate job succeeds.

6. Watch the deploy job. In deploy:
   - Confirm DEPLOY_START_TIME is set in environment.
   - Check Datadog START notification step: it should run and not error (requires DATADOG_CI_ALCHEMY).
   - Ensure Python 3.12 and Databricks CLI are installed.
   - Verify get-databricks-creds step outputs DATABRICKS_HOST and DATABRICKS_TOKEN.
   - Run the bundle deploy step: databricks bundle deploy -t <dab_target>.
   - If the deploy step succeeds, Datadog FINISH notification will run.
   - If the deploy step fails, the failure reporting script (.github/scripts/report_failure_events.js) will run to post failure events.

## Expected outcome when workflow runs successfully

- `validate` job:
  - Retrieves Databricks secret from Secrets Manager successfully
  - Either `databricks bundle validate` passes OR direct Databricks API checks succeed
- `deploy` job:
  - Datadog START event posted
  - `databricks bundle deploy -t <dab_target>` completes successfully
  - Datadog FINISH event posted
  
- If the deploy job fails:
  - `report_failure_events.js` will be run to report failure to Datadog
  - Workflow run status will indicate failure and logs will contain stack traces and error messages

## Where to look in logs for common issues

- `Debug variables` steps (in both jobs) print:
  - GH_AWS_ROLE_ARN 
  - AWS_REGION (input)
  - Target environment and DAB target
  - Git ref being checked out
  
- Secrets Manager access:
  - If retrieval fails, the `validate` job prints the AWS CLI error message; check IAM role permissions and secret name pattern.

- Databricks CLI commands:
  - `databricks bundle validate` and `databricks bundle deploy` logs show bundle validation and deployment output.
  - If `databricks current-user me` or `databricks workspace list /` fails, the `validate` job will print those calls' output for debugging.

- Datadog events:
  - `npx datadog-ci` command outputs success/failure info. If it fails, check the `DATADOG_CI_ALCHEMY` secret and `DD_SITE`.

---

## Troubleshooting checklist & common fixes

1. `databricks bundle validate` or `databricks bundle deploy` fails
   - Symptom: bundle validation or deploy errors, stack trace in logs
   - Fix:
     - Check that DATABRICKS_HOST and DATABRICKS_TOKEN are valid (ensure token hasn't expired).
     - Run `databricks bundle validate -t <target>` locally with exported DATABRICKS_HOST and DATABRICKS_TOKEN to reproduce.
 
2. Datadog events failing / unauthorized
   - Symptom: datadog-ci outputs 401/403 or fails to post events
   - Fix:
     - Confirm `DATADOG_CI_ALCHEMY` secret exists and is valid.
     - Confirm `DD_SITE` matches your Datadog region (e.g., datadoghq.com vs datadoghq.eu).

4. Error: Datadog Rejected the Event with “started_at: event must not be older than 2 years
    - Symptom: Your GitHub Actions job failed with:

    ```
    Datadog response: {"errors":[{"title":"Generic Error","detail":"started_at: event must not be older than 2 years"}]}

    ```
    - Root Cause: The script was generating timestamps in microseconds, not nanoseconds. Datadog requires → nanoseconds
    - Fix: Convert milliseconds → nanoseconds:

    ```
    started_at: Date.now() * 1e6
    ```

---