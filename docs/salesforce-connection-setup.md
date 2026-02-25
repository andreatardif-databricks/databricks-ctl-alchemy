# Salesforce Unity Catalog connection — setup & notes

## Summary ✅
- The repository does **not** currently contain working automation to create the Salesforce Unity Catalog connection — it was created manually in the workspace. The steps to automate creation (Databricks API / CI) are described in this README and should be implemented when a valid OAuth refresh token is available.
- While automation is the desired state, the pipeline today references the manually-created connection so Bronze tables can be ingested from Salesforce.

---

## Pipeline configuration overview 🧩
The end‑to‑end Salesforce workflow is split across **two YAML configurations**
within the bundle:

1. **Salesforce‑to‑Bronze ingestion** – defined in the first YAML file, this
   section uses Databricks *Lakeflow Connect* (Unity Catalog connection type
   `SALESFORCE`) to pull raw Salesforce objects directly into a Bronze table.
   The connection name, catalog/schema targets, and object list are specified
   here, and each ingestion job executes under the pipeline's `run_as` service
   principal.
2. **Bronze‑to‑Silver transformation/load** – handled by the second YAML file,
   which describes schema transformation, redaction, deduplication, and any
   type changes required to promote raw records to Silver.  This config points
   the pipeline at the Bronze tables produced by the first step and defines the
   merge logic.

These files are packaged with the pipeline code and are evaluated by the
framework at runtime.  Keeping the two concerns separate makes it easy to
reconfigure ingestion without touching downstream logic, and vice‑versa.

---

---

## How creation is intended to work (automation) 🔁
- CI/Deploy uses the Databricks REST API (via the `databricks` CLI) to create/update a Unity Catalog connection:

```bash
# example (simplified)
databricks api post /api/2.1/unity-catalog/connections --json '{
  "name": "salesforce_connection",
  "connection_type": "SALESFORCE",
  "options": {
    "client_id": "<client-id>",
    "client_secret": "<client-secret>",
    "refresh_token": "<refresh-token>",
    "is_sandbox": true
  }
}'
```

- The actual deploy step that attempts this lives in: `./.github/workflows/deploy-databricks.yml` (step: *Setup Salesforce Unity Catalog connection*).

### CI step example (GitHub Actions) — simplified
Below is the essential snippet used by CI to create/update the Unity Catalog connection. The workflow primarily reads credentials from the configured Secrets Manager secret.

```yaml
- name: Setup Salesforce Unity Catalog connection
  id: setup-salesforce-connection
  env:
    DATABRICKS_HOST: ${{ steps.get-databricks-creds.outputs.DATABRICKS_HOST }}
    DATABRICKS_TOKEN: ${{ steps.get-databricks-creds.outputs.DATABRICKS_TOKEN }}
    SF_SECRET_ARN: ${{ inputs.sf_secret_arn }}       # Secrets Manager ARN containing SF credentials
    SF_AWS_REGION: ${{ inputs.sf_aws_region }}
  run: |
    # Determine Secrets Manager region
    region=${SF_AWS_REGION:-${{ inputs.aws_region }}}

    echo "Fetching Salesforce secrets from Secrets Manager: $SF_SECRET_ARN"
    SECRET_VALUE=$(aws secretsmanager get-secret-value --secret-id "$SF_SECRET_ARN" --region "$region" --query SecretString --output text)

    # Prefer consumer_key/consumer_secret stored in the secret
    consumer_key=$(echo "$SECRET_VALUE" | jq -r '.consumer_key')
    consumer_secret=$(echo "$SECRET_VALUE" | jq -r '.consumer_secret')

    payload=$(jq -n --arg name "salesforce_connection" --arg connection_type "SALESFORCE" \
      --arg consumer_key "$consumer_key" --arg consumer_secret "$consumer_secret" \
      '{connection_type:$connection_type, name:$name, options:{client_id:$consumer_key, client_secret:$consumer_secret, refresh_token:$consumer_key, is_sandbox:true}}')

    # Send payload to Databricks Unity Catalog API
    databricks api post /api/2.1/unity-catalog/connections --json "$payload" || { echo "databricks api post failed"; exit 1; }
```

> Important: creating an OAuth-based Salesforce connection programmatically requires a valid OAuth refresh token. We do not currently have a usable refresh token for the Salesforce OAuth client, so the CI path cannot complete this step automatically.

---

## Current state (why it's manual) ✋
- Because the refresh token is unavailable, the connection was created manually in the Databricks workspace UI by an operator.  
- The manually-created connection is then used by the Salesforce ingestion pipeline to read data and write Bronze tables.

---

## Where the pipeline references the connection 🔗
- Pipeline config: `src/pipeline_framework/pipelines/salesforce/pipelines.yml` — look for `connection_name:` under the `ingestion_definition` block.  The pipeline uses that connection to run the Salesforce reader/ingestion.
- Table selection and ingestion behavior (SCD type, destination catalog/schema) are defined in the same YAML under `ingestion_definition.objects`.

### Pipeline configuration details 🛠
The Salesforce pipeline is driven by two YAML files pulled from the bundle, as
outlined above:

1. **`pipelines/salesforce/pipelines.yml`** – defines the DLT pipelines themselves.
   * Each pipeline (bronze & silver) points to `src/pipeline_framework/pipeline_entry.py` as
     the entrypoint and specifies the `config_path` to the tables.conf file.
   * Runtime variables such as `salesforce_table_prefix` or `user_prefix` are
     injected via the Databricks bundle and made available through Spark
     configuration (e.g. `${env:salesforce_table_prefix}`).
   * The `salesforce_table_prefix` is normally computed from the `user_prefix`
     (set in the environment YAML) and is used by the framework to namespace
     bronze/silver table names per user or deployment.
   * Catalog targets (`catalog`/`destination_catalog`) and `scd_type` values are
     also configured here; the bronze pipeline typically uses
     `SCd_TYPE_APPEND_ONLY` for raw data, while silver tables may use
     `SCd_TYPE_SNAPSHOT`/`CDC` as appropriate.

2. **`pipelines/salesforce/tables.conf`** – holds the unified table definition
   for both pipelines.
   * The `bronze` section lists the Salesforce objects to ingest and any
     redaction rules (`redact_columns` or the new inline mappings).
   * The `silver` section contains transformations applied to the bronze tables,
     including column redactions, `lowercase_columns` (enabled by default), and
     `primary_keys`/`incremental_columns` used to drive merges.
   * When `salesforce_table_prefix` or `user_prefix` is non-empty, the
     `TableNameResolver` prepends this prefix to every destination table name,
     ensuring isolation between concurrent developers.

> Tip: you can inspect the generated `PipelineConfig` by running the pipeline
> entry locally with `--dry-run` which simply prints the resolved configuration
> to the notebook output. This is handy for debugging prefix or connection
> name issues.

---

## Next steps / recommendations ✨
- If we can obtain a valid OAuth refresh token for the Salesforce OAuth client, add it to Secrets Manager and enable the CI step so connection creation becomes automated.
- Short-term: keep the manually-created connection in the workspace and ensure the pipeline's run‑as SP has the needed permissions.
