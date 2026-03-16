# Salesforce Unity Catalog connection — setup & notes

## Summary ✅
- The Salesforce pipeline is built using two bundled YAML configurations: one for Salesforce‑to‑Bronze ingestion (leveraging a Unity Catalog connection of type `SALESFORCE`) and a second for Bronze‑to‑Silver transformation and load.  These configs drive DLT pipelines defined in `pipelines/salesforce/pipelines.yml` and `pipelines/salesforce/tables.conf`, and the framework evaluates them at runtime to perform ingestion and schema promotion.
- The repository does **not** currently contain working automation to create the Salesforce Unity Catalog connection; the connection itself was created manually in the workspace.  Steps to automate creation (Databricks API / CI) are described later in this README and should be implemented when a valid OAuth refresh token is available.
- While automation is the desired state, the pipeline today references the manually-created connection so Bronze tables can be ingested from Salesforce.

---

## Pipeline configuration 🛠
The end‑to‑end Salesforce workflow is built using two bundled YAML configurations:

1. **Salesforce‑to‑Bronze ingestion** (**`pipelines/salesforce/pipelines.yml`**) – defined in the first YAML file, this
   section uses Databricks *Lakeflow Connect* (Unity Catalog connection type
   `SALESFORCE`) to pull raw Salesforce objects directly into a Bronze table.
   The connection name, catalog/schema targets, and object list are specified
   here, and each ingestion job executes under the pipeline's `run_as` service
   principal.
2. **Bronze‑to‑Silver transformation/load** (**`pipelines/salesforce/tables.conf`**) – handled by the second YAML file,
   which describes schema transformation, redaction, deduplication, and any
   type changes required to promote raw records to Silver.

These files are packaged with the pipeline code and are evaluated by the
framework at runtime. 

---

## Where the pipeline references the connection 🔗
- Pipeline config: `src/pipeline_framework/pipelines/salesforce/pipelines.yml` — look for `connection_name:` under the `ingestion_definition` block.  The pipeline uses that connection to run the Salesforce reader/ingestion.
- Table selection and ingestion behavior (SCD type, destination catalog/schema) are defined in the same YAML under `ingestion_definition.objects`.

---

## Current state (why it's manual) ✋
- Because the refresh token is unavailable, the connection was created manually in the Databricks workspace UI by an operator.  
- The manually-created connection is then used by the Salesforce ingestion pipeline to read data and write Bronze tables.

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

## Next steps / recommendations ✨
- If we can obtain a valid OAuth refresh token for the Salesforce OAuth client, add it to Secrets Manager and enable the CI step so connection creation becomes automated.
- Short-term: keep the manually-created connection in the workspace and ensure the pipeline's run‑as SP has the needed permissions.
