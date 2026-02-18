# Salesforce Unity Catalog connection — setup & notes

## Summary ✅
- We use a Unity Catalog *Connection* to allow Databricks to reach Salesforce and land Bronze tables.  
- The repo contains automation (Databricks API / CI) to create a Salesforce connection, but that automation requires an OAuth **refresh token** (not currently available).  Because of that, the connection in the workspace was created manually and pipelines reference it at runtime.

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
Below is the essential snippet used by CI to create/update the Unity Catalog connection.  Optional override inputs (`SF_CLIENT_ID_INPUT`, `SF_DOMAIN_INPUT`) have been removed from this example for clarity — the workflow primarily reads credentials from the configured Secrets Manager secret.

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

---

## Next steps / recommendations ✨
- If we can obtain a valid OAuth refresh token for the Salesforce OAuth client, add it to Secrets Manager and enable the CI step so connection creation becomes automated.
- Short-term: keep the manually-created connection in the workspace and ensure the pipeline's run‑as SP has the needed permissions.
- Optional: change pipeline `connection_name` to the canonical `salesforce_connection` created by CI (if you prefer automation parity).
