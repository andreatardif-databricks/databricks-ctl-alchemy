# Salesforce Unity Catalog connection — setup & notes

## Summary ✅
- The Salesforce pipeline is built using two bundled YAML configurations: one for Salesforce‑to‑Bronze ingestion (leveraging a Unity Catalog connection of type `SALESFORCE`) and a second for Bronze‑to‑Silver transformation and load.  These configs drive DLT pipelines defined in `pipelines/salesforce/pipelines.yml` and `pipelines/salesforce/tables.conf`, and the framework evaluates them at runtime to perform ingestion and schema promotion.
- The `connection_name` is parameterized as `${var.salesforce_connection_name}` in `pipelines.yml` and set per environment in the corresponding environment YAML files.
- The connection itself must be created manually via the Databricks UI using the OAuth U2M (User-to-Machine) flow — fully automated M2M connection creation is not possible with Lakeflow Connect.

---

## Per-environment connection naming convention 🏷

| Environment | Connection name | Status |
|---|---|---|
| dev | `ctl-dev-salesforce` | ✅ Created (points to Salesforce sandbox) |
| stage | `ctl-stage-salesforce` | ⏳ Placeholder — not yet created |
| prod | `ctl-prod-salesforce` | ⏳ Placeholder — not yet created |

The variable is set in each environment YAML file under `salesforce_connection_name`.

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
- The connection name resolves to `${var.salesforce_connection_name}`, set per environment in `environments/<env>.yml`.
- Table selection and ingestion behavior (SCD type, destination catalog/schema) are defined in the same YAML under `ingestion_definition.objects`.

---

## One-time OAuth U2M connection creation (manual runbook) ✋

> **Why manual?** Lakeflow Connect only supports OAuth U2M (User-to-Machine) authentication. The initial authorization must be performed by a real user through the Databricks UI. Fully automated M2M connection creation is not possible.

### Steps (Databricks admin)

1. Open the target workspace in a browser and authenticate as an admin:
   - **dev**: `https://dbc-e9387fef-8cf9.cloud.databricks.com`
   - **stage**: `https://dbc-36c5863a-d602.cloud.databricks.com`
   - **prod**: `https://dbc-4c23fcf2-fac4.cloud.databricks.com`

2. Navigate to **Catalog** → **External Data** → **Connections** → **Create connection**.

3. Select connection type **Salesforce** and fill in:
   - **Connection name**: `ctl-<env>-salesforce` (e.g. `ctl-dev-salesforce`)
   - **Salesforce org**: choose sandbox (`is_sandbox: true`) for dev/stage, production for prod.
   - Complete the OAuth authorization flow when prompted (this is the U2M step).

4. After the connection is created, grant `USE CONNECTION` privilege to the pipeline's service principal:

   ```sql
   GRANT USE CONNECTION ON CONNECTION `ctl-dev-salesforce`
     TO `219242cc-b594-43f4-890c-1ab57a91ccde`;
   ```

   Replace the SP UUID and connection name with the correct values per environment (see `environments/<env>.yml` → `run_as_salesforce_sp`).

5. Verify the connection appears in the workspace and the SP can resolve it before triggering a pipeline run.

---

## Current state (why it's manual) ✋
- Lakeflow Connect requires an OAuth U2M flow for the initial connection creation — there is no supported path to create the connection programmatically without a human performing the browser-based OAuth consent step.
- Once created, the connection persists in the workspace and the pipeline references it by name via `${var.salesforce_connection_name}`.

---

## CI automation — not supported for connection creation ⚠️

Creating a Salesforce UC connection via the Databricks REST API requires a valid OAuth refresh token obtained through the U2M flow. There is no supported way to drive this flow headlessly from CI. The CI deploy workflow **does not** attempt to create or update the connection — it only deploys the pipeline bundle that *references* the connection.

> Previous versions of this doc contained a CI snippet that incorrectly set `refresh_token` to the same value as `consumer_key`. That snippet has been removed. Connection creation remains a one-time manual admin step.

---

## Next steps / recommendations ✨
- For each new environment (stage, prod): a Databricks admin must perform the OAuth U2M flow to create `ctl-<env>-salesforce`, then grant `USE CONNECTION` to the corresponding SP before deploying the pipeline to that environment.
- Token rotation behavior in production should be evaluated before promoting to prod — if the OAuth token expires, the connection will need to be re-authorized through the UI.

