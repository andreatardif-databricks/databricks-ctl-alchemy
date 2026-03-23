# Alchemy Integration Testing Documentation

## 1. Overview
The Alchemy integration test layer bridges the gap between unit tests (fully mocked logic) and UAT (live data quality checks). These tests validate complex behaviors—specifically data transformation integrity and loader sequencing—that are most likely to cause silent or compliance-breaking failures in production.

## 2. Testing Strategy
* **Execution Engine**: Tests utilize **Databricks Connect** as defined in `tests/conftest.py` to run logic against a remote or serverless Databricks compute.
* **Boundaries**: Mocks are applied only to external infrastructure like AWS Secrets Manager and the Private AI REST API.
* **Mandatory Gate**: Successful execution of these tests is a required condition for merging code into the `dev` and `stage` branches.

## 3. Environment Setup & Execution

### 3.1 Local Development
To run integration tests locally, ensure your environment is fully synced with all dependencies, including Databricks Connect.

1.  **Sync Environment**:
    ```powershell
    uv sync
    ```
2.  **Authenticate**: Ensure your `DATABRICKS_CONFIG_PROFILE` or `DATABRICKS_HOST`/`TOKEN` environment variables are set.
3.  **Run Tests**:
    ```powershell
    uv run pytest tests/integration/ -v
    ```

### 3.2 CI/CD Integration (GitHub Actions)
The project includes a dedicated workflow file (`.github/workflows/integration-tests.yml`) that automates these checks.

### Triggers
* **Automatic**: Runs on every `push` targeting the `dev` or `stage` branches.
* **Manual**: Can be triggered via `workflow_dispatch` with an optional `environment` input (defaulting to `ctl-dev`).
* **Shedule**: Nightly scheduled run 6:00 AM UTC
How to Trigger Manually:
1.  **Navigate** to the **Actions** tab in the GitHub repository.
2.  **Select** "Deploy Databricks Bundle to External Contractors/dev" from the list of workflows on the left 
3.  **Click** the **"Run workflow"** dropdown menu on the right.
4.  **Configure Inputs**:
    * **Use workflow from**: Select the branch you want to test (e.g., your feature branch).
    * **Environment**: (Optional) Type `ctl-stage` to run against staging, or leave blank to default to `ctl-dev`.
5.  **Run**: Click the green **"Run workflow"** button.

### Workflow Architecture
1.  **Environment Mapping**: Dynamically selects the Databricks workspace (`ctl-dev` vs `ctl-stage`) based on the branch name.
2.  **Dependency Management**: Uses `astral-sh/setup-uv` to install the environment via `uv sync --group dev`, ensuring `databricks-connect` is available.
3.  **Credential Acquisition**:
    * Assumes an AWS IAM role via OIDC[cite: 83].
    * Retrieves Databricks host and token secrets from **AWS Secrets Manager** based on the target environment.
4.  **Test Execution**:
    * Runs `pytest tests/integration` in serial mode to prevent resource contention.
    * Sets `DATABRICKS_SERVERLESS_COMPUTE_ID: auto` to utilize serverless compute.
5.  **Artifacts**: Uploads a JUnit XML results file, retained for 30 days, to facilitate debugging of failed CI runs.

## 4. Integration Test Cases Summary

| ID | Title | Purpose / Core Assertion |
| :--- | :--- | :--- |
| **INT-1** | **Error Propagation** |  Ensures `TypeCastTransformer` captures invalid data in `error_details` without dropping rows. |
| **INT-2** | **Privacy Pipeline** | Validates that `VRDTransformer` filters rows and `FieldRedactionTransformer` masks PII/PHI correctly. |
| **INT-3** | **Loader Fallbacks** | Confirms `MergeLoader` defaults to `load_ts` for sequencing if `sequence_by` is missing. |
| **INT-4** | **Pipeline Object Construction** | Validates the factory wiring for constructing Bronze and Silver pipeline objects. |
| **INT-5** | **Config Merger Integration** | Ensures merged configurations correctly resolve source paths for data ingestion. |
| **INT-6** | **Quarantine Identification** | Verifies that rows are correctly identified and routed for quarantine based on `error_details`. |
| **INT-7** | **Transformer Chaining** | Validates the execution order of Type Cast, Load Timestamp, and Redaction transformers. |
| **INT-8** | **Multi-Table Isolation** | Ensures YAML configurations for different tables do not contaminate each other. |
| **INT-9** | **User Prefix Isolation** | Confirms that user-specific prefixes are correctly applied in local deployment modes. |

---

## 5. Maintenance
1. Fixtures: Shared integration configs (like PipelineConfig mocks) should be placed in tests/integration/conftest.py to ensure isolation from unit test fixtures.
