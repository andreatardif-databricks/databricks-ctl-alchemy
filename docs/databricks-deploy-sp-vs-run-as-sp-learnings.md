# Databricks Deploy SP vs Run-As SP: Learnings & Fixes

> **Context**: Alchemy GHA workflow `publish-private-wheels.yml` was failing when uploading Python wheels to Databricks Unity Catalog volumes (`chimeradb.external_libraries`, `alchemerdb.external_libraries`, `salesforcedb.external_libraries`). This doc captures everything we learned debugging and fixing it.

---

## Table of Contents
1. [Background: Two Service Principals, Two Roles](#background)
2. [Issue 1: USE SCHEMA Missing on chimeradb](#issue-1)
3. [Issue 2: salesforcedb Volume Grants Missing](#issue-2)
4. [Issue 3: servicePrincipal.user for run_as Binding](#issue-3)
5. [Architecture Deep Dive: Pattern A vs Pattern B](#architecture)
6. [Terraform Patterns and Gotchas](#terraform)
7. [Verification Playbook](#verification)
8. [Full Fix Summary](#summary)

---

## 1. Background: Two Service Principals, Two Roles

Databricks DAB (Databricks Asset Bundle) deployments involve **two distinct service principals** that serve entirely different purposes. Conflating them is the root cause of most permission confusion.

### Deploy SP (`sp:github-actions`)
- **What it does**: The SP that GHA authenticates as to deploy the bundle (`databricks bundle deploy`)
- **What it needs**: Permissions to create/update jobs, pipelines, and write to UC volumes (if uploading wheels directly)
- **Examples**:
  - `ctl-dev-us-east-1-github-actions` (`b65862f3-146a-4247-80ba-ba2d4f14d5ee`)
  - `ctl-external-contractors-us-east-1-github-actions` (`407850fe-3c66-4a50-9cee-eb87842d4cc1`)

### Run-As SP
- **What it does**: The SP that Databricks **impersonates at runtime** when executing jobs/pipelines (the `run_as` field in the bundle YAML)
- **What it needs**: Data-plane permissions to read/write tables, catalogs, etc.
- **Examples**:
  - `sp:alchemer` (`8810a5a3-5c81-488a-978f-e15bf6cf93b0` in v4c)
  - `sp:hermes`
  - `sp:salesforce`

### The Key Mental Model

```
Deploy SP --> creates/updates pipeline definition in Databricks control plane
                     |
              binds run_as field  --> requires servicePrincipal.user role on the run-as SP
                     |
         Run-As SP --> executes the actual pipeline at runtime
                           |
                     needs data-plane UC permissions (USE_SCHEMA, READ/WRITE_VOLUME, etc.)
```

**The deploy SP and the run-as SP need completely different permission sets.**
A failure _on deploy_ is a deploy SP problem. A failure _at runtime_ is a run-as SP problem.

---

## 2. Issue 1: USE SCHEMA Missing on chimeradb

### Error
```
USE SCHEMA: User does not have USE SCHEMA on Schema
'ctl_external_contractors_v4c_silver.chimeradb'
[INSUFFICIENT_PERMISSIONS]
```

### Why It Occurred
The deploy SP (`sp:github-actions`) was trying to write a wheel file to a UC managed volume path:
```
/Volumes/ctl_external_contractors_v4c_silver/chimeradb/external_libraries/
```

Unity Catalog enforces a **hierarchical permission check**: to access a volume, the SP must have:
1. `USE CATALOG` on `ctl_external_contractors_v4c_silver`
2. `USE SCHEMA` on `ctl_external_contractors_v4c_silver.chimeradb`
3. `READ_VOLUME` + `WRITE_VOLUME` on the volume itself

The catalog-level `USE CATALOG` was already granted. The schema-level `USE SCHEMA` was missing for `chimeradb`.

### Fix (Terraform — v4c unity_catalog.tf)
```hcl
# In the schemas map for ctl_external_contractors_v4c_silver catalog:
schemas = {
  chimeradb = {
    principals = {
      "sp:github-actions" = "use_schema_only"   # ADDED
      # ... other existing principals
    }
  }
  alchemerdb = {
    principals = {
      "sp:github-actions" = "use_schema_only"   # ADDED
    }
  }
  salesforcedb = {
    principals = {
      "sp:github-actions" = "use_schema_only"   # ADDED
    }
  }
}
```

### Learning
> **Unity Catalog is strictly hierarchical.** You cannot skip straight to volume-level grants. Even if the SP has `READ_VOLUME` + `WRITE_VOLUME`, the request will fail at `USE SCHEMA` before ever reaching the volume permission check. Debug by walking up the hierarchy: catalog -> schema -> volume.

---

## 3. Issue 2: salesforcedb Volume Grants Missing

### Error
```
Forbidden: User does not have READ VOLUME on Volume
'ctl_external_contractors_v4c_silver.salesforcedb.external_libraries'
```

### Why It Occurred
When the first fix was applied for `chimeradb` and `alchemerdb`, `salesforcedb` was missed for two reasons:
1. It wasn't obvious from the initial error (the error said `chimeradb`, not all three at once)
2. Schema grants were added, but the volume-level grants for `salesforcedb` weren't included
3. In `ctl-dev`, the `salesforcedb.external_libraries` volume didn't even exist yet

Errors expose themselves one layer at a time — once `chimeradb` was fixed, `salesforcedb` became the next blocker.

### Fix

**v4c** — Added `salesforcedb.external_libraries` to the `volume_permissions` module block:
```hcl
module "volume_permissions" {
  source = "..."
  volumes = {
    chimeradb_external_libraries    = { principals = { "sp:github-actions" = "read_write" } }
    alchemerdb_external_libraries   = { principals = { "sp:github-actions" = "read_write" } }
    salesforcedb_external_libraries = { principals = { "sp:github-actions" = "read_write" } }  # ADDED
  }
}
```

**ctl-dev** — Created the missing volume and granted permissions:
```hcl
module "salesforcedb_external_libraries" {
  source      = "../../modules/databricks/volume"
  name        = "external_libraries"
  catalog     = "ctl_dev_silver"
  schema      = "salesforcedb"
  volume_type = "MANAGED"
  principals = {
    "sp:github-actions"           = "read_write"
    "sp:ctl-dev-us-east-1-hermes" = "read_write"
    # ...
  }
}
```

### Learning
> **Check all target schemas at once.** The GHA workflow uploads to multiple schemas (`chimeradb`, `alchemerdb`, `salesforcedb`). When granting access, audit all of them in a single pass rather than waiting for errors to surface sequentially. Use the Databricks CLI:
```bash
databricks volumes list ctl_external_contractors_v4c_silver.salesforcedb
databricks grants get volume ctl_external_contractors_v4c_silver.salesforcedb.external_libraries
```

---

## 4. Issue 3: servicePrincipal.user for run_as Binding

### Error
```
Cannot bind the service principal provided in 'run_as' field
(ctl-external-contractors-us-east-1-alchemer).
The user executing the deploy (sp:github-actions) must have
'servicePrincipal.user' role on that service principal.
```

### Why It Occurred
This is a **control-plane permission**, not a data-plane permission. When `databricks bundle deploy` writes a pipeline/job definition that includes:
```yaml
run_as:
  service_principal_name: ctl-external-contractors-us-east-1-alchemer
```

Databricks requires the deploying SP to have the `roles/servicePrincipal.user` permission on the target run-as SP. This is enforced by the Databricks account-level IAM system (`access-control-rule-sets`), completely separate from Unity Catalog.

The `run_as_sp_additional_principals` list in our Terraform module existed to solve exactly this, but it only contained group principals (e.g., `data-engineering`, `v4c-developers`) — the deploy SP itself was never added.

### The Terraform Architecture

The `service-principal` module manages `databricks_access_control_rule_set` resources. Each run-as SP gets its own rule set:

```hcl
# In modules/databricks/service-principal/main.tf
resource "databricks_access_control_rule_set" "run_as_sp_permissions" {
  for_each = var.run_as_service_principal_ids    # iterates {hermes, salesforce, alchemer}

  name = "accounts/${var.account_id}/servicePrincipals/${each.value}/ruleSets/default"

  grant_rules {
    role = "roles/servicePrincipal.user"
    principals = concat(
      [var.deploy_sp_principal_id],              # always the static deploy SP
      var.run_as_sp_additional_principals        # <-- was missing github-actions here
    )
  }
}
```

### Fix (v4c main.tf)
```hcl
module "github_actions_sp" {
  source = "../../modules/databricks/service-principal"
  # ...
  run_as_sp_additional_principals = [
    "groups/v4c-developers",
    "groups/data-engineering",
    data.databricks_service_principal.github_actions.acl_principal_id,  # ADDED
  ]
}
```

### Fix (ctl-dev data.tf — new data source needed)
```hcl
data "databricks_service_principal" "github_actions" {
  display_name = "ctl-dev-us-east-1-github-actions"
}
```

### Fix (ctl-dev main.tf)
```hcl
run_as_sp_additional_principals = [
  "groups/data-engineering",
  data.databricks_service_principal.github_actions.acl_principal_id,  # ADDED
]
```

### Does This Cover All Run-As SPs?

Yes. The `for_each` iterates over a merged map of all run-as SPs:
```hcl
run_as_service_principal_application_ids = merge(
  var.hermes_run_as_sp_ids,     # {hermes = "..."}
  var.salesforce_run_as_sp_ids, # {salesforce = "..."}
  var.alchemer_run_as_sp_ids,   # {alchemer = "..."}
)
```
Adding the deploy SP to `run_as_sp_additional_principals` automatically propagates the grant to **all three** run-as SPs via the `for_each`. You do not need to repeat the logic per SP.

### Critical Subtlety: databricks_access_control_rule_set Uses PUT, Not PATCH

This resource **replaces** the entire rule set on apply — it does not append. You **cannot** have two separate `databricks_access_control_rule_set` resources targeting the same SP. All principals must be consolidated into one resource. This is why a single `run_as_sp_additional_principals` variable feeds into a `concat()`:

```hcl
# WRONG: Two resources for same SP -- second silently overwrites the first
resource "databricks_access_control_rule_set" "a" {
  name = "accounts/.../servicePrincipals/123/ruleSets/default"
  grant_rules { principals = ["groupA"] }
}
resource "databricks_access_control_rule_set" "b" {
  name = "accounts/.../servicePrincipals/123/ruleSets/default"  # same!
  grant_rules { principals = ["groupB"] }   # this wins, groupA is lost
}

# CORRECT: Single resource with merged principals
resource "databricks_access_control_rule_set" "combined" {
  name = "accounts/.../servicePrincipals/123/ruleSets/default"
  grant_rules { principals = concat(["groupA"], ["groupB"]) }
}
```

### Learning
> **`servicePrincipal.user` is a control-plane concept, entirely separate from Unity Catalog.** When a deploy fails with a `run_as` binding error, look at `databricks_access_control_rule_set` resources in Terraform — not at UC schema/volume grants. The two permission systems are independent. Debug via:
```bash
databricks access-control-rule-sets get \
  --name "accounts/<ACCOUNT_ID>/servicePrincipals/<SP_NUMERIC_ID>/ruleSets/default"
```

---

## 5. Architecture Deep Dive: Pattern A vs Pattern B

### Pattern A — Deploy SP Writes Directly (Current Implementation)
```
GHA (authenticated as deploy SP)
  |
  v
databricks bundle deploy
  |-- write wheel to /Volumes/.../external_libraries/  <-- deploy SP needs USE_SCHEMA + READ/WRITE_VOLUME
  |-- bind run_as SP on pipeline                        <-- deploy SP needs servicePrincipal.user
```
**Pros**: Simple, no intermediate job  
**Cons**: Deploy SP accumulates both data-plane (UC) AND control-plane (run_as) permissions

### Pattern B — Deploy SP Triggers Job (Future/Cleaner)
```
GHA (authenticated as deploy SP)
  |
  v
trigger pre-deployed upload job
  |
  v
Job runs as run-as SP
  |
  v
run-as SP writes to volume  <-- run-as SP needs USE_SCHEMA + READ/WRITE_VOLUME
```
**Pros**: Deploy SP only needs job-trigger permission; no direct UC data-plane grants needed  
**Cons**: Requires a pre-existing upload job, adds operational complexity

### Decision Guidance
- **Pattern A** is pragmatic for small teams where the deploy SP is tightly controlled  
- **Pattern B** is preferable for least-privilege architectures or multi-tenant workspaces where the deploy SP should not touch data

---

## 6. Terraform Patterns and Gotchas

### acl_principal_id vs application_id
When using `databricks_access_control_rule_set`, principals must be in the format `servicePrincipals/<id>`.

Use `data.databricks_service_principal.<name>.acl_principal_id` (not `.application_id`) — this attribute returns the correctly formatted string:
```hcl
# acl_principal_id returns: "servicePrincipals/12345678"
# application_id returns:   "b65862f3-146a-4247-80ba-ba2d4f14d5ee"  (wrong format)
data "databricks_service_principal" "github_actions" {
  display_name = "ctl-dev-us-east-1-github-actions"
}

# Use this:
data.databricks_service_principal.github_actions.acl_principal_id
```

### Schema Grants vs Volume Grants — Both Required, Always
```hcl
# Step 1: Grant USE SCHEMA
module "schema_grants" {
  schemas = {
    myschema = {
      principals = { "sp:my-deploy-sp" = "use_schema_only" }
    }
  }
}

# Step 2: Grant READ_VOLUME + WRITE_VOLUME (separate resource!)
module "volume_grants" {
  volumes = {
    my_volume = {
      principals = { "sp:my-deploy-sp" = "read_write" }
    }
  }
}
```
These are two separate Terraform module calls. Schema grants don't cascade to volumes.

### for_each on SP Map Pattern
```hcl
# Elegant pattern: define all run-as SPs as a merged map
run_as_service_principal_application_ids = merge(
  { hermes    = var.hermes_sp_id },
  { salesforce = var.salesforce_sp_id },
  { alchemer  = var.alchemer_sp_id },
)

# Module iterates the map, creating one rule_set per SP
resource "databricks_access_control_rule_set" "sp_permissions" {
  for_each = var.run_as_service_principal_ids
  # each.key = "hermes" / "salesforce" / "alchemer"
  # each.value = the SP's numeric ID
  name = "accounts/${var.account_id}/servicePrincipals/${each.value}/ruleSets/default"
  grant_rules {
    role       = "roles/servicePrincipal.user"
    principals = concat([var.deploy_sp], var.additional_principals)
  }
}
```
Adding a new run-as SP to the map automatically creates its rule set with all principals. No code duplication.

---

## 7. Verification Playbook

### Check Unity Catalog Schema Grants
```bash
databricks grants get schema <catalog>.<schema> --profile <workspace-profile>
# Example:
databricks grants get schema ctl_external_contractors_v4c_silver.chimeradb \
  --profile ctl-external-contractors
```

### Check Unity Catalog Volume Grants
```bash
databricks grants get volume <catalog>.<schema>.<volume> --profile <workspace-profile>
# Example:
databricks grants get volume \
  ctl_external_contractors_v4c_silver.chimeradb.external_libraries \
  --profile ctl-external-contractors
```

### List Volumes in a Schema
```bash
databricks volumes list <catalog>.<schema> --profile <workspace-profile>
```

### Check servicePrincipal.user Rule Sets
```bash
# Step 1: Find the SP's numeric Databricks ID
databricks service-principals list \
  --filter "displayName eq 'ctl-external-contractors-us-east-1-alchemer'" \
  --profile ctl-external-contractors | jq '.Resources[].id'

# Step 2: Query the rule set
databricks access-control-rule-sets get \
  --name "accounts/<ACCOUNT_ID>/servicePrincipals/<NUMERIC_ID>/ruleSets/default" \
  --profile ctl-external-contractors
```

### Interpreting Errors
| Error message | Root cause | Where to look |
|---|---|---|
| `User does not have USE SCHEMA` | Missing schema-level grant | `databricks grants get schema` |
| `User does not have READ/WRITE VOLUME` | Missing volume-level grant | `databricks grants get volume` |
| `Cannot bind the service principal provided in 'run_as' field` | Deploy SP missing `servicePrincipal.user` | `databricks access-control-rule-sets get` on the run-as SP |
| `USE CATALOG` errors | Missing catalog-level grant | `databricks grants get catalog` |

---

## 8. Full Fix Summary

### Files Changed

| File | Change |
|---|---|
| `ctl-external-contractors/unity_catalog.tf` | Added `"sp:github-actions" = "use_schema_only"` to chimeradb, alchemerdb, salesforcedb schemas |
| `ctl-external-contractors/unity_catalog.tf` | Added `volume_permissions` module with `read_write` on all 3 `external_libraries` volumes |
| `ctl-dev/unity_catalog.tf` | Added schema grants + created 2 new managed volumes (alchemerdb, salesforcedb) with `read_write` |
| `ctl-external-contractors/main.tf` | Added `github_actions.acl_principal_id` to `run_as_sp_additional_principals` |
| `ctl-dev/data.tf` | Added `databricks_service_principal.github_actions` data source |
| `ctl-dev/main.tf` | Added `github_actions.acl_principal_id` to `run_as_sp_additional_principals` |

### Key Takeaways

1. **Deploy SP and Run-As SP are different identities.** Grant them permissions independently and never assume one implies the other.

2. **Unity Catalog is hierarchical.** `USE CATALOG` → `USE SCHEMA` → `READ/WRITE_VOLUME`. All three levels are required. The error will only tell you the first level that fails — fix it and the next level may surface.

3. **`servicePrincipal.user` lives in account-level IAM, not Unity Catalog.** A `run_as` binding error during deploy means your deploy SP is missing this role on the run-as SP. Look at `databricks_access_control_rule_set` resources in Terraform.

4. **`databricks_access_control_rule_set` is PUT semantics.** One resource per SP. Use `concat()` to merge all principals into a single `grant_rules` block. Never create two resources for the same SP — the second will silently overwrite the first.

5. **The `for_each` pattern scales cleanly.** Adding a new run-as SP to the merged map automatically creates its rule set with all the right principals. No code duplication needed.

6. **Always verify live grants after a Terraform apply.** The Databricks CLI is the ground truth. `terraform plan` showing no changes does not mean the grants exist in the expected form.
