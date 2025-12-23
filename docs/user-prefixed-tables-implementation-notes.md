# User-Prefixed Tables for Local Development - Design & Implementation

## Overview

This document explains the design decisions, alternative approaches explored, and limitations encountered while implementing user-prefixed table names for isolated local development in Databricks DLT pipelines using Databricks Asset Bundles (DAB).

## Deployment Strategy: Local vs. Higher Environments

**⚠️ Important Design Principle**: This solution is **optimized exclusively for local development deployments**. Higher environments (dev, stg, prod) follow standard design patterns with shared, unprefixed table names.

### Local Deployments (Optimized for Developer Isolation)
- Developers deploy to `_local` targets that append their workspace username to table names
- Each developer gets an isolated namespace within shared bronze/silver schemas
- No risk of table name collisions between developers
- Automatic detection - no manual configuration required
- Supports parallel development by multiple team members in the same workspace

### Higher Environments (Standard Design Patterns)
- Shared, unprefixed table names across all environments
- Standard Databricks resource naming and governance
- Consistent with enterprise data platform practices
- Supports standard CI/CD and production workflows
- No per-developer isolation (not needed in shared team environments)

## Problem Statement

Multiple developers need to work in the same Databricks workspace without table name conflicts. We needed:
- Automatic user detection without manual per-developer configuration (for **local deployments only**)
- Clean, readable table names with developer identification (for **local deployments only**)
- Isolated namespace for each developer in shared bronze/silver schemas (for **local deployments only**)
- Standard enterprise patterns for shared environments (dev, stg, prod)

## Final Solution: `workspace.current_user.userName`

### How It Works
1. DAB evaluates `${workspace.current_user.userName}` at **deployment time** before service principal takeover
2. This captures the deploying user's email (e.g., `surya@v4c.ai`) **for `_local` targets only**
3. Email is passed to DLT pipeline via Spark configuration
4. Pipeline extracts firstname (part before `@` and any `.` or `_`) for clean table names
5. Tables are created with user prefix: `surya_callers`, `surya_counselors`

### Configuration
**In `databricks.yml`:**
```yaml
variables:
  user_prefix:
    description: "User prefix for table names"
    default: ""
```

**In local environment files (`dev_local.yml`, `external_contractors_v4c_local.yml`):**
```yaml
variables:
  user_prefix: ${workspace.current_user.userName}
```

**In non-local files (dev, stg, prod, external_contractors_v4c):**
```yaml
variables:
  user_prefix: ""  # Empty string = no prefixing (standard pattern)
```

### Code Implementation
In `pipeline_entry.py`:
```python
user_prefix = spark.conf.get("user_prefix", None)
if user_prefix and "@" in user_prefix:
    user_prefix = user_prefix.split("@")[0]  # Extract "surya" from "surya@v4c.ai"

if user_prefix:
    firstname = user_prefix.split(".")[0].split("_")[0]  # Extract "surya" from "surya.test"
    table_name = f"{firstname}_{table_name}"  # DLT table name gets prefixed
```

### Important: Prefixing Applies to DLT Tables Only, Not to S3 Raw Data locations

**⚠️ Critical Distinction**: User prefixing applies **exclusively to DLT table names**, not to S3 Raw Data locations:

| Layer | Source Location | DLT Table Name | Notes |
|-------|-----------------|----------------|-------|
| **Bronze** | `s3://redpanda-ingest-raw/public/callers` | `surya_callers` | S3 path uses original name; DLT table gets prefixed |
| **Silver** | `ctl_external_contractors_v4c_bronze.chimeradb.surya_callers` | `surya_callers` | Reads prefixed bronze table; creates prefixed silver table |

**Why this distinction matters**:
1. **S3 locations for raw data are fixed, DLT tables are dynamic**: All developer pipelines read raw data from fixed S3 locations organized by original table names (e.g., `callers`, `counselors`). DLT tables, however, are created at runtime by the pipeline framework and can be dynamically prefixed based on `user_prefix`.
3. **Bronze layer behavior**: Reads from unprefixed and original S3 locations, but creates prefixed DLT tables (e.g., `surya_callers`).
4. **Silver layer behavior**: Reads from prefixed bronze DLT tables and creates prefixed silver DLT tables.

**Example Flow**:
```
S3: s3://redpanda-ingest-raw/public/callers (unprefixed)
  ↓ (read as unprefixed source)
Bronze DLT: surya_callers (prefixed table created in Databricks)
  ↓ (read as prefixed source table)
Silver DLT: surya_callers (prefixed table created in Databricks)
```

**Result**: ✅ Reliable, automatic, no manual configuration required for local deployments

---

## Approaches Explored & Why They Failed

### 1. Direct DAB Username Variable
**Approach**: Use DAB's built-in user context directly
**Attempted**: Look for `dab.user`, `dab.username`, or similar variables
**Result**: ❌ **FAILED**

**Why**:
- DAB does not expose the authenticated user as a direct variable in YAML configuration
- While DAB knows who is deploying (for audit trails), it doesn't provide this as an injectable variable at the root level
- User context is only available through specific workspace variables like `workspace.current_user.userName`

---

### 2. Databricks Auth Profile (`.databrickscfg`)
**Approach**: Read the developer's Databricks credentials from their local `.databrickscfg` file
**Attempted**: Parse `~/.databrickscfg` to extract the configured username/profile
**Result**: ❌ **FAILED**

**Why**:
- **Not portable**: Different developers store credentials differently (some in `~/.databrickscfg`, others use OAuth tokens, some use environment variables)
- **Profile naming conflicts**: Many developers name their profiles `ctl-dev`, losing uniqueness. Reading the profile name doesn't give us unique developer identity
- **Fragile**: File location and format vary by OS and Databricks SDK version
- **Security risk**: Parsing credential files is not a clean approach
- **Not shared with DAB**: DAB doesn't expose the profile name as a variable for pipeline code to use

---

### 3. Workspace Client API (Databricks SDK)
**Approach**: Use the Databricks Python SDK to query the current user at runtime
**Code**:
```python
from databricks.sdk import WorkspaceClient
ws = WorkspaceClient()
current_user = ws.current_user.me()
developer_email = current_user.user_name
```

**Result**: ❌ **FAILED (in DLT context)**

**Why**:
- **Works outside DLT, fails inside**: The SDK works fine in regular Python jobs, but fails in DLT pipeline execution
- **Service Principal masking**: DLT pipelines run under a service principal with `run_as` permissions (for security and audit trails)
- **Identity loss**: When running under a service principal, `WorkspaceClient().current_user.me()` returns the **service principal's identity**, not the original developer who triggered the deployment
- **No way to recover original user**: There's no API in DLT execution context to retrieve the original deployer's identity

---

### 4. Git Configuration (`.git/config`)
**Approach**: Extract the developer's username from local Git repository configuration
**Attempted**: Read `git config user.name` or parse `.git/config` file
**Result**: ❌ **FAILED**

**Why**:
- **Optional and inconsistent**: Git user configuration is entirely optional. Many developers rely on global Git config or don't set it up at all
- **Arbitrary values**: `git config user.name` contains whatever developers type (e.g., "Surya", "surya.test", "SURYA", "surya@v4c.ai") - no guaranteed format
- **Not available in Databricks**: Files on the developer's machine aren't accessible from the Databricks cluster
- **Fragile and hacky**: Reading `.git` files feels like a workaround, not a proper solution
- **Not shareable with DAB**: Git config exists on developer machines but can't be injected into DAB at deployment time

---

### 5. `workspace.current_user.shortName`
**Approach**: Use the `shortName` variable from Databricks workspace context
**Attempted**: DAB variable `${workspace.current_user.shortName}`
**Result**: ❌ **FAILED (likely version issue)**

**Why**:
- **Unavailable or wrong format**: While documented in Databricks, `shortName` either wasn't available in our DAB version or returned unexpected values
- **Inconsistent**: This field may not be consistently populated across all Databricks environments or user types
- **Debugging showed it wasn't working**: Testing revealed this variable wasn't available in our workspace context
- **Fallback to userName**: Switched to `workspace.current_user.userName` which worked reliably

---

## Why Schema Prefixing Didn't Work

**Initial goal**: Prefix both table names AND schema names (e.g., `surya_bronze`, `surya_silver`)

**Result**: ❌ **Schema prefixing not implemented**

**Why**:
- **Schemas defined in YAML, not code**: DLT pipeline schemas are specified in the resource definition (`bronze_pipeline.yml`, `silver_pipeline.yml`) at DAB YAML level
- **No runtime schema modification**: Schema names are immutable once the pipeline is created. There's no way to dynamically change them from pipeline code
- **DAB doesn't support string manipulation in YAML**: Can't use `${var.user_prefix}_bronze` in YAML because DAB variables are simple substitutions, not computed values
- **Computed variables not supported**: DAB doesn't allow complex logic or string operations in variable definitions
- **Workaround not viable**: The only workaround (creating separate pipeline resources per user) would create maintenance burden and isn't practical

**Solution adopted**: Prefix only table names (which are created at runtime in pipeline code). Schemas remain shared (`bronze`, `silver`), providing isolation through table names alone.

---

## Decision Matrix

| Approach | Pro | Con | Result |
|----------|-----|-----|--------|
| DAB Username | Native to DAB | Not exposed as variable | ❌ |
| `.databrickscfg` | Exists on machine | Fragile, not unique, hacky | ❌ |
| WorkspaceClient SDK | Proper API | Returns SP identity in DLT | ❌ |
| Git Config | Exists locally | Optional, arbitrary, unreliable | ❌ |
| `shortName` | Documented | Not available/wrong format | ❌ |
| **`userName`** | **Works reliably** | **Requires `_local` target setup** | **✅** |

---

## Architecture Diagram

```
Developer Deploys (dev_local target)
          ↓
DAB Evaluates ${workspace.current_user.userName}
          ↓
Captures "surya@v4c.ai" at deployment time
          ↓
Passed via Spark config to DLT pipeline
          ↓
pipeline_entry.py extracts "surya"
          ↓
Tables created: "surya_callers", "surya_counselors"
          ↓
Each developer has isolated tables in shared schema
```

---

## Limitations & Trade-offs

1. **Requires `_local` target**: Developers must explicitly deploy to `dev_local` or `external_contractors_v4c_local` to get prefixed tables. Deploying to non-local targets uses standard table names. This is by design.

2. **Shared schema namespace**: Schemas themselves are not prefixed—only table names. All developers share `bronze` and `silver` schemas. This is by design (immutable schema definitions), but means schema-level isolation isn't possible.

3. **Email-based naming**: Table prefixes are derived from Databricks email addresses, not custom usernames. This provides consistency (everyone has a Databricks email) but may not match team naming conventions.

4. **Manual firstname extraction**: The code extracts the part before the first `.` or `_` in the email local part. This assumes naming convention like `firstname.lastname@company.com` or `firstname_lastname@company.com`. Non-standard email formats might produce unexpected prefixes.

5. **Higher environments unchanged**: dev, stg, prod, and external_contractors_v4c environments use standard table names. This is intentional and follows enterprise data platform patterns.

---

## Future Enhancements

1. **DAB Enhancement Request**: If Databricks adds user context variables, could simplify further
2. **Schema prefixing**: If DAB adds computed variables or runtime schema modification, schema prefixing could be added
3. **UI for target selection**: Auto-detect local deployments and suggest `_local` targets
4. **Naming conventions**: Could support additional email formats by making firstname extraction configurable

---

## Testing

Test cases verify:
- Table name prefixing with user_prefix
- Firstname extraction from email formats (e.g., `surya.test@v4c.ai` → `surya`)
- No prefixing when user_prefix is empty (non-local deployments)
- Empty string handling (falsy value in Python)

---

## Conclusion

After exploring 5+ alternative approaches with their inherent limitations, `workspace.current_user.userName` emerged as the only reliable solution that:
- ✅ Works consistently for **local development deployments**
- ✅ Requires no manual per-developer configuration
- ✅ Captures user identity at deployment time (before SP masking)
- ✅ Uses native DAB functionality
- ✅ Integrates cleanly with existing pipeline code
- ✅ **Preserves standard design patterns in higher environments** (dev, stg, prod)

This approach optimizes the developer experience for local work while maintaining enterprise standards in shared team environments.
