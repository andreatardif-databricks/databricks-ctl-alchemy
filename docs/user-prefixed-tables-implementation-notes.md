# User-Prefixed Tables for Local Development - Implementation Approaches

## Overview
This document describes the various approaches explored to automatically detect and prefix table names with the developer's username for isolated local development deployments.

## Requirements
- Enable multiple developers to work in the same Databricks workspace without table name conflicts
- Automatic detection of the current user without manual configuration per developer
- Clean table naming: `username_tablename` (e.g., `surya_callers`, `raj_counselors`)
- No manual configuration burden for each developer

## Approaches Explored

All approaches were evaluated specifically for **local development deployments** where developers deploy to their own `_local` DAB targets.

### Approach 1: Direct DAB Username Variable
**Attempted**: Use DAB's built-in user context directly
**How**: Try to access DAB username variables like `dab.user`, `workspace.current_user`, or similar as environment variables for the local development process
**Implementation Attempts**:
- Check for `DAB_USER` environment variable
- Try to read `.databricks` config directory for current user
- Look for Databricks CLI cached credentials to identify the user

**Result**: ❌ FAILED
**Why**: 
- DAB does not expose the authenticated user as a standard environment variable during local development
- While `.databricks` config exists on developer machines, reading it programmatically is unreliable
- Different developers may have different credential storage patterns
- No guaranteed way to consistently extract just the username from CLI config files

### Approach 2: Git Configuration
**Attempted**: Read developer identity from local Git configuration
**How**: Use local git repository metadata to identify the developer
**Implementation**: 
```python
import subprocess
result = subprocess.run(['git', 'config', 'user.name'], capture_output=True)
developer_name = result.stdout.decode().strip()
```

**Result**: ❌ FAILED
**Why**: 
- Not all developers configure `git user.name` on their machines (many rely on global Git config)
- Git configuration is optional and inconsistent across developers
- Value in `git config user.name` is arbitrary text that developers set themselves (e.g., "Surya", "surya.test", "surya@v4c.ai") - no guarantee of format
- Even if someone has a git config, it might be outdated or incorrect
- The approach is fragile and environment-dependent - different developers would have different setups
- Feels like a workaround rather than a proper solution

### Approach 3: Environment Variables
**Attempted**: Use developer machine environment variables to identify the user
**How**: Check for environment variables that might contain the developer's username or email
**Implementation**:
```python
import os
user = os.environ.get('USERNAME') or os.environ.get('USER') or os.environ.get('DATABRICKS_USER')
```

**Result**: ❌ FAILED
**Why**: 
- `USERNAME` / `USER` environment variables contain the OS machine username (e.g., "ctldev", "localdev") - not the actual developer's Databricks identity
- Databricks-specific environment variables don't exist by default; developers would need to manually set them
- Would require explicit setup instructions for each developer: "Set your DATABRICKS_USER environment variable to your email"
- Defeats the purpose of automatic detection - adds configuration burden
- Not reliable across different machine types and operating systems

### Approach 4: Databricks SDK WorkspaceClient
**Attempted**: Use the Databricks Python SDK within the pipeline to detect the current user
**How**: Call the WorkspaceClient API to get user identity during pipeline execution
**Code**: 
```python
from databricks.sdk import WorkspaceClient
ws = WorkspaceClient()
current_user = ws.current_user.me()
developer_email = current_user.user_name
```

**Result**: ❌ FAILED (in DLT context)
**Why**: 
- While the SDK works in the local development environment, it **fails during DLT pipeline execution**
- DLT pipelines run under a service principal with `run_as` permissions (for security and audit trail)
- When the SDK is called from within the DLT pipeline, it returns the **service principal identity**, not the original developer who deployed the pipeline
- The developer's identity is masked by the service principal takeover at runtime
- There is no mechanism in the DLT execution context to retrieve the original deployer's identity
- This approach only works outside the DLT pipeline, not within it where we need the table prefixing logic

### Approach 5: Email-Based DAB Variable (Current Working Solution) ✅
**Attempted**: Use `workspace.current_user.userName` from DAB
**Implementation**:
```yaml
# In _local environment files only
variables:
  user_prefix: ${workspace.current_user.userName}
```

**How it works**:
1. DAB evaluates `${workspace.current_user.userName}` at **deployment time** (before service principal takeover)
2. This captures the actual Databricks user email (e.g., `surya@v4c.ai`)
3. Email is passed to pipeline as Spark configuration: `spark.conf.get("user_prefix", None)`
4. Pipeline code extracts firstname from email:
   - Strip domain: `surya@v4c.ai` → `surya`
   - Extract before dot/underscore: `surya.test` → `surya`
5. Prefix applied to table names: `surya_callers`

**Result**: ✅ SUCCESS

**Advantages**:
- Works reliably across all deployments
- Automatic per-developer without manual setup
- Captures user at deployment time (before SP masking)
- DAB native variable - no external dependencies
- Email format is guaranteed in Databricks

**Limitations**:
- Only works for _local environment files (requires manual setup of _local target)
- Schema names remain unprefixed (limitation of DLT pipeline schema being set at resource definition time)
- Requires developers to use the `_local` deployment target

## Final Solution Architecture

```
DAB Deployment (dev_local, external_contractors_v4c_local)
    ↓
workspace.current_user.userName = "surya@v4c.ai" (captured at deploy time)
    ↓
spark.conf.set("user_prefix", "surya@v4c.ai")
    ↓
pipeline_entry.py extracts firstname: "surya"
    ↓
Table names prefixed: "surya_callers", "surya_counselors"
```

## Non-Local Deployments
In dev, stg, prod, and external_contractors_v4c environments:
- `user_prefix` defaults to empty string `""` (from `databricks.yml`)
- No table prefixing occurs
- Standard table names are used: `callers`, `counselors`

## Key Decision Points

1. **Why not schema names too?** - DLT pipeline schema is set at resource definition time in the DAB YAML. It cannot be dynamically modified from pipeline code. Table names are created within the pipeline code, so they can be dynamically prefixed.

2. **Why not a configuration file per developer?** - Would add manual maintenance burden and defeats the purpose of automatic detection.

3. **Why workspace.current_user.userName instead of other DAB variables?** - It's the only reliable variable that captures the actual Databricks user identity at deployment time before service principal takeover occurs.

4. **Why extract firstname from email?** - Provides clean, readable table names. Full email addresses are too long and contain invalid characters (@, .) for table names.

## Testing
Test cases verify:
- Table name prefixing with user_prefix
- Firstname extraction from dotted email format (surname.firstname@domain)
- No prefixing when user_prefix is empty (non-local deployments)
