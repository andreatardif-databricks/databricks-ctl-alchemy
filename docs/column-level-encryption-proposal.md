# Column-Level Encryption: Bronze to Secure Layer Pipeline

## 1. Introduction

### What We're Building

A pipeline that encrypts sensitive columns (PII, PHI, PCI) when moving data from the **Bronze** layer to a new **Raw Secure** layer. Authorized users can query the data transparently—they see cleartext. Unauthorized users see `***REDACTED***`.

### Why We Need It

| Requirement | How We Solve It |
|-------------|-----------------|
| Encryption at rest | AES-256-GCM encryption during pipeline write |
| Controlled access | Unity Catalog Column Masking with group-based authorization |
| Audit trail | Unity Catalog logs all access automatically |
| Zero friction for analysts | Transparent decryption—no explicit function calls needed |

---

## 2. Architecture Overview

### Data Flow

```
┌─────────────┐     Pipeline (encrypt)    ┌──────────────────┐     Column Mask      ┌────────────┐
│   BRONZE    │ ────────────────────────▶ │   RAW SECURE     │ ──────────────────▶  │   QUERY    │
│  (cleartext)│   secret() function       │   (encrypted)    │   (auto-decrypt)     │ (cleartext)│
└─────────────┘                           └──────────────────┘                      └────────────┘
                                                  │
                                                  ▼
                                          Authorized → cleartext
                                          Unauthorized → REDACTED
```

### Three Core Components

1. **Secret Scope** — Stores the AES-256 encryption key (KMS-backed, never exposed)
2. **Encrypt Transformer** — Pipeline component that encrypts columns using `secret()` SQL function
3. **Column Mask** — Unity Catalog function that auto-decrypts for authorized users

---

## 3. How Encryption Works

### Step 1: The Key is Stored Securely

```
Secret Scope: ctl-encryption-keys
├── Backend: AWS Secrets Manager (not Databricks-managed)
├── Secret: column-encryption-key
├── Key Type: AES-256
└── Access: Only Pipeline Service Principal has MANAGE
```

#### Why AWS Secrets Manager?

| Databricks-Backed | AWS Secrets Manager-Backed |
|-------------------|----------------------------|
| Key in Databricks-managed database | Key in AWS with enterprise controls |
| Limited recovery options | Versioning + soft-delete + multi-region |
| ❌ Key loss = data loss | ✅ Full recovery capabilities |

#### Key Recovery & Backup Strategy

| Safeguard | Protection |
|-----------|------------|
| **AWS SM versioning** | Previous key versions retained; rollback if corrupted |
| **Soft-delete (30-day)** | Recovery window before permanent deletion |
| **Multi-region replication** | Key replicated to DR region |
| **Deletion protection** | Require MFA/approvals to delete |
| **One-time offline backup** | Key exported to secure physical storage at creation |

#### Performance: No Impact

The `secret()` function does **not** call AWS Secrets Manager on every query:

```
┌─────────────────────┐      Sync (on change)     ┌────────────────────┐
│   AWS Secrets       │ ────────────────────────▶ │   Databricks       │
│   Manager           │                           │   Secret Cache     │
└─────────────────────┘                           └─────────┬──────────┘
                                                            │ secret() reads
                                                            │ from cache
                                                            ▼
                                                  ┌────────────────────┐
                                                  │   Spark Query      │
                                                  └────────────────────┘
```

| Concern | Reality |
|---------|---------|
| API call per row? | ❌ No—key resolved once per query |
| API call per query? | ❌ No—Databricks caches internally |
| AWS SM throttling? | ❌ No—no direct SM calls during execution |

#### How Databricks Accesses KMS-Protected Secrets

When `secret()` is called, Databricks uses an **IAM role** to access the secret:

```
┌──────────────┐      ┌─────────────────────┐      ┌───────────────────┐      ┌─────────────┐
│  Spark SQL   │ ──▶  │  Databricks Secret  │ ──▶  │  AWS Secrets      │ ──▶  │  AWS KMS    │
│  secret()    │      │  Service            │      │  Manager          │      │  (decrypt)  │
└──────────────┘      └─────────────────────┘      └───────────────────┘      └─────────────┘
       │                      │                           │                          │
       │ 1. Request secret    │ 2. AssumeRole +           │ 3. KMS Decrypt           │
       │    from scope        │    GetSecretValue         │    (transparent)         │
```

| Step | What Happens |
|------|--------------|
| 1 | Spark calls `secret('scope', 'key')` |
| 2 | Databricks assumes configured **IAM role** |
| 3 | Databricks calls Secrets Manager `GetSecretValue` API |
| 4 | Secrets Manager automatically calls KMS to decrypt |
| 5 | Plaintext secret returned to Databricks (never logged) |

**Required IAM permissions for the role:**
- `secretsmanager:GetSecretValue` on the secret
- `kms:Decrypt` on the KMS key (only if using CMK; default key works automatically)

#### Key Generation and Sync (Terraform-Managed)

The encryption key is generated once and managed via Terraform:

```hcl
# terraform/modules/databricks/secret-scope/main.tf

# 1. Store key in AWS Secrets Manager
resource "aws_secretsmanager_secret" "encryption_key" {
  name = "ctl-encryption-keys/column-encryption-key"
}

resource "aws_secretsmanager_secret_version" "encryption_key" {
  secret_id     = aws_secretsmanager_secret.encryption_key.id
  secret_string = var.encryption_key  # Generated once, passed via CI/CD
}

# 2. Create Databricks secret scope
resource "databricks_secret_scope" "encryption" {
  name = "ctl-encryption-keys"
}

# 3. Sync secret to Databricks scope
resource "databricks_secret" "column_key" {
  scope        = databricks_secret_scope.encryption.name
  key          = "column-encryption-key"
  string_value = aws_secretsmanager_secret_version.encryption_key.secret_string
}
```

**Triggered via**: `terraform apply` (one-time initial setup)

#### How Secret Caching Works

Databricks does **not** use a live link to AWS Secrets Manager. Instead, secrets are copied and cached:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│   SECRET STORAGE LAYERS                                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   AWS Secrets Manager          Databricks Secret          Cluster Memory    │
│   (source of truth)            Scope (encrypted DB)       (runtime cache)   │
│   ┌─────────────────┐          ┌─────────────────┐        ┌──────────────┐  │
│   │ AES key         │ ──copy──▶│ AES key         │ ─load─▶│ AES key      │  │
│   │ (KMS encrypted) │  (sync)  │ (DB encrypted)  │        │ (plaintext)  │  │
│   └─────────────────┘          └─────────────────┘        └──────────────┘  │
│                                                                              │
│   Updated via Terraform        Persistent storage          Per-cluster,     │
│   or CI/CD                     in Databricks               loaded on start  │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

| Layer | Encryption State | Persistence |
|-------|------------------|-------------|
| AWS Secrets Manager | ✅ Encrypted (KMS) | Permanent |
| Databricks Secret Scope | ✅ Encrypted (Databricks DB) | Permanent |
| Cluster Memory Cache | ⚠️ Plaintext | Until cluster terminates |

**Cache behavior:**
- Secret loaded into memory on first `secret()` call or cluster start
- No automatic refresh from Databricks scope during cluster lifetime
- Cluster restart guarantees fresh read from scope
- `secret()` output is **auto-redacted** from logs, notebooks, and query plans

> [!IMPORTANT]
> The key is accessed **only** via the `secret()` SQL function. This ensures the key never materializes in Spark logs, query plans, or driver memory.

### Step 2: The Pipeline Encrypts During Write

When data moves from Bronze to Raw Secure, the `encrypt` transformer encrypts configured columns:

```python
# transformer/encrypt.py
def apply(df: DataFrame, config: TableConfig) -> DataFrame:
    for col in config.encrypt_columns:
        df = df.withColumn(
            col,
            F.expr(f"""
                base64(aes_encrypt(
                    CAST({col} AS STRING), 
                    secret('ctl-encryption-keys', 'column-encryption-key'), 
                    'GCM'
                ))
            """)
        )
    return df
```

**Why `secret()` instead of `dbutils.secrets.get()`?**

| Approach | Security |
|----------|----------|
| ❌ `dbutils.secrets.get()` | Key becomes a Python string → can appear in Spark logs |
| ✅ `secret()` SQL function | Key evaluated at runtime inside Databricks → never exposed |

### Step 3: Encryption Settings

| Setting | Value | Why |
|---------|-------|-----|
| Algorithm | AES-256-GCM | Industry standard authenticated encryption |
| Output | Base64 encoded | Safe to store in STRING columns |
| Deterministic | No | GCM mode prevents pattern analysis attacks |

### Why GCM Mode?

| Mode | Authenticated? | Deterministic? | Use Case |
|------|---------------|----------------|----------|
| **GCM** ✅ | Yes | No | General encryption (our choice) |
| **CBC** | No | With fixed IV | Legacy systems, encrypted JOINs |
| **ECB** | No | Yes | Never use (insecure) |

**GCM provides:**
- **Integrity** — Tampered ciphertext fails decryption (doesn't return garbage)
- **Confidentiality** — Same plaintext → different ciphertext each time
- **Industry standard** — Used in TLS 1.3, AWS encryption, NIST recommended

### GCM Tradeoffs

| Limitation | Impact | Workaround |
|------------|--------|------------|
| Cannot filter on encrypted columns | Must decrypt before WHERE | Use CTE to decrypt first |
| Cannot JOIN on encrypted columns | Must decrypt before JOIN | Use CTE to decrypt first |
| No useful indexes | Full table scan required | Avoid frequent filtered queries on encrypted columns |
| Storage overhead (+16 bytes/value) | ~20-30% for small values | Negligible for most workloads |

**Example workaround for filtering:**
```sql
-- Instead of: SELECT * FROM raw_secure.callers WHERE phone_number = '555-1234'
WITH decrypted AS (
    SELECT *, secure.decrypt_mask(phone_number) AS phone_clear
    FROM raw_secure.callers
)
SELECT * FROM decrypted WHERE phone_clear = '555-1234';
```

> [!WARNING]
> For PII protection (phone, email, SSN), these tradeoffs are acceptable—you typically display these values, not filter or join on them. If encrypted JOINs are required, consider deterministic encryption (CBC + fixed IV) with documented security tradeoffs.

---

## 4. How Decryption Works

### The Column Mask Function

A Unity Catalog function attached to encrypted columns. It runs automatically on every query and checks if the user is authorized:

```sql
CREATE OR REPLACE FUNCTION secure.decrypt_mask(encrypted_value STRING)
RETURNS STRING
COMMENT 'Auto-decrypts for authorized users, returns REDACTED otherwise'
RETURN CASE 
    WHEN is_member('pii-authorized-users') THEN 
        CAST(aes_decrypt(
            unbase64(encrypted_value), 
            secret('ctl-encryption-keys', 'column-encryption-key'), 
            'GCM'
        ) AS STRING)
    ELSE '***REDACTED***'
END;
```

### Attaching the Mask to Columns

```sql
ALTER TABLE raw_secure.callers 
    ALTER COLUMN phone_number SET MASK secure.decrypt_mask;
    
ALTER TABLE raw_secure.callers 
    ALTER COLUMN email SET MASK secure.decrypt_mask;
```

### The User Experience

Analysts query normally—no special syntax required:

```sql
SELECT phone_number, email, name FROM raw_secure.callers;
```

| User Type | phone_number | email | name |
|-----------|--------------|-------|------|
| Authorized (in `pii-authorized-users`) | 555-1234 | alice@example.com | Alice |
| Unauthorized | ***REDACTED*** | ***REDACTED*** | Alice |

---

## 5. Configuration

All encryption settings are driven by `tables.yml`:

```yaml
layer_defaults:
  secure:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: chimeradb
    transformers:
      - load_timestamp
      - encrypt                    # Encryption transformer

tables:
  - table: callers
    secure:
      encrypt_columns: [phone_number, email]   # Columns to encrypt
    bronze: {}
    silver: {}
    
  - table: counselors
    secure:
      encrypt_columns: [ssn, date_of_birth]
    bronze: {}
    silver: {}
```

**To add encryption to a new column**: Add it to `encrypt_columns` in the config. That's it.

---

## 6. Automation: Applying Masks at Scale

Since `tables.yml` already defines which columns need encryption, we automate mask application:

```python
# scripts/apply_masks.py
config = load_yaml('tables.yml')

for table in config['tables']:
    for col in table.get('secure', {}).get('encrypt_columns', []):
        spark.sql(f"""
            ALTER TABLE raw_secure.{table['table']} 
            ALTER COLUMN {col} SET MASK secure.decrypt_mask
        """)
```

This script runs in CI/CD after table creation. It's **idempotent**—safe to run repeatedly.

---

## 7. Access Control Model

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              Who Can Access What                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ENCRYPTION KEY                  DECRYPTED DATA                              │
│  ──────────────                  ──────────────                              │
│  Pipeline SP only                Members of 'pii-authorized-users' only      │
│  (via secret scope MANAGE)       (via is_member() check in mask)             │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │ KEY INSIGHT: No one ever sees the encryption key directly.           │    │
│  │ The key is only accessed inside the secret() function at runtime.    │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 8. Implementation Plan

### PR 1: Infrastructure & Key Management

| Task | Deliverable |
|------|-------------|
| Create KMS-backed secret scope | `ctl-encryption-keys` via Terraform |
| Generate AES-256 key | Store in AWS Secrets Manager, reference in scope |
| Grant permissions | Pipeline SP gets MANAGE via Terraform |


### PR 2: Encrypt Transformer

| Task | Deliverable |
|------|-------------|
| Create `transformer/encrypt.py` | Core encryption logic using `secret()` |
| Add unit tests | Mock secret scope, verify encryption output |
| Add integration test | End-to-end test with sample table |

### PR 3: Secure Layer Configuration

| Task | Deliverable |
|------|-------------|
| Add `secure` layer to `layer_defaults` | Pipeline framework config |
| Define `encrypt_columns` per table | `tables.yml` updates |
| Create `raw_secure` schema | Terraform or DDL |

### PR 4: Column Masking & Automation

| Task | Deliverable |
|------|-------------|
| Create `decrypt_mask` function | SQL script deployed via CI/CD |
| Create `apply_masks.py` | Reads config, applies masks to all columns |
| Integrate into CI/CD | Run after each deployment |
| Create `pii-authorized-users` group | Terraform |

### PR 5: Testing & Validation

| Task | Deliverable |
|------|-------------|
| Run pipeline: Bronze → Secure | Verified in dev environment |
| Test authorized access | User in group sees cleartext |
| Test unauthorized access | User outside group sees REDACTED |
| Measure performance | Benchmark encryption overhead |

---

## Appendix: Verification Queries

```sql
-- 1. Confirm data is encrypted at rest (run as unauthorized user)
SELECT phone_number FROM raw_secure.callers LIMIT 5;
-- Expected: ***REDACTED***

-- 2. Confirm authorized users see cleartext
SELECT phone_number FROM raw_secure.callers LIMIT 5;
-- Expected: 555-1234 (actual phone number)

-- 3. Check your group membership
SELECT is_member('pii-authorized-users');
-- Returns: true or false

-- 4. Test mask function directly
SELECT secure.decrypt_mask(
    base64(aes_encrypt('test-value', secret('ctl-encryption-keys', 'column-encryption-key'), 'GCM'))
);
-- Authorized: 'test-value'
-- Unauthorized: '***REDACTED***'
```
