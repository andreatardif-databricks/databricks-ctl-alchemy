# Field-Level Encryption

## Problem Statement

Chimera stores PII (phone numbers, OAuth tokens, form submissions) using envelope encryption with per-affiliate AWS KMS keys. As we ingest this data into Alchemy via CDC, we need to:

1. **Decrypt** Chimera's envelope-encrypted fields using cross-account KMS access
2. **Re-encrypt** with Alchemy-owned keys so downstream layers are self-contained — no cross-account calls at query time
3. **Scale** this pattern to 30+ data sources without per-source infrastructure churn
4. **Rotate keys** with zero downtime and no backfill jobs
5. **Keep it simple** — the fewer moving parts, the fewer things break

---

## Table of Contents

1. [End-to-End Flow](#1-end-to-end-flow)
2. [Chimera Key Rotation & In-Flight Records](#2-chimera-key-rotation--in-flight-records)
3. [Alchemy's Encryption Standard](#3-alchemys-encryption-standard)
4. [Alchemy Key Rotation](#4-alchemy-key-rotation)
5. [Key Access: Service Credentials + ABAC](#5-key-access-service-credentials--abac)
6. [Implementation](#6-implementation)
7. [Reusable Pattern for Future Sources](#7-reusable-pattern-for-future-sources)
- [Appendix A: Pipeline Configuration](#appendix-a-pipeline-configuration)
- [Appendix B: IAM Policies](#appendix-b-iam-policies)
- [Appendix C: GCM Auth Tag Position](#appendix-c-gcm-auth-tag-position)
- [Appendix D: Test Coverage](#appendix-d-test-coverage)

---

## 1. End-to-End Flow

Data arrives from Chimera already encrypted. Alchemy never sees plaintext at rest in Bronze.

```
  Chimera RDS              Raw                   Bronze                    Silver
 ┌────────────┐     ┌──────────────┐     ┌───────────────────┐     ┌──────────────────┐
 │  envelope-  │ CDC │  encrypted   │     │  re-encrypted     │     │  decrypted +     │
 │  encrypted  │────▶│  blobs pass  │────▶│  with Alchemy's   │────▶│  anonymized for  │
 │  fields     │     │  through     │     │  own AES-256-GCM  │     │  analyst access   │
 │             │     │  as-is       │     │  key               │     │                  │
 └────────────┘     └──────────────┘     └───────────────────┘     └──────────────────┘
                     (no key needed)      (decryption → encryption   Silver job decrypts
                                           transformer chain)        with Alchemy key,
                                                                     applies anonymization
```

**Step by step:**

1. **Raw** — CDC lands Chimera data unchanged. Encrypted fields are opaque blobs. No keys involved.
2. **Bronze** — Two chained transformers run in sequence: the `decryption` transformer (with `chimera_envelope` strategy) decrypts each field using Chimera's KMS key, then the `encryption` transformer immediately re-encrypts with Alchemy's own AES-256-GCM key. Plaintext exists only in memory between the two transformers within a single Spark stage — it never touches disk.
3. **Silver** — The Bronze-to-Silver job decrypts with Alchemy's key and applies anonymization/masking rules. Analysts and consumers read from Silver.

**Why re-encrypt instead of keeping Chimera's format?**

| Alternative | Problem |
|-------------|---------|
| Keep Chimera envelopes through to Silver | Every downstream job would need cross-account KMS calls. Doesn't scale. |
| Decrypt to plaintext in Bronze | PII in cleartext at rest. Fails compliance. |
| **Decrypt → re-encrypt with our key** | Self-contained. One key we own. No cross-account dependency beyond Bronze ingestion. |

---

## 2. Chimera Key Rotation & In-Flight Records

**Short answer: we don't need to do anything.**

Chimera uses AWS KMS envelope encryption. Each encrypted record carries its own encrypted DEK (data encryption key). The encrypted DEK itself contains metadata that tells KMS which key version was used to encrypt it. When we call `kms:Decrypt`, KMS auto-resolves the correct key version.

```
Record encrypted with Key v1  ──▶  kms:Decrypt  ──▶  KMS uses v1 automatically  ──▶  plaintext
Record encrypted with Key v2  ──▶  kms:Decrypt  ──▶  KMS uses v2 automatically  ──▶  plaintext
Record encrypted with Key v3  ──▶  kms:Decrypt  ──▶  KMS uses v3 automatically  ──▶  plaintext
```

**What about in-flight records during rotation?**

| Scenario | What Happens |
|----------|-------------|
| Old record arrives, key was rotated | Works. KMS resolves old version from encrypted DEK metadata. |
| New record arrives, encrypted with new key | Works. KMS resolves new version. No config change needed. |
| Record arrives, key was **deleted** | `AccessDeniedException`. We alert and investigate. But Chimera's data retention (90 days for forms) means data ages out before keys are deleted. |
| Pipeline re-runs after rotation | Works. `kms:Decrypt` is stateless — same encrypted DEK always resolves to the same plaintext DEK. Idempotent. |

**The DEK cache (LRU, 5-min TTL) handles this gracefully:**
- Old DEKs expire naturally after 5 minutes
- New DEKs get new cache entries (different encrypted DEK bytes → different cache key)
- No cache invalidation needed during rotation

**Bottom line:** Chimera team handles rotation on their side. We just call `kms:Decrypt` and it works.

---

## 3. Alchemy's Encryption Standard

### Algorithm: AES-256-GCM

Same algorithm Chimera uses, for consistency across the platform.

| Setting | Value | Why |
|---------|-------|-----|
| Algorithm | AES-256-GCM | Authenticated encryption. Same as Chimera. NIST recommended. Used in TLS 1.3. |
| Key size | 256 bits | Standard. Matches Chimera. |
| IV/Nonce | 12 bytes, random per value | Standard GCM nonce size. Unique per encryption. |
| Output format | `v{n}:base64(iv \|\| ciphertext \|\| tag)` | Version prefix for key resolution + standard GCM layout. |
| Key storage | AWS Secrets Manager | Versioned, soft-delete, multi-region replication. |

### Why GCM?

- **Authenticated** — tampered ciphertext fails decryption (returns error, not garbage)
- **Non-deterministic** — same plaintext → different ciphertext each time (prevents pattern analysis)
- **Consistent** — same algorithm across Chimera and Alchemy, same team knowledge
- **Databricks-native** — `aes_encrypt()` / `aes_decrypt()` support GCM out of the box, used by the Silver decryption job

### Tradeoffs

| Limitation | Impact | Workaround |
|------------|--------|------------|
| Can't filter on encrypted Bronze columns | `WHERE phone = 'x'` won't work on Bronze | Query Silver instead (decrypted + anonymized) |
| Can't JOIN on encrypted Bronze columns | Same — encrypted values differ each time | Query Silver instead |
| Storage overhead (~20-30% for small values) | Negligible for most workloads | N/A |

For PII (phone, email, submission JSON), these tradeoffs are acceptable. Analysts query Silver, not Bronze.

---

## 4. Alchemy Key Rotation

Same approach as Chimera: new rows get the new key, old rows keep the old key. No backfill needed.

All key versions are long-lived in AWS Secrets Manager. The key version prefix on each encrypted blob (`v1:`, `v2:`, ...) tells the Silver decryption job which key to use.

### Procedure

```
Step 1: Generate              Step 2: Update Pipeline         Step 3: Done
┌─────────────────────┐      ┌─────────────────────┐        ┌─────────────────────┐
│ Generate new key    │      │ Update pipeline to   │        │ Old rows: decrypted │
│ Store as new version│─────▶│ encrypt with new key │───────▶│ with old key (v1)   │
│ in Secrets Manager  │      │ (new blob prefix:    │        │                     │
│                     │      │  v2:base64(...))     │        │ New rows: decrypted │
└─────────────────────┘      └─────────────────────┘        │ with new key (v2)   │
                                                             │                     │
                                                             │ Silver resolves key │
                                                             │ version from prefix │
                                                             └─────────────────────┘
```

**Step by step:**

1. **Generate new key** — store as new version in AWS Secrets Manager, tagged `alchemy:purpose=field-encryption`
2. **Update pipeline config** — change `encryption_key_version` to `v2` and `encryption_key_secret_arn` to the new secret ARN. Pipeline restart picks up the new key.
3. **That's it.** Silver already has access to all key versions and resolves from the prefix.

### Key Version Prefix

Each re-encrypted blob is prefixed with its key version:

```
v1:base64(iv || ciphertext || tag)    ← encrypted with key version 1
v2:base64(iv || ciphertext || tag)    ← encrypted with key version 2
```

### Why No Backfill?

| Concern | Answer |
|---------|--------|
| Old rows encrypted with old key? | Old key stays in Secrets Manager. Silver resolves it from prefix. |
| Key accumulation over years? | Rotation is annual. 5 keys after 5 years is trivial to manage. |
| What if old key is compromised? | That's an **incident response** procedure (emergency re-encrypt), not routine rotation. |

### Compromised Key — Incident Response

If a key is compromised, you **do** need to re-encrypt existing rows:

1. **Generate new key** immediately
2. **Run emergency re-encrypt job** — reads Bronze rows with the compromised key version prefix, decrypts with old key, re-encrypts with new key
3. **Revoke compromised key** — hard-delete from Secrets Manager
4. **Audit** — query Bronze for any rows still carrying the compromised version prefix (`WHERE blob LIKE 'v1:%'`)

---

## 5. Key Access: Service Credentials + ABAC

We use **Unity Catalog Service Credentials** (IAM role assumption) exclusively. No Databricks secret scopes needed. Both layers use **ABAC (Attribute-Based Access Control)** to authorize key access via resource tags.

| Access Path | What | Used By | ABAC Tag | How |
|-------------|------|---------|----------|-----|
| `chimera-kms-access` service credential | Decrypt Chimera's DEKs | Bronze `decryption` transformer | `chimera:purpose=field-encryption` | Cross-account IAM role → `kms:Decrypt` |
| `alchemy-encryption` service credential | Fetch Alchemy's AES key(s) | Bronze `encryption` transformer, Silver job | `alchemy:purpose=field-encryption` | Same-account IAM role → `secretsmanager:GetSecretValue` |

### Secrets Manager Layout

One secret per key version, all tagged with `alchemy:purpose=field-encryption`:

```
ctl-encryption-keys/
├── column-key-v1    ← original key       (tag: alchemy:purpose=field-encryption)
├── column-key-v2    ← after first rotation (tag: alchemy:purpose=field-encryption)
└── column-key-v3    ← after second rotation (tag: alchemy:purpose=field-encryption)
```

- **Bronze** reads a single key (the current version, from `encryption_key_secret_arn` + `encryption_key_version` in pipeline config).
- **Silver** reads whichever key version the row's prefix indicates.
- **New key versions** are accessible the moment they're created and tagged — no IAM policy update needed.

---

## 6. Implementation

The implementation uses two **separate, chained transformers** rather than a single combined transformer. This is simpler — both transformers reuse existing patterns in the codebase, and the framework's `TransformerPipeline` handles chaining automatically.

### Architecture

```
DecryptStrategy (ABC)                       Transformer Factory
├── AES256CBCDecryptStrategy   ← Wakanda    ├── "decryption"  → DecryptionTransformer
├── ChimeraEnvelopeDecryptStrategy ← NEW    ├── "encryption"  → EncryptionTransformer  ← NEW
└── (future sources)                        └── (other transformers...)
```

### ChimeraEnvelopeDecryptStrategy

**File:** `src/utils/decrypt_strategy.py`

Extends the existing `DecryptStrategy` ABC. Handles Chimera's JSON envelope format:

```json
{"version":1, "encrypted_dek":"<b64>", "iv":"<b64, 12B>", "ciphertext":"<b64, GCM sealed>", "algorithm":"AES-256-GCM"}
```

Key behaviors:
- **Envelope parsing** — extracts encrypted DEK, IV, and ciphertext from JSON
- **KMS decrypt** — calls `kms:Decrypt` to unwrap the DEK (cross-account via service credential)
- **DEK cache** — LRU cache with 5-minute TTL (max 100 entries). Cache key = `sha256(encrypted_dek)`. Avoids a KMS call per row.
- **GCM decrypt** — splits Chimera's sealed ciphertext into `ct[:-16]` and `tag[-16:]` (Go's `gcm.Seal` appends the auth tag)
- **Passthrough** — None, empty, non-JSON, and non-envelope JSON values pass through unchanged

### DecryptionTransformer (updated)

**File:** `src/pipeline_framework/transformer/transformers/decryption_transformer.py`

Now supports **strategy selection** via `decrypt_strategy` in `otherproperties`:

| Strategy | Config value | What it needs |
|----------|-------------|---------------|
| AES-256-CBC (default) | `aes256cbc` | `encryption_key_secret_arn`, `encryption_key_aws_region` |
| Chimera envelope | `chimera_envelope` | `chimera_service_credential`, `chimera_kms_region`, `chimera_encryption_context` (optional) |

Backward-compatible — existing pipelines that don't set `decrypt_strategy` continue to use AES-256-CBC.

### EncryptionTransformer (new)

**File:** `src/pipeline_framework/transformer/transformers/encryption_transformer.py`

Mirrors the `DecryptionTransformer` structure. Encrypts specified columns with AES-256-GCM:

| Config key | Type | Default | Description |
|------------|------|---------|-------------|
| `encrypt_columns` | `list[str]` | — | Columns to encrypt |
| `encryption_key_secret_arn` | `str` | — | Secrets Manager ARN for the AES-256 key (hex-encoded) |
| `encryption_key_aws_region` | `str` | `us-east-1` | AWS region |
| `encryption_key_version` | `str` | `v1` | Version prefix in output |
| `encryption_service_credential` | `str` | None | Optional UC service credential |

Output per value: `v{n}:base64(iv || ciphertext || tag)`

Registered as `"encryption"` in `transformer_factory.py`.

### Bronze Pipeline Config (Chained Transformers)

The Bronze pipeline chains `decryption → encryption` via the standard transformer pipeline:

```yaml
bronze:
  transformers:
    - load_timestamp
    - decryption
    - encryption
  otherproperties:
    # Decryption (Chimera envelope → plaintext)
    decrypt_strategy: chimera_envelope
    chimera_service_credential: "chimera-kms-access"
    chimera_kms_region: "us-east-1"
    decrypt_columns: [submission_json]
    chimera_encryption_context:
      purpose: "form_submission"
      affiliate_id: "ctl"
    # Encryption (plaintext → Alchemy GCM)
    encrypt_columns: [submission_json]
    encryption_key_secret_arn: "arn:aws:secretsmanager:us-east-1:ACCT:secret:ctl-encryption-keys/column-key-v1"
    encryption_key_aws_region: "us-east-1"
    encryption_key_version: "v1"
    encryption_service_credential: "alchemy-encryption"
```

The `TransformerPipeline` executes them in order: each transformer's output DataFrame becomes the next transformer's input. Plaintext exists only in memory between the two UDFs within a single Spark stage.

### Files Changed

| File | Change |
|------|--------|
| `src/utils/decrypt_strategy.py` | Added `ChimeraEnvelopeDecryptStrategy` class |
| `src/pipeline_framework/transformer/transformers/decryption_transformer.py` | Added `decrypt_strategy` config option (`chimera_envelope` / `aes256cbc`) |
| `src/pipeline_framework/transformer/transformers/encryption_transformer.py` | New file |
| `src/pipeline_framework/transformer/transformer_factory.py` | Registered `"encryption"` transformer |

---

## 7. Reusable Pattern for Future Sources

The design separates "how to decrypt source X" from "how to re-encrypt for Alchemy":

```
DecryptStrategy (ABC)
├── AES256CBCDecryptStrategy        ← existing (Wakanda)
├── ChimeraEnvelopeDecryptStrategy  ← Chimera
└── SourceXDecryptStrategy          ← future sources
```

**To onboard a new encrypted source:**

1. Implement `DecryptStrategy` for the source's format
2. Add it as a strategy option in `DecryptionTransformer` (or register a new transformer)
3. Add config to `tables.conf` with `decrypt_strategy: <name>`

The `EncryptionTransformer` is source-agnostic — it always encrypts with Alchemy's AES-256-GCM key. No changes needed per source.

---

## Appendix A: Pipeline Configuration

### tables.conf

```yaml
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_catalog: ctl_${bundle_env}_bronze
    source_schema: chimeradb
    identity: [id]
    transformers:
      - load_timestamp
      - decryption
      - encryption
    otherproperties:
      decrypt_strategy: chimera_envelope
      chimera_service_credential: "chimera-kms-access"
      chimera_kms_region: "us-east-1"
      encryption_key_secret_arn: "arn:aws:secretsmanager:us-east-1:ALCHEMY_ACCT:secret:ctl-encryption-keys/column-key-v1"
      encryption_key_aws_region: "us-east-1"
      encryption_key_version: "v1"
      encryption_service_credential: "alchemy-encryption"

tables:
  - table: form_submissions
    sequence_by: submitted_at
    bronze:
      decrypt_columns: [submission_json]
      encrypt_columns: [submission_json]
      chimera_encryption_context:
        purpose: "form_submission"
        affiliate_id: "ctl"
```

---

## Appendix B: IAM Policies

### Chimera Account — Role for Alchemy KMS Access (ABAC)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowAlchemyKMSDecrypt",
      "Effect": "Allow",
      "Action": ["kms:Decrypt", "kms:DescribeKey"],
      "Resource": "<chimera_field_encryption_key_arns>",
      "Condition": {
        "StringEquals": {
          "aws:ResourceTag/chimera:purpose": "field-encryption",
          "aws:ResourceTag/chimera:consumer": "hermes-pipeline"
        }
      }
    }
  ]
}
```

Two layers of ABAC: the KMS key must be tagged `chimera:purpose=field-encryption` AND `chimera:consumer=hermes-pipeline`.

Trust policy includes Databricks UC Master Role + self-assume (UC service credential requirement).

### Alchemy Account — Role for Secrets Manager Access (ABAC)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowGetEncryptionKey",
      "Effect": "Allow",
      "Action": ["secretsmanager:GetSecretValue"],
      "Resource": "*",
      "Condition": {
        "StringEquals": {
          "secretsmanager:ResourceTag/alchemy:purpose": "field-encryption"
        }
      }
    }
  ]
}
```

Any secret tagged `alchemy:purpose=field-encryption` is accessible. New key versions just need the tag — no policy update required.

### Databricks Service Credentials

```sql
CREATE SERVICE CREDENTIAL chimera_kms_access
WITH (IAM_ROLE_ARN = 'arn:aws:iam::CHIMERA_ACCT:role/alchemy-kms-decrypt');
GRANT ACCESS ON SERVICE CREDENTIAL chimera_kms_access TO `run_as_sp`;

CREATE SERVICE CREDENTIAL alchemy_encryption
WITH (IAM_ROLE_ARN = 'arn:aws:iam::ALCHEMY_ACCT:role/alchemy-encryption-access');
GRANT ACCESS ON SERVICE CREDENTIAL alchemy_encryption TO `run_as_sp`;
```

---

## Appendix C: GCM Auth Tag Position

Chimera's Go `gcm.Seal(nil, iv, plaintext, nil)` appends the 16-byte GCM auth tag to the ciphertext. This is standard Go `crypto/cipher` behavior.

For `pycryptodome`, we split them in `ChimeraEnvelopeDecryptStrategy`:
- Ciphertext: `data[:-16]`
- Auth tag: `data[-16:]`

For re-encryption output, `EncryptionTransformer` produces `v{n}:base64(iv || ciphertext || tag)` using the same concatenation convention. The Silver decryption job strips the version prefix, resolves the key, then passes the base64 payload to `aes_decrypt(unbase64(value), key, 'GCM')`.

---

## Appendix D: Test Coverage

### Unit Tests

| File | Tests | What's Tested |
|------|-------|---------------|
| `chimera_envelope_decrypt_strategy_test.py` | 15 | Envelope parsing, GCM decrypt, passthrough (None/empty/plaintext/non-envelope JSON/invalid JSON), unsupported version, encryption context forwarding, DEK cache hit/TTL expiry/eviction, KMS failure propagation |
| `encryption_transformer_test.py` | 14 | GCM output format (`v{n}:base64(...)`), nondeterminism (random IV), encrypt→decrypt roundtrip (simple + Unicode), GCM tamper detection, AWS Secrets Manager wiring, empty-columns no-op, **Spark DataFrame tests**: column encryption, null/empty passthrough, full roundtrip through Spark UDF |
| `decryption_transformer_test.py` | 11 | Existing AES-256-CBC tests (backward compatibility verified) |

### Integration Tests

| File | Tests | What's Tested |
|------|-------|---------------|
| `encryption_chain_test.py` | 2 | **INT-10**: Full `decryption → encryption` chain via `create_transformer_pipeline()` with real Spark DataFrames — CBC input→GCM output roundtrip, null/empty propagation through chain, plaintext passthrough (mixed-state migration) |
