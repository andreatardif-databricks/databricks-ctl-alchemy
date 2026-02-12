# Column-Level Encryption: Chimera Envelope Decrypt → Alchemy Re-Encrypt

## 1. Problem

Chimera encrypts PII at the application layer using **envelope encryption** (AES-256-GCM, per-affiliate KMS keys, per-record DEKs). When this data lands in Alchemy's Bronze layer via CDC, it arrives as opaque JSON blobs that Data Engineering cannot use.

We need to:
1. **Decrypt** Chimera's envelope-encrypted fields using Chimera's KMS keys (cross-account)
2. **Re-encrypt** with Alchemy's own key so downstream layers are self-contained
3. Build a **reusable pattern** that works for any future source with different encryption schemes

### What Chimera Encrypts

| Priority | Table | Field | Retention |
|----------|-------|-------|-----------|
| P2 | `form_submissions` | `submission_json` | 90 days |
| P1 | `oauth2_*` tables | token/code fields | 24 hours |
| P3 | follow-up prompts | name, availability | TBD |

**Data Eng needs P2 first** — `form_submissions.submission_json`.

### Chimera's Envelope Format

From `chimera/backend/pkg/infrastructure/kms.go`:

```json
{
  "version": 1,
  "encrypted_dek": "<bytes — DEK encrypted by KMS>",
  "iv": "<12 bytes — GCM nonce>",
  "ciphertext": "<AES-256-GCM sealed, includes auth tag>",
  "algorithm": "AES-256-GCM"
}
```

- DEK generated via `kms:GenerateDataKey` (AES_256 spec)
- Encryption context: `{"purpose": "...", "client_id": "...", "affiliate_id": "..."}`
- DEK cache: LRU, 5-min TTL, keyed by `sha256(encrypted_dek || key_arn)`
- Key rotation: no re-encryption — old data ages out. `kms:Decrypt` auto-resolves key version from the encrypted DEK metadata.
- KMS key alias pattern: `/alias/{affiliate_id}/chimera-field-encryption`
- Key ARN stored in SSM: `/chimera/{env}/{affiliate_id}/kms/field-encryption-key-alias`

Reference: [ADR-009](../../../chimera/docs/adrs/009-field-level-encryption-for-sensitive-data.md), [kms.go](../../../chimera/backend/pkg/infrastructure/kms.go)

---

## 2. Architecture

```
┌──────────────┐    CDC     ┌─────────────┐  Decrypt+Re-encrypt  ┌──────────────────┐   Column Mask    ┌───────────┐
│  Chimera RDS │ ────────▶  │   BRONZE    │ ───────────────────▶  │  BRONZE SECURE   │ ───────────────▶ │   QUERY   │
│  (envelope   │            │  (envelope  │   Transformer         │  (Alchemy AES-   │  (auto-decrypt)  │(cleartext)│
│   encrypted) │            │   blobs)    │                       │   256-GCM)       │                  │           │
└──────────────┘            └─────────────┘                       └──────────────────┘                  └───────────┘
                                                                          │
                                                                          ▼
                                                                  Authorized → cleartext
                                                                  Unauthorized → ***REDACTED***
```

### Why Decrypt-then-Re-encrypt?

| Alternative | Problem |
|-------------|---------|
| Keep Chimera envelopes | Alchemy can't decrypt without cross-account KMS calls at query time for every analyst |
| Decrypt to plaintext in Bronze | PII exposed in cleartext at rest — fails compliance |
| **Decrypt → Re-encrypt with Alchemy key** | Self-contained. One key. Column masking. No cross-account at query time. |

---

## 3. Key Management: Service Credentials Over Secret Scopes

### The Decision

Use **Unity Catalog Service Credentials** for both Chimera KMS access and Alchemy key access, instead of Databricks secret scopes.

### Why Service Credentials?

| Concern | Secret Scopes | Service Credentials |
|---------|--------------|---------------------|
| Key access | `dbutils.secrets.get()` or `secret()` SQL | `dbutils.credentials.getServiceCredentialsProvider()` |
| Governance | Scope-level ACLs (coarse) | Unity Catalog GRANT (fine-grained, auditable) |
| Cross-account AWS | Requires copying secrets into Databricks | IAM role assumption — no secrets copied |
| Rotation | Manual Terraform sync when key changes | IAM role — no secret to rotate, STS handles temp creds |
| UDF support | `secret()` works, `dbutils.secrets` doesn't | `databricks.service_credentials.getServiceCredentialsProvider()` in UDFs |
| Audit | Limited | Full Unity Catalog audit log |

### How It Works

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│  SERVICE CREDENTIALS FLOW                                                            │
│                                                                                      │
│  1. CHIMERA ACCESS (cross-account)                                                   │
│     ┌───────────────┐     STS AssumeRole     ┌──────────────────┐    kms:Decrypt     │
│     │  Databricks   │ ────────────────────▶   │  Chimera IAM     │ ───────────────▶  │
│     │  Service Cred │   (temp creds, 1hr)     │  Role            │   KMS (per-       │
│     │  "chimera-    │                         │  (in Chimera     │    affiliate)     │
│     │   kms-access" │                         │   account)       │                   │
│     └───────────────┘                         └──────────────────┘                   │
│                                                                                      │
│  2. ALCHEMY KEY ACCESS (same account)                                                │
│     ┌───────────────┐     STS AssumeRole     ┌──────────────────┐  GetSecretValue   │
│     │  Databricks   │ ────────────────────▶   │  Alchemy IAM     │ ───────────────▶  │
│     │  Service Cred │   (temp creds, 1hr)     │  Role            │  AWS Secrets Mgr  │
│     │  "alchemy-    │                         │  (in Alchemy     │  (AES-256 key)    │
│     │   encryption" │                         │   account)       │                   │
│     └───────────────┘                         └──────────────────┘                   │
│                                                                                      │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### For Re-encryption at Query Time (Column Masks)

The `secret()` SQL function is still needed for **column masks** because masks execute at query time inside Spark SQL — they can't call Python. So Alchemy's re-encryption key lives in **both** places:

| Access Path | Used By | Mechanism |
|-------------|---------|-----------|
| Service Credential → IAM → Secrets Manager | Pipeline transformer (Python UDF) | `boto3` with service credential provider |
| Databricks Secret Scope → `secret()` SQL | Column mask function | `secret('alchemy-encryption', 'column-key')` |

The secret scope is a **read-only mirror** of the AWS Secrets Manager value, synced by Terraform. The service credential is the primary access path.

---

## 4. Strategy Pattern: Reusable Decrypt Strategies

### Extending the Existing Pattern

Alchemy already has `DecryptStrategy` ABC → `AES256CBCDecryptStrategy` for Wakanda's format. We add a new strategy for Chimera:

```
DecryptStrategy (ABC)
├── AES256CBCDecryptStrategy        ← existing (Wakanda: aes256cbc#v0#{"iv","ct"})
└── ChimeraEnvelopeDecryptStrategy  ← new (Chimera: envelope JSON with KMS DEKs)
```

### ChimeraEnvelopeDecryptStrategy

```python
# src/utils/decrypt_strategy.py (extend existing file)

class ChimeraEnvelopeDecryptStrategy(DecryptStrategy):
    """Decrypts Chimera envelope-encrypted fields via cross-account KMS.

    Envelope format (version 1):
        {"version":1, "encrypted_dek":"<bytes>", "iv":"<12B nonce>",
         "ciphertext":"<GCM sealed>", "algorithm":"AES-256-GCM"}

    DEK lifecycle:
        - Per-record DEK encrypted by affiliate's KMS key
        - kms:Decrypt auto-resolves key version (no version tracking needed)
        - DEK cached in-memory (LRU, 5min TTL) to avoid KMS call per row
    """

    SUPPORTED_VERSION = 1
    SUPPORTED_ALGORITHM = "AES-256-GCM"
    GCM_NONCE_SIZE = 12
    DEK_CACHE_TTL = 300  # 5 minutes, matches Chimera's cache

    def __init__(
        self,
        *,
        kms_client,                    # boto3 KMS client (from service credential)
        encryption_context: dict,      # {"purpose": ..., "client_id": ..., "affiliate_id": ...}
        cache_maxsize: int = 100,
    ):
        self._kms = kms_client
        self._encryption_context = encryption_context
        self._cache_maxsize = cache_maxsize
        self._dek_cache = {}           # sha256(encrypted_dek) → (dek_bytes, expiry)
        self._cache_hits = 0
        self._cache_misses = 0

    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        """Decrypt a Chimera envelope payload. Passthrough for None/empty/non-JSON."""
        if not encrypted_payload:
            return ""

        # Passthrough: if it doesn't look like JSON, return as-is
        stripped = encrypted_payload.strip()
        if not stripped.startswith("{"):
            return encrypted_payload

        try:
            envelope = json.loads(stripped)
        except json.JSONDecodeError:
            return encrypted_payload  # not an envelope — passthrough

        # Validate envelope structure
        if "version" not in envelope or "encrypted_dek" not in envelope:
            return encrypted_payload  # not a Chimera envelope — passthrough

        if envelope["version"] != self.SUPPORTED_VERSION:
            raise ValueError(
                f"Unsupported envelope version: {envelope['version']}"
            )

        # Decode binary fields
        encrypted_dek = base64.b64decode(envelope["encrypted_dek"])
        iv = base64.b64decode(envelope["iv"])
        ciphertext = base64.b64decode(envelope["ciphertext"])

        # Get DEK (cached or via KMS)
        dek = self._get_dek(encrypted_dek)

        # Decrypt with AES-256-GCM
        return self.decrypt_text(iv=iv, encrypted_text=ciphertext, dek=dek)

    def decrypt_text(self, *, iv, encrypted_text, dek=None, **kwargs) -> str:
        """AES-256-GCM decrypt using DEK + IV."""
        cipher = AES.new(dek, AES.MODE_GCM, nonce=iv)
        plaintext = cipher.decrypt_and_verify(
            encrypted_text[:-16],  # ciphertext without tag
            encrypted_text[-16:],  # last 16 bytes = GCM auth tag
        )
        return plaintext.decode("utf-8")

    def encrypt_text(self, *, iv: str, text: str) -> str:
        """Not supported — Chimera owns encryption."""
        raise NotImplementedError("Chimera envelope encryption is owned by Chimera")

    def _get_dek(self, encrypted_dek: bytes) -> bytes:
        """Get plaintext DEK from cache or KMS. LRU eviction, 5min TTL."""
        cache_key = hashlib.sha256(encrypted_dek).hexdigest()
        now = time.time()

        # Cache hit
        if cache_key in self._dek_cache:
            dek, expiry = self._dek_cache[cache_key]
            if now < expiry:
                self._cache_hits += 1
                return dek
            del self._dek_cache[cache_key]

        # Cache miss — call KMS
        self._cache_misses += 1
        response = self._kms.decrypt(
            CiphertextBlob=encrypted_dek,
            EncryptionContext=self._encryption_context,
        )
        dek = response["Plaintext"]

        # LRU eviction (simple: drop oldest if over limit)
        if len(self._dek_cache) >= self._cache_maxsize:
            oldest_key = next(iter(self._dek_cache))
            del self._dek_cache[oldest_key]

        self._dek_cache[cache_key] = (dek, now + self.DEK_CACHE_TTL)
        return dek
```

**Key design decisions:**
- **Passthrough for non-envelopes**: Matches existing `AES256CBCDecryptStrategy` behavior — critical for mixed-state data during migrations
- **GCM auth tag handling**: Chimera's `gcm.Seal()` appends the 16-byte auth tag to ciphertext. We split it for `pycryptodome`'s `decrypt_and_verify`
- **Cache mirrors Chimera**: Same LRU + 5min TTL approach, keyed by `sha256(encrypted_dek)`
- **No encrypt_text**: Chimera owns its encryption. We only decrypt.

> **Note on GCM tag position**: Chimera uses Go's `gcm.Seal(nil, iv, plaintext, nil)` which appends the auth tag to the ciphertext. The `pycryptodome` library expects them separated. The last 16 bytes of `ciphertext` are the tag.

---

## 5. The Transformer: Decrypt → Re-encrypt

### ChimeraDecryptReencryptTransformer

```python
# src/pipeline_framework/transformer/transformers/chimera_decrypt_reencrypt_transformer.py

class ChimeraDecryptReencryptTransformer(BaseTransformer):
    """Decrypts Chimera envelope fields and re-encrypts with Alchemy's key.

    Config (via otherproperties):
        chimera_decrypt_columns: list[str]     — columns containing Chimera envelopes
        chimera_service_credential: str        — UC service credential for Chimera KMS
        chimera_kms_region: str                — AWS region for Chimera KMS
        chimera_encryption_context: dict       — {"purpose": ..., "affiliate_id": ...}
        alchemy_service_credential: str        — UC service credential for Alchemy secrets
        alchemy_secret_arn: str                — ARN of Alchemy's AES-256 key in Secrets Manager
        alchemy_secret_region: str             — AWS region for Alchemy Secrets Manager
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        self.config = config
        self.enable_logging = enable_logging
        props = config.otherproperties

        # --- Chimera side: cross-account KMS decrypt ---
        chimera_cred = props["chimera_service_credential"]
        chimera_region = props.get("chimera_kms_region", "us-east-1")
        encryption_context = props.get("chimera_encryption_context", {})

        chimera_session = boto3.Session(
            botocore_session=self._get_credential_provider(chimera_cred),
            region_name=chimera_region,
        )
        kms_client = chimera_session.client("kms")

        self._decrypt_strategy = ChimeraEnvelopeDecryptStrategy(
            kms_client=kms_client,
            encryption_context=encryption_context,
        )
        self._decrypt_context = DecryptionContext(strategy=self._decrypt_strategy)

        # --- Alchemy side: fetch re-encryption key ---
        alchemy_cred = props["alchemy_service_credential"]
        alchemy_region = props.get("alchemy_secret_region", "us-east-1")
        alchemy_secret_arn = props["alchemy_secret_arn"]

        alchemy_session = boto3.Session(
            botocore_session=self._get_credential_provider(alchemy_cred),
            region_name=alchemy_region,
        )
        sm_client = alchemy_session.client("secretsmanager")
        self._alchemy_key = bytes.fromhex(
            sm_client.get_secret_value(SecretId=alchemy_secret_arn)["SecretString"]
        )

    @staticmethod
    def _get_credential_provider(credential_name: str):
        """Get credential provider — works in both notebook and UDF contexts."""
        try:
            from databricks.service_credentials import getServiceCredentialsProvider
            return getServiceCredentialsProvider(credential_name)
        except ImportError:
            from dbruntime import dbutils as _dbutils
            return _dbutils.credentials.getServiceCredentialsProvider(credential_name)

    def _transform(self, df: DataFrame) -> DataFrame:
        columns = self.config.otherproperties.get("chimera_decrypt_columns", [])
        if not columns:
            if self.enable_logging:
                logger.info("No columns configured for chimera decrypt+reencrypt")
            return df

        decrypt_ctx = self._decrypt_context
        alchemy_key = self._alchemy_key

        def decrypt_reencrypt(payload: str) -> str:
            if not payload:
                return payload
            # Step 1: Decrypt Chimera envelope → plaintext
            plaintext = decrypt_ctx.decrypt_ctl_payload(encrypted_payload=payload)
            if not plaintext:
                return plaintext
            # Step 2: Re-encrypt with Alchemy key (AES-256-GCM)
            iv = os.urandom(12)
            cipher = AES.new(alchemy_key, AES.MODE_GCM, nonce=iv)
            ciphertext, tag = cipher.encrypt_and_digest(plaintext.encode("utf-8"))
            # Output: base64(iv + ciphertext + tag) — matches Databricks aes_decrypt('GCM') format
            return base64.b64encode(iv + ciphertext + tag).decode("utf-8")

        udf = F.udf(decrypt_reencrypt, "string")

        for column in columns:
            if self.enable_logging:
                logger.info(f"  Chimera decrypt+reencrypt: {column}")
            df = df.withColumn(column, udf(F.col(column)))

        return df
```

### Re-encryption Output Format

The output is `base64(iv || ciphertext || tag)` — this is the exact format that Databricks' built-in `aes_decrypt(..., 'GCM')` expects. This means column masks work natively:

```sql
-- Column mask function (unchanged from original proposal)
CREATE OR REPLACE FUNCTION secure.decrypt_mask(encrypted_value STRING)
RETURNS STRING
RETURN CASE
    WHEN is_member('pii-authorized-users') THEN
        CAST(aes_decrypt(
            unbase64(encrypted_value),
            secret('alchemy-encryption', 'column-key'),
            'GCM'
        ) AS STRING)
    ELSE '***REDACTED***'
END;
```

### Factory Registration

```python
# In transformer_factory.py, add to transformer_map:
transformer_map = {
    # ... existing entries ...
    "chimera_decrypt_reencrypt": ChimeraDecryptReencryptTransformer,
}
```

---

## 6. Pipeline Configuration

### tables.conf

```yaml
layer_defaults:
  bronze:
    reader: json
    loader: merge
    source_prefix: s3://redpanda-ingest-raw/dryrundemo/public/
    identity: [id]
    transformers:
      - load_timestamp

  bronze_secure:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_bronze
    source_schema: chimeradb
    identity: [id]
    read_change_feed: true
    except_column_list: ["_change_type", "_commit_version", "_commit_timestamp"]
    stored_as_scd_type: 1
    transformers:
      - load_timestamp
      - chimera_decrypt_reencrypt
    otherproperties:
      chimera_service_credential: "chimera-kms-access"
      chimera_kms_region: "us-east-1"
      alchemy_service_credential: "alchemy-encryption"
      alchemy_secret_arn: "arn:aws:secretsmanager:us-east-1:ALCHEMY_ACCT:secret:ctl-encryption-keys/column-key"
      alchemy_secret_region: "us-east-1"

tables:
  - table: form_submissions
    sequence_by: submitted_at
    bronze: {}
    bronze_secure:
      chimera_decrypt_columns: [submission_json]
      chimera_encryption_context:
        purpose: "form_submission"
        affiliate_id: "ctl"
```

### pipelines.yml Addition

```yaml
# Add alongside existing bronze/silver pipelines
chimeradb_bronze_secure_dlt_pipeline:
  name: chimeradb-bronze-secure-dlt-pipeline
  catalog: ctl_${var.bundle_env}_bronze
  schema: chimeradb_secure
  serverless: ${var.serverless}
  edition: ADVANCED
  continuous: true
  environment:
    dependencies: *common_dependencies
  libraries: *common_libraries
  configuration:
    <<: *base_configuration
    layer: bronze_secure
```

---

## 7. Key Rotation Safety

Chimera's key rotation is handled entirely by KMS — no action needed on Alchemy's side.

| Concern | How It's Handled |
|---------|-----------------|
| Chimera rotates KMS key | `kms:Decrypt` auto-resolves key version from encrypted DEK metadata. No version tracking. |
| DEK cache stale after rotation | 5-min TTL. New DEKs encrypted with new key version get new cache entries. Old entries expire. |
| Pipeline re-runs | Idempotent. KMS decrypt is stateless — same input always produces same output. |
| Chimera deletes old key | `AccessDeniedException` on decrypt. Monitor and alert. Data should have aged out (90d forms). |
| Alchemy rotates its key | Dual-write period: encrypt with both old and new key. Update column mask. Drop old key. |

### Alchemy Key Rotation Procedure

1. Generate new key, store as new version in Secrets Manager
2. Update transformer config to dual-write (encrypt with both keys)
3. Backfill: re-encrypt existing data with new key (batch job)
4. Update column mask to use new key
5. Remove old key reference from config
6. Schedule old key deletion (30-day soft-delete window)

---

## 8. IAM & Infrastructure

### Service Credential 1: `chimera-kms-access`

**Purpose**: Cross-account KMS decrypt for Chimera's per-affiliate keys.

**IAM Role (in Chimera's AWS account)**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowAlchemyKMSDecrypt",
      "Effect": "Allow",
      "Action": ["kms:Decrypt"],
      "Resource": "arn:aws:kms:us-east-1:CHIMERA_ACCT:key/*",
      "Condition": {
        "StringEquals": {
          "kms:EncryptionContext:affiliate_id": "ctl"
        }
      }
    }
  ]
}
```

**Trust policy**: Must trust Databricks' IAM role + self-assume (required for UC service credentials).

**Databricks side**:
```sql
CREATE SERVICE CREDENTIAL chimera_kms_access
WITH (IAM_ROLE_ARN = 'arn:aws:iam::CHIMERA_ACCT:role/alchemy-kms-decrypt');

GRANT ACCESS ON SERVICE CREDENTIAL chimera_kms_access TO `run_as_sp`;
```

### Service Credential 2: `alchemy-encryption`

**Purpose**: Access Alchemy's encryption key in AWS Secrets Manager.

**IAM Role (in Alchemy's AWS account)**:
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowGetEncryptionKey",
      "Effect": "Allow",
      "Action": ["secretsmanager:GetSecretValue"],
      "Resource": "arn:aws:secretsmanager:us-east-1:ALCHEMY_ACCT:secret:ctl-encryption-keys/*"
    }
  ]
}
```

**Databricks side**:
```sql
CREATE SERVICE CREDENTIAL alchemy_encryption
WITH (IAM_ROLE_ARN = 'arn:aws:iam::ALCHEMY_ACCT:role/alchemy-encryption-access');

GRANT ACCESS ON SERVICE CREDENTIAL alchemy_encryption TO `run_as_sp`;
```

### Secret Scope (for Column Masks Only)

Column masks execute in Spark SQL and can't call Python. They need the `secret()` function:

```sql
-- This scope is a read-only mirror, synced by Terraform
CREATE SECRET SCOPE `alchemy-encryption`;
-- Terraform syncs the key from AWS Secrets Manager into this scope
```

---

## 9. Column Masking

Unchanged from the original approach. Column masks use `secret()` + `aes_decrypt()`:

```sql
CREATE OR REPLACE FUNCTION secure.decrypt_mask(encrypted_value STRING)
RETURNS STRING
COMMENT 'Auto-decrypts for authorized users, returns REDACTED otherwise'
RETURN CASE
    WHEN is_member('pii-authorized-users') THEN
        CAST(aes_decrypt(
            unbase64(encrypted_value),
            secret('alchemy-encryption', 'column-key'),
            'GCM'
        ) AS STRING)
    ELSE '***REDACTED***'
END;
```

Apply to columns:
```sql
ALTER TABLE bronze_secure.form_submissions
    ALTER COLUMN submission_json SET MASK secure.decrypt_mask;
```

---

## 10. The Reusable Pattern

The design is built to handle the **next** encryption source without new transformers:

### Adding a New Source

1. **Implement `DecryptStrategy`** for the source's format (e.g., `SourceXDecryptStrategy`)
2. **Register it** as a new transformer in the factory (or parameterize the existing one)
3. **Configure** in `tables.conf` via `otherproperties`

### What's Reusable Across Sources

| Component | Reusable? | Notes |
|-----------|-----------|-------|
| `DecryptStrategy` ABC | Yes | Any source implements `decrypt_ctl_payload` |
| Re-encryption logic | Yes | Always `base64(iv \|\| ct \|\| tag)` with Alchemy key |
| Column mask function | Yes | One function for all tables, all sources |
| Service credential pattern | Yes | Each source gets its own credential, same flow |
| `otherproperties` config pattern | Yes | All transformer config lives in YAML |

### Pattern for Future Sources

```python
# For a hypothetical "SourceX" with its own encryption:
class SourceXDecryptStrategy(DecryptStrategy):
    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        # Parse SourceX's format
        # Decrypt using SourceX's key management
        # Return plaintext
        ...
```

Then in the factory, either:
- Register a new transformer: `"sourcex_decrypt_reencrypt": SourceXDecryptReencryptTransformer`
- Or generalize: make the decrypt strategy configurable, so the same transformer class works for any source

---

## 11. Verification Plan

### Unit Tests

| Test | What It Validates |
|------|------------------|
| Envelope parsing (valid v1) | Correct extraction of encrypted_dek, iv, ciphertext |
| Envelope passthrough (None, empty, plaintext) | Matches existing DecryptStrategy behavior |
| Envelope passthrough (non-JSON string) | Not a Chimera envelope → return as-is |
| Unsupported version | Raises ValueError for version != 1 |
| GCM decrypt with known vectors | Use test vectors from Chimera's kms_test.go |
| DEK cache hit | Second decrypt of same DEK skips KMS call |
| DEK cache TTL expiry | Expired entry triggers new KMS call |
| DEK cache LRU eviction | Over-limit evicts oldest |
| Decrypt → re-encrypt roundtrip | Decrypt Chimera envelope, re-encrypt, decrypt with Alchemy key → matches original |
| Malformed envelope (missing fields) | Passthrough or clear error |

### Integration Tests

| Test | What It Validates |
|------|------------------|
| Full DataFrame transform (mocked KMS) | Multiple rows, mixed encrypted/null/empty |
| Transformer init with service credentials | Correct boto3 session setup |
| Re-encrypted output decryptable by `aes_decrypt('GCM')` | Databricks compatibility |

### E2E Tests (Dev Environment)

| Test | What It Validates |
|------|------------------|
| Pipeline: Bronze → Bronze Secure | Real Chimera RDS + KMS, real Alchemy key |
| Column mask: authorized user | Sees cleartext |
| Column mask: unauthorized user | Sees `***REDACTED***` |
| Pipeline re-run (idempotency) | Same output, no duplicates |
| KMS access denied simulation | Graceful error, no data loss |

---

## 12. Implementation Plan

### PR 1: Infrastructure — Service Credentials & IAM

| Task | Deliverable |
|------|-------------|
| Create IAM role in Chimera account for Alchemy KMS access | Terraform in infra repo |
| Create IAM role in Alchemy account for Secrets Manager access | Terraform in infra repo |
| Create UC service credentials (`chimera-kms-access`, `alchemy-encryption`) | SQL / Terraform |
| Create secret scope `alchemy-encryption` (for column masks) | Terraform |
| Generate AES-256 key, store in AWS Secrets Manager | Terraform |
| Sync key to Databricks secret scope | Terraform |

### PR 2: ChimeraEnvelopeDecryptStrategy + Unit Tests

| Task | Deliverable |
|------|-------------|
| Add `ChimeraEnvelopeDecryptStrategy` to `src/utils/decrypt_strategy.py` | Strategy class |
| Unit tests: envelope parsing, GCM decrypt, cache behavior, passthrough | Test file |

### PR 3: ChimeraDecryptReencryptTransformer + Factory Registration

| Task | Deliverable |
|------|-------------|
| Create transformer at `src/pipeline_framework/transformer/transformers/chimera_decrypt_reencrypt_transformer.py` | Transformer class |
| Register in `transformer_factory.py` | Factory update |
| Integration tests with mocked KMS | Test file |

### PR 4: Pipeline Configuration + Bronze Secure Layer

| Task | Deliverable |
|------|-------------|
| Add `bronze_secure` layer defaults to `tables.conf` | Config |
| Add `bronze_secure` pipeline to `pipelines.yml` | Pipeline definition |
| Add environment permissions in `environments/*.yml` | Permissions |
| Column mask function + `apply_masks.py` script | SQL + Python |

### PR 5: E2E Testing in Dev

| Task | Deliverable |
|------|-------------|
| Deploy to dev, run against real Chimera data | Verified pipeline |
| Test authorized/unauthorized column mask access | Access control verified |
| Performance benchmark (KMS latency, cache hit rate) | Metrics |
| Runbook for monitoring and incident response | Documentation |

---

## Appendix A: GCM Auth Tag Position

Chimera's Go code uses `gcm.Seal(nil, iv, plaintext, nil)` which produces `ciphertext || tag` (tag appended). This is standard Go `crypto/cipher` behavior.

For `pycryptodome`, we need to separate them:
- Ciphertext: `envelope.ciphertext[:-16]`
- Auth tag: `envelope.ciphertext[-16:]` (GCM tag is always 16 bytes)

For re-encryption output, we produce `iv || ciphertext || tag` which is what Databricks `aes_decrypt(..., 'GCM')` expects when decoding `unbase64(value)`.

## Appendix B: Encryption Context Binding

Chimera's encryption context (`purpose`, `client_id`, `affiliate_id`) is **bound** to the DEK by KMS. If you supply the wrong context to `kms:Decrypt`, KMS rejects the request. This prevents:

- Decrypting OAuth tokens with the form-submission context (or vice versa)
- Cross-affiliate decryption
- Accidental DEK reuse across purposes

The IAM policy on the Chimera role should constrain `kms:EncryptionContext:affiliate_id` to limit which affiliates Alchemy can decrypt.

## Appendix C: Why Not Decrypt in Spark SQL?

Chimera uses **envelope encryption** with per-record DEKs. Each row requires a KMS API call to decrypt its DEK (or a cache hit). Spark SQL functions like `aes_decrypt()` can't make KMS calls. The Python UDF approach is necessary because:

1. Each row may have a different DEK (encrypted by the same KMS key, but different random DEK)
2. KMS calls require AWS credentials (via service credential)
3. DEK caching across rows within a micro-batch is critical for performance

This is fundamentally different from Alchemy's re-encryption, where one key encrypts all values — so `aes_decrypt()` with `secret()` works for column masks.
