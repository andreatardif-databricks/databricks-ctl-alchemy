# Field-Level Encryption for Alchemy

## Problem Statement

Chimera stores PII (phone numbers, OAuth tokens, form submissions) using envelope encryption with per-affiliate AWS KMS keys. As we ingest this data into Alchemy via CDC, we need to:

1. **Decrypt** Chimera's envelope-encrypted fields using cross-account KMS access
2. **Re-encrypt** with Alchemy-owned keys so downstream layers are self-contained — no cross-account calls at query time
3. **Scale** this pattern to 30+ data sources without per-source infrastructure churn
4. **Rotate keys** with zero downtime and no backfill jobs
5. **Keep it simple** — the fewer moving parts, the fewer things break

This proposal defines the encryption standard, key access model, rotation strategy, and a reusable transformer pattern for Bronze ingestion.

---

## Table of Contents

1. [End-to-End Flow](#1-end-to-end-flow)
2. [Chimera Key Rotation & In-Flight Records](#2-chimera-key-rotation--in-flight-records)
3. [Alchemy's Encryption Standard](#3-alchemys-encryption-standard)
4. [Alchemy Key Rotation](#4-alchemy-key-rotation)
5. [Key Access: Service Credentials + ABAC](#5-key-access-service-credentials--abac)
6. [Implementation Plan](#6-implementation-plan)
7. [Reusable Pattern for Future Sources](#7-reusable-pattern-for-future-sources)
- [Appendix A: ChimeraEnvelopeDecryptStrategy (Code)](#appendix-a-chimeraenvelopedecryptstrategy-code)
- [Appendix B: ChimeraDecryptReencryptTransformer (Code)](#appendix-b-chimeradecryptreencrypttransformer-code)
- [Appendix C: Pipeline Configuration](#appendix-c-pipeline-configuration)
- [Appendix D: IAM Policies](#appendix-d-iam-policies)
- [Appendix E: Verification Plan](#appendix-e-verification-plan)
- [Appendix F: GCM Auth Tag Position](#appendix-f-gcm-auth-tag-position)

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
                     (no key needed)      (Chimera key to           Silver job decrypts
                                           decrypt, Alchemy         with Alchemy key,
                                           key to re-encrypt)       applies anonymization
```

**Step by step:**

1. **Raw** — CDC lands Chimera data unchanged. Encrypted fields are opaque blobs. No keys involved. This is how it works today.
2. **Bronze** — A transformer decrypts each field using Chimera's KMS key (cross-account), then immediately re-encrypts it with Alchemy's own AES-256-GCM key. Plaintext never touches disk.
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

This means:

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

All key versions are long-lived in AWS Secrets Manager. The key version prefix on each encrypted blob (`v1:`, `v2:`, ...) tells the Silver decryption job which key to use. This is the same principle as Chimera's envelope — the encrypted DEK carries metadata that resolves to the right key version.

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

1. **Generate new key** — store as new version in AWS Secrets Manager
2. **Update pipeline config** — increment key version. New data gets `v2:base64(iv || ciphertext || tag)`. Pipeline restart picks up the new key.
3. **That's it.** Silver already has access to all key versions and resolves from the prefix.

### Key Version Prefix

Each re-encrypted blob is prefixed with its key version:

```
v1:base64(iv || ciphertext || tag)    ← encrypted with key version 1
v2:base64(iv || ciphertext || tag)    ← encrypted with key version 2
```

The Silver decryption job parses the prefix, looks up the corresponding key from Secrets Manager, and decrypts. No trial-and-error, no guessing.

### Why No Backfill?

| Concern | Answer |
|---------|--------|
| Old rows encrypted with old key? | Old key stays in Secrets Manager. Silver resolves it from prefix. |
| Key accumulation over years? | Rotation is annual. 5 keys after 5 years is trivial to manage. |
| What if old key is compromised? | That's an **incident response** procedure (emergency re-encrypt), not routine rotation. See below. |

### Compromised Key — Incident Response

If a key is compromised, you **do** need to re-encrypt existing rows to get them off the compromised key. This is the only scenario requiring a backfill:

1. **Generate new key** immediately
2. **Run emergency re-encrypt job** — reads Bronze rows with the compromised key version prefix, decrypts with old key, re-encrypts with new key, updates prefix
3. **Revoke compromised key** — hard-delete from Secrets Manager (no 30-day soft-delete window for compromised material)
4. **Audit** — query Bronze for any rows still carrying the compromised version prefix to confirm zero remain

This job doesn't need to exist on day one. But the key version prefix makes it trivial to build when needed — you can identify exactly which rows are affected with a simple `WHERE blob LIKE 'v1:%'`.

### How Often?

For PII encryption at rest, annual rotation is standard. The procedure is two steps — generate key, update config.

---

## 5. Key Access: Service Credentials + ABAC

We use **Unity Catalog Service Credentials** (IAM role assumption) exclusively. No Databricks secret scopes needed. Both layers use **ABAC (Attribute-Based Access Control)** to authorize key access via resource tags — no hardcoded ARNs in IAM policies.

| Access Path | What | Used By | ABAC Tag | How |
|-------------|------|---------|----------|-----|
| `chimera-kms-access` service credential | Decrypt Chimera's DEKs | Bronze pipeline | `chimera:purpose=field-encryption` | Cross-account IAM role → `kms:Decrypt` |
| `alchemy-encryption` service credential | Fetch Alchemy's AES key(s) | Bronze pipeline, Silver job | `alchemy:purpose=field-encryption` | Same-account IAM role → `secretsmanager:GetSecretValue` |

### Why ABAC for Both Layers?

Same pattern, same benefits:

| Benefit | Without ABAC | With ABAC |
|---------|-------------|-----------|
| Adding a new key version | Update IAM policy with new ARN | Tag the new secret. Done. |
| Onboarding a new source (30+ sources) | Add another ARN to the policy | Tag with `alchemy:purpose=field-encryption`. Same policy. |
| Auditing access | Parse ARN wildcards | Query by tag: "show me everything tagged `field-encryption`" |
| Revoking access during incident | Find and remove specific ARNs | Remove the tag from the compromised secret |

This mirrors what Chimera already does for KMS — the IAM policy never changes, only tags on resources.

### Secrets Manager Layout

One secret per key version, all tagged with `alchemy:purpose=field-encryption`:

```
ctl-encryption-keys/
├── column-key-v1    ← original key       (tag: alchemy:purpose=field-encryption)
├── column-key-v2    ← after first rotation (tag: alchemy:purpose=field-encryption)
└── column-key-v3    ← after second rotation (tag: alchemy:purpose=field-encryption)
```

- **Bronze** reads a single key (the current version, from `alchemy_secret_arn` + `alchemy_key_version` in pipeline config).
- **Silver** reads whichever key version the row's prefix indicates. On startup it can pre-fetch all active versions, or lazily fetch and cache on first encounter.
- **New key versions** are accessible the moment they're created and tagged — no IAM policy update, no Terraform apply for permissions.

---

## 6. Implementation Plan

### PR 1: Infrastructure — IAM, Service Credentials & ABAC

| Task | Deliverable |
|------|-------------|
| IAM role in Chimera account (`kms:Decrypt`, ABAC on `chimera:purpose=field-encryption`) | Terraform |
| IAM role in Alchemy account (`secretsmanager:GetSecretValue`, ABAC on `alchemy:purpose=field-encryption`) | Terraform |
| UC service credentials (`chimera-kms-access`, `alchemy-encryption`) | SQL / Terraform |
| Generate AES-256 key in AWS Secrets Manager, tagged `alchemy:purpose=field-encryption` | Terraform |

### PR 2: ChimeraEnvelopeDecryptStrategy + Unit Tests

| Task | Deliverable |
|------|-------------|
| `ChimeraEnvelopeDecryptStrategy` in `src/utils/decrypt_strategy.py` | Strategy class |
| Unit tests: envelope parsing, GCM decrypt, DEK cache, passthrough | Test file |

### PR 3: ChimeraDecryptReencryptTransformer + Factory

| Task | Deliverable |
|------|-------------|
| Transformer at `src/pipeline_framework/transformer/transformers/` | Transformer class |
| Register as `chimera_decrypt_reencrypt` in factory | Factory update |
| Integration tests with mocked KMS | Test file |

### PR 4: Pipeline Configuration + Bronze Layer

| Task | Deliverable |
|------|-------------|
| `bronze` layer config in `tables.conf` | Config |
| `bronze` pipeline in `pipelines.yml` | Pipeline definition |

### PR 5: E2E Validation in Dev

| Task | Deliverable |
|------|-------------|
| Pipeline against real Chimera data + KMS | Working pipeline |
| Verify re-encrypted Bronze data is decryptable by Silver job | Roundtrip verified |
| Performance: KMS latency, cache hit rate | Metrics |

---

## 7. Reusable Pattern for Future Sources

The design separates "how to decrypt source X" from "how to re-encrypt for Alchemy":

```
DecryptStrategy (ABC)
├── AES256CBCDecryptStrategy        ← existing (Wakanda)
├── ChimeraEnvelopeDecryptStrategy  ← this PR (Chimera)
└── SourceXDecryptStrategy          ← future sources
```

**To onboard a new encrypted source:**

1. Implement `DecryptStrategy` for the source's format
2. Register a transformer in the factory (or reuse the existing one with config)
3. Add config to `tables.conf`

Everything else — re-encryption, key storage, access control — stays the same.

---

## Appendix A: ChimeraEnvelopeDecryptStrategy (Code)

Extends the existing `DecryptStrategy` ABC in `src/utils/decrypt_strategy.py`:

```python
class ChimeraEnvelopeDecryptStrategy(DecryptStrategy):
    """Decrypts Chimera envelope-encrypted fields via cross-account KMS.

    Chimera envelope format (version 1):
        {"version":1, "encrypted_dek":"<b64>", "iv":"<b64, 12B>",
         "ciphertext":"<b64, GCM sealed>", "algorithm":"AES-256-GCM"}
    """

    SUPPORTED_VERSION = 1
    DEK_CACHE_TTL = 300  # 5 minutes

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

    def decrypt_ctl_payload(self, *, encrypted_payload: str) -> str:
        """Decrypt a Chimera envelope. Passthrough for None/empty/non-envelope values."""
        if not encrypted_payload:
            return ""

        # Passthrough: not JSON → not an envelope
        stripped = encrypted_payload.strip()
        if not stripped.startswith("{"):
            return encrypted_payload

        try:
            envelope = json.loads(stripped)
        except json.JSONDecodeError:
            return encrypted_payload

        # Not a Chimera envelope → passthrough
        if "version" not in envelope or "encrypted_dek" not in envelope:
            return encrypted_payload

        if envelope["version"] != self.SUPPORTED_VERSION:
            raise ValueError(f"Unsupported envelope version: {envelope['version']}")

        encrypted_dek = base64.b64decode(envelope["encrypted_dek"])
        iv = base64.b64decode(envelope["iv"])
        ciphertext = base64.b64decode(envelope["ciphertext"])

        dek = self._get_dek(encrypted_dek)
        return self.decrypt_text(iv=iv, encrypted_text=ciphertext, dek=dek)

    def decrypt_text(self, *, iv, encrypted_text, dek=None, **kwargs) -> str:
        """AES-256-GCM decrypt. Note: Chimera appends auth tag to ciphertext."""
        cipher = AES.new(dek, AES.MODE_GCM, nonce=iv)
        plaintext = cipher.decrypt_and_verify(
            encrypted_text[:-16],   # ciphertext
            encrypted_text[-16:],   # GCM auth tag (last 16 bytes)
        )
        return plaintext.decode("utf-8")

    def encrypt_text(self, *, iv: str, text: str) -> str:
        raise NotImplementedError("Chimera owns encryption")

    def _get_dek(self, encrypted_dek: bytes) -> bytes:
        """LRU cache with 5-min TTL. Cache key = sha256(encrypted_dek)."""
        cache_key = hashlib.sha256(encrypted_dek).hexdigest()
        now = time.time()

        if cache_key in self._dek_cache:
            dek, expiry = self._dek_cache[cache_key]
            if now < expiry:
                return dek
            del self._dek_cache[cache_key]

        response = self._kms.decrypt(
            CiphertextBlob=encrypted_dek,
            EncryptionContext=self._encryption_context,
        )
        dek = response["Plaintext"]

        if len(self._dek_cache) >= self._cache_maxsize:
            oldest_key = next(iter(self._dek_cache))
            del self._dek_cache[oldest_key]

        self._dek_cache[cache_key] = (dek, now + self.DEK_CACHE_TTL)
        return dek
```

---

## Appendix B: ChimeraDecryptReencryptTransformer (Code)

New file: `src/pipeline_framework/transformer/transformers/chimera_decrypt_reencrypt_transformer.py`

```python
class ChimeraDecryptReencryptTransformer(BaseTransformer):
    """Decrypts Chimera envelope fields, re-encrypts with Alchemy's AES-256-GCM key.

    Config (via otherproperties):
        chimera_decrypt_columns:      list[str]  — columns containing envelopes
        chimera_service_credential:   str        — UC service credential for Chimera KMS
        chimera_kms_region:           str        — AWS region (default: us-east-1)
        chimera_encryption_context:   dict       — {"purpose": ..., "affiliate_id": ...}
        alchemy_service_credential:   str        — UC service credential for Alchemy SM
        alchemy_secret_arn:           str        — ARN of AES key in Secrets Manager
        alchemy_secret_region:        str        — AWS region (default: us-east-1)
        alchemy_key_version:          str        — Key version prefix (default: "v1")
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        self.config = config
        self.enable_logging = enable_logging
        props = config.otherproperties

        # Chimera side: cross-account KMS
        chimera_cred = props["chimera_service_credential"]
        chimera_region = props.get("chimera_kms_region", "us-east-1")
        encryption_context = props.get("chimera_encryption_context", {})

        chimera_session = boto3.Session(
            botocore_session=self._get_credential_provider(chimera_cred),
            region_name=chimera_region,
        )
        self._decrypt_strategy = ChimeraEnvelopeDecryptStrategy(
            kms_client=chimera_session.client("kms"),
            encryption_context=encryption_context,
        )
        self._decrypt_context = DecryptionContext(strategy=self._decrypt_strategy)

        # Alchemy side: fetch re-encryption key
        alchemy_cred = props["alchemy_service_credential"]
        alchemy_region = props.get("alchemy_secret_region", "us-east-1")
        alchemy_session = boto3.Session(
            botocore_session=self._get_credential_provider(alchemy_cred),
            region_name=alchemy_region,
        )
        sm_client = alchemy_session.client("secretsmanager")
        self._alchemy_key = bytes.fromhex(
            sm_client.get_secret_value(SecretId=props["alchemy_secret_arn"])["SecretString"]
        )
        self._key_version = props.get("alchemy_key_version", "v1")

    @staticmethod
    def _get_credential_provider(credential_name: str):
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
        key_version = self._key_version

        def decrypt_reencrypt(payload: str) -> str:
            if not payload:
                return payload
            plaintext = decrypt_ctx.decrypt_ctl_payload(encrypted_payload=payload)
            if not plaintext:
                return plaintext
            # Re-encrypt: v{n}:base64(iv || ciphertext || tag)
            iv = os.urandom(12)
            cipher = AES.new(alchemy_key, AES.MODE_GCM, nonce=iv)
            ct, tag = cipher.encrypt_and_digest(plaintext.encode("utf-8"))
            return f"{key_version}:{base64.b64encode(iv + ct + tag).decode('utf-8')}"

        udf = F.udf(decrypt_reencrypt, "string")
        for column in columns:
            if self.enable_logging:
                logger.info(f"  Chimera decrypt+reencrypt: {column}")
            df = df.withColumn(column, udf(F.col(column)))
        return df
```

Register in `transformer_factory.py`:
```python
"chimera_decrypt_reencrypt": ChimeraDecryptReencryptTransformer,
```

---

## Appendix C: Pipeline Configuration

### tables.conf

```yaml
layer_defaults:
  raw:
    reader: json
    loader: merge
    source_prefix: s3://redpanda-ingest-raw/dryrundemo/public/
    identity: [id]
    transformers:
      - load_timestamp

  bronze:
    reader: streaming_table
    loader: merge
    source_catalog: ctl_${env}_raw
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
      alchemy_secret_arn: "arn:aws:secretsmanager:us-east-1:ALCHEMY_ACCT:secret:ctl-encryption-keys/column-key-v1"
      alchemy_secret_region: "us-east-1"
      alchemy_key_version: "v1"

tables:
  - table: form_submissions
    sequence_by: submitted_at
    raw: {}
    bronze:
      chimera_decrypt_columns: [submission_json]
      chimera_encryption_context:
        purpose: "form_submission"
        affiliate_id: "ctl"
```

### pipelines.yml

```yaml
chimeradb_raw_dlt_pipeline:
  name: chimeradb-raw-dlt-pipeline
  catalog: ctl_${var.bundle_env}_raw
  schema: chimeradb
  serverless: ${var.serverless}
  edition: ADVANCED
  continuous: true
  environment:
    dependencies: *common_dependencies
  libraries: *common_libraries
  configuration:
    <<: *base_configuration
    layer: raw

chimeradb_bronze_dlt_pipeline:
  name: chimeradb-bronze-dlt-pipeline
  catalog: ctl_${var.bundle_env}_bronze
  schema: chimeradb
  serverless: ${var.serverless}
  edition: ADVANCED
  continuous: true
  environment:
    dependencies: *common_dependencies
  libraries: *common_libraries
  configuration:
    <<: *base_configuration
    layer: bronze
```

---

## Appendix D: IAM Policies

### Chimera Account — Role for Alchemy KMS Access (ABAC)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowAlchemyKMSDecrypt",
      "Effect": "Allow",
      "Action": ["kms:Decrypt"],
      "Resource": "*",
      "Condition": {
        "StringEquals": {
          "aws:ResourceTag/chimera:purpose": "field-encryption",
          "kms:EncryptionContext:affiliate_id": "ctl"
        }
      }
    }
  ]
}
```

Two layers of ABAC: the KMS key must be tagged `chimera:purpose=field-encryption` (resource tag) **and** the decrypt request must include the correct `affiliate_id` encryption context (request attribute). This matches the pattern described in Chimera's encryption spec.

Trust policy must include Databricks IAM role + self-assume (UC service credential requirement).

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

Any secret tagged `alchemy:purpose=field-encryption` is accessible. New key versions just need the tag — no policy update required. Tags are applied via Terraform when the secret is created.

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

## Appendix E: Verification Plan

### Unit Tests

| Test | Validates |
|------|-----------|
| Envelope parse (valid v1) | Correct extraction of encrypted_dek, iv, ciphertext |
| Passthrough (None, empty, plaintext, non-JSON) | Matches existing DecryptStrategy behavior |
| Unsupported version | Raises ValueError |
| GCM decrypt with known vectors | Correctness against Chimera test vectors |
| DEK cache hit / miss / TTL expiry / LRU eviction | Cache behavior |
| Decrypt → re-encrypt roundtrip | Strip version prefix, `aes_decrypt('GCM')` recovers original plaintext |

### Integration Tests

| Test | Validates |
|------|-----------|
| Full DataFrame with mocked KMS | Mixed encrypted / null / empty rows |
| Re-encrypted output compatible with `aes_decrypt('GCM')` | Databricks native decryption works |

### E2E (Dev)

| Test | Validates |
|------|-----------|
| Pipeline: Raw → Bronze | Real Chimera KMS, real Alchemy key |
| Bronze → Silver decryption | Re-encrypted data correctly decrypted by Silver job |
| Pipeline re-run | Idempotency |

---

## Appendix F: GCM Auth Tag Position

Chimera's Go `gcm.Seal(nil, iv, plaintext, nil)` appends the 16-byte GCM auth tag to the ciphertext. This is standard Go `crypto/cipher` behavior.

For `pycryptodome`, we split them:
- Ciphertext: `data[:-16]`
- Auth tag: `data[-16:]`

For re-encryption output, we produce `v{n}:base64(iv || ciphertext || tag)`. The Silver decryption job strips the version prefix, resolves the key, then passes the base64 payload to `aes_decrypt(unbase64(value), key, 'GCM')`.
