# Rust Implementation - Work in Progress

## Status: Partial Implementation

The Rust library structure has been created but is **not yet complete** or integrated into the benchmark tests.

## What's Done

✅ Rust project structure created (`rust_crypto/`)  
✅ Cargo.toml with dependencies  
✅ Core AES-256-CBC decryption in Rust (`src/lib.rs`)  
✅ PyO3 bindings for Python integration  
✅ README with build instructions  

## What's Needed

### Before Benchmarking

1. **Build the Rust library**:
   ```bash
   cd rust_crypto
   pip install maturin
   maturin develop --release
   ```

2. **Create Python transformer**:
   - `src/pipeline_framework/transformer/transformers/rust_decryption_transformer.py`
   - Similar to `DecryptionTransformer` but uses `alchemy_crypto.decrypt_ctl_payload`

3. **Register in factory**:
   - Add to `transformer_factory.py`: `"rust_decryption": RustDecryptionTransformer`

4. **Update benchmark tests**:
   - Add Rust implementation to `decryption_performance_benchmark_test.py`
   - Compare all three: Python UDF, Native Spark, Rust

### Build Requirements

- **Rust toolchain** (1.70+)
- **maturin** (Python package builder for Rust)
- **Compilation time**: 2-5 minutes for release build

### Expected Performance

Based on theoretical analysis:
- **5-10x faster** than Python UDF (native code, no GIL)
- **10-30x faster** than Native Spark (no concat overhead)
- **Memory efficient**: In-place decryption, minimal allocations

## Why Rust Makes Sense Now

Given that **Native Spark is slower** than Python UDF (due to concat overhead), Rust becomes the viable high-performance option:

1. **No concat required**: Direct access to IV and ciphertext
2. **No GIL**: True parallelism within each executor
3. **Native code**: Compiled, optimized, hardware-accelerated
4. **Minimal FFI**: Only Python→Rust boundary (not Python→JVM→Concat)

## Integration Steps

### 1. Build Rust Library

```bash
# Install Rust if not already installed
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Install maturin
pip install maturin

# Build and install
cd rust_crypto
maturin develop --release
```

### 2. Test Rust Library

```python
# Test the library works
from alchemy_crypto import decrypt_ctl_payload

key = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"
payload = 'aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}'
result = decrypt_ctl_payload(payload, key)
print(result)  # Should print: "Scrubbed"
```

### 3. Create Transformer

Create `src/pipeline_framework/transformer/transformers/rust_decryption_transformer.py`:

```python
import logging
import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer
from utils.secret_manager import get_secret_from_aws_secret_manager

try:
    from alchemy_crypto import decrypt_ctl_payload as rust_decrypt
    RUST_AVAILABLE = True
except ImportError:
    RUST_AVAILABLE = False

logger = logging.getLogger(__name__)

class RustDecryptionTransformer(BaseTransformer):
    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        if not RUST_AVAILABLE:
            raise ImportError("Rust crypto library not available. Build with: cd rust_crypto && maturin develop --release")
        
        self.config = config
        self.encryption_key = get_secret_from_aws_secret_manager(
            config.otherproperties.get("encryption_key_secret_arn", ""),
            config.otherproperties.get("encryption_key_aws_region", "")
        )
        self.enable_logging = enable_logging
        
        # Create UDF wrapping Rust function
        encryption_key = self.encryption_key
        def decrypt(payload: str) -> str:
            return rust_decrypt(payload, encryption_key)
        
        self._decrypt_udf = F.udf(decrypt, "string")
    
    def _transform(self, df: DataFrame) -> DataFrame:
        columns_to_decrypt = self.config.otherproperties.get("decrypt_columns", [])
        if not columns_to_decrypt:
            return df
        
        for column in columns_to_decrypt:
            if self.enable_logging:
                logger.info(f"Decrypting column (Rust): {column}")
            df = df.withColumn(column, self._decrypt_udf(F.col(column)))
        
        return df
```

### 4. Add to Benchmark

Update `tests/unit/decryption_performance_benchmark_test.py` to include Rust comparison.

## Decision Point

**Should we complete the Rust implementation?**

**Yes, if**:
- We want to explore all options
- Benchmarks show 5-10x improvement over Python UDF
- Worth the complexity for production gains

**No, if**:
- Python UDF performance is acceptable
- Not worth the build/maintenance overhead
- Native Spark concat issue might be fixed in future Databricks versions

## Current Recommendation

Given the benchmark results showing Python UDF outperforms Native Spark:

1. **Keep Python UDF** as production recommendation
2. **Complete Rust implementation** for thorough comparison
3. **Document findings** for future reference
4. **Only deploy Rust** if benchmarks show significant improvement

---

**Next Action**: Build Rust library and benchmark against Python UDF baseline.
