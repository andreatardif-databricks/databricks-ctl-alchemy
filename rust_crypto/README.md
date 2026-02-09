# Rust Crypto Library for Alchemy

High-performance AES-256-CBC decryption library written in Rust with Python bindings via PyO3.

## Features

- **Zero-copy operations** where possible
- **Native AES-NI** hardware acceleration  
- **Minimal allocations** for optimal performance
- **CTL payload format** support

## Building

### Prerequisites

- Rust toolchain (1.70+)
- Python 3.12+
- maturin (for building Python extensions)

### Install maturin

```bash
pip install maturin
# or  
uv add --dev maturin
```

### Build the library

```bash
cd rust_crypto

# Development build
maturin develop

# Release build (optimized)
maturin build --release

# Install in current environment
maturin develop --release
```

## Usage

```python
from alchemy_crypto import decrypt_ctl_payload

# Decrypt a CTL payload
key = "6E327234753778214125442A472D4B6150645367566B59703373367638792F42"
payload = 'aes256cbc#v0#{"iv":"t3httVboeXivrN9QJ1qKqQ==","ct":"8hVoYNkerQ1NKxb2pfv1YQ=="}'
plaintext = decrypt_ctl_payload(payload, key)
print(plaintext)  # "Scrubbed"
```

## Performance

The Rust implementation provides significant performance improvements over Python:

- **CPU-bound operations**: 5-20x faster due to native code
- **Memory efficient**: Minimal allocations, in-place decryption
- **Hardware accelerated**: Uses AES-NI CPU instructions when available

## Testing

```bash
# Run Rust tests
cargo test

# Run Python integration tests  
pytest tests/unit/rust_decryption_transformer_test.py
```

## Troubleshooting

### Build fails with "Rust compiler not found"

Install Rust:
```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

### Import error in Python

Make sure the library is built and installed:
```bash
cd rust_crypto
maturin develop --release
```

### Performance not as expected

Ensure you're using a release build (not debug):
```bash
maturin develop --release
```
