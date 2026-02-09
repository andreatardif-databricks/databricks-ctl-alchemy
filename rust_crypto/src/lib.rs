//! AES-256-CBC Decryption for CTL Payload Format
//!
//! This Rust library provides high-performance AES-256-CBC decryption for
//! Crisis Text Line's encrypted data format:
//!     aes256cbc#v0#{"iv":"<base64>","ct":"<base64>"}
//!
//! Performance optimizations:
//! - Zero-copy operations where possible
//! - Direct base64 decode to bytes
//! - Native AES-NI hardware acceleration
//! - Minimal allocations

use aes::Aes256;
use base64::{engine::general_purpose::STANDARD, Engine};
use cbc::{cipher::{BlockDecryptMut, KeyIvInit}, Decryptor};
use pyo3::prelude::*;
use pyo3::exceptions::PyValueError;
use serde_json::Value;

type Aes256CbcDec = Decryptor<Aes256>;

/// CTL payload prefix that identifies encrypted data
const CIPHER_PREFIX: &str = "aes256cbc#v0#";

/// Decrypt a CTL-formatted payload using AES-256-CBC.
#[pyfunction]
fn decrypt_ctl_payload(encrypted_payload: &str, encryption_key_hex: &str) -> PyResult<String> {
    // Handle empty/null
    if encrypted_payload.is_empty() {
        return Ok(String::new());
    }

    // Check for CTL prefix
    if !encrypted_payload.starts_with(CIPHER_PREFIX) {
        // Plaintext passthrough
        return Ok(encrypted_payload.to_string());
    }

    // Parse encryption key from hex
    let key_bytes = hex::decode(encryption_key_hex)
        .map_err(|e| PyValueError::new_err(format!("Invalid encryption key: {}", e)))?;
    
    if key_bytes.len() != 32 {
        return Err(PyValueError::new_err(format!(
            "Encryption key must be 32 bytes (256 bits), got {} bytes",
            key_bytes.len()
        )));
    }

    // Extract JSON payload after prefix
    let json_str = &encrypted_payload[CIPHER_PREFIX.len()..];
    
    // Parse JSON
    let json: Value = serde_json::from_str(json_str)
        .map_err(|_| PyValueError::new_err("JSONDecodeError: wrong value format"))?;

    // Extract IV and ciphertext
    let iv_b64 = json.get("iv")
        .and_then(|v| v.as_str())
        .ok_or_else(|| PyValueError::new_err("Exception: wrong json format, expected 'ct' & 'iv' keys"))?;
    
    let ct_b64 = json.get("ct")
        .and_then(|v| v.as_str())
        .ok_or_else(|| PyValueError::new_err("Exception: wrong json format, expected 'ct' & 'iv' keys"))?;

    // Decode base64
    let iv = STANDARD.decode(iv_b64)
        .map_err(|e| PyValueError::new_err(format!("Invalid IV base64: {}", e)))?;
    
    let mut ciphertext = STANDARD.decode(ct_b64)
        .map_err(|e| PyValueError::new_err(format!("Invalid ciphertext base64: {}", e)))?;

    // Verify IV is 16 bytes
    if iv.len() != 16 {
        return Err(PyValueError::new_err(format!(
            "IV must be 16 bytes, got {}",
            iv.len()
        )));
    }

    // Create decryptor
    let key: &[u8; 32] = key_bytes.as_slice().try_into()
        .map_err(|_| PyValueError::new_err("Invalid key length"))?;
    let iv_array: &[u8; 16] = iv.as_slice().try_into()
        .map_err(|_| PyValueError::new_err("Invalid IV length"))?;

    // Decrypt in-place
    let decryptor = Aes256CbcDec::new(key.into(), iv_array.into());
    let plaintext = decryptor.decrypt_padded_mut::<cipher::block_padding::Pkcs7>(&mut ciphertext)
        .map_err(|e| PyValueError::new_err(format!("Decryption failed: {}", e)))?;

    // Convert to UTF-8 string
    String::from_utf8(plaintext.to_vec())
        .map_err(|e| PyValueError::new_err(format!("UTF-8 decode error: {}", e)))
}

/// Python module definition
#[pymodule]
fn alchemy_crypto(_py: Python, m: &PyModule) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(decrypt_ctl_payload, m)?)?;
    Ok(())
}
