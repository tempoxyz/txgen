//! Deferred signing for Tempo expiring-nonce transactions.

use alloy_consensus::SignableTransaction;
use alloy_eips::eip2718::Encodable2718;
use alloy_network::{NetworkTransactionBuilder, TxSignerSync};
use alloy_primitives::{keccak256, Bytes};
use alloy_rlp::{Encodable, Header};
use alloy_signer::SignerSync;
use eyre::{bail, Result, WrapErr};
use rand::{rngs::StdRng, RngCore, SeedableRng};
use serde::{Deserialize, Serialize};
use std::{
    num::NonZeroU64,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};
use tempo_alloy::rpc::TempoTransactionRequest;
use tempo_primitives::TempoTxEnvelope;
use txgen_core::{AccountManager, LateSignSpec, WorkloadSpec};

/// Longest expiring-nonce validity window accepted on every Tempo hardfork.
///
/// tempo-primitives no longer exports this limit: it is hardfork-dependent
/// (`TempoHardfork::expiring_nonce_max_expiry_secs`, 300s from T11). Keep the
/// pre-T11 bound so signed payloads stay valid on any network.
const TEMPO_EXPIRING_NONCE_MAX_EXPIRY_SECS: u64 = 30;

// Keep these wire constants in sync with Tempo's benchmark envelope.
const PADDED_SIGNATURE_TYPE: u8 = 0xff;
const PADDED_SIGNATURE_BYTES: usize = 7 * 1024;
const SECP256K1_BYTES: usize = 65;
const TEMPO_TX_TYPE: u8 = 0x76;
pub(crate) const PADDED_BENCHMARK_CHAIN_ID: u64 = 42429;

/// Discriminator for relative Tempo expiring-nonce signing.
pub const FORMAT_TEMPO_EXPIRING_RELATIVE: &str = "tempo_expiring_relative";

/// Stable reference to an account in a workload account pool.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SignerLocator {
    /// Account pool name.
    pub pool: String,
    /// Index within the pool.
    pub index: usize,
}

/// Payload for a Tempo transaction whose `valid_before` is assigned at send time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TempoExpiringPayload {
    /// Sender account.
    pub signer: SignerLocator,
    /// Optional fee payer account.
    #[serde(default)]
    pub sponsor: Option<SignerLocator>,
    /// Relative validity window in seconds.
    pub valid_for_secs: u64,
    /// Replace the outer secp256k1 signature with its benchmark wire form.
    #[serde(default, skip_serializing_if = "is_false")]
    pub(crate) padded_signature: bool,
    /// Fully resolved request, excluding the final validity timestamp and signatures.
    pub request: TempoTransactionRequest,
}

impl TempoExpiringPayload {
    /// Wrap this payload for transport through the generic output format.
    pub fn into_spec(self) -> Result<LateSignSpec> {
        Ok(LateSignSpec {
            format: FORMAT_TEMPO_EXPIRING_RELATIVE.to_string(),
            payload: serde_json::to_value(self)?,
        })
    }

    /// Decode a Tempo payload from the generic envelope.
    pub fn from_spec(spec: &LateSignSpec) -> Result<Self> {
        if spec.format != FORMAT_TEMPO_EXPIRING_RELATIVE {
            bail!(
                "expected late-sign format `{FORMAT_TEMPO_EXPIRING_RELATIVE}`, got `{}`",
                spec.format
            );
        }
        Ok(serde_json::from_value(spec.payload.clone())?)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Signer used by bench for deferred Tempo transactions.
pub struct TempoLateSigner {
    accounts: AccountManager,
}

impl TempoLateSigner {
    /// Build a signer from a loaded workload specification.
    pub fn from_spec(spec: &WorkloadSpec) -> Result<Self> {
        Ok(Self { accounts: AccountManager::from_spec(&spec.accounts)? })
    }

    /// Build a signer from a workload YAML file.
    pub fn from_workload_file(path: &Path) -> Result<Self> {
        let spec = WorkloadSpec::load(path)
            .wrap_err_with(|| format!("failed to load workload spec: {}", path.display()))?;
        Self::from_spec(&spec)
    }
}

impl bench_core::LateSigner for TempoLateSigner {
    fn sign(&self, spec: &LateSignSpec) -> Result<Bytes> {
        sign_tempo_expiring(&TempoExpiringPayload::from_spec(spec)?, &self.accounts)
    }
}

/// Materialize and sign a Tempo expiring-nonce transaction.
pub fn sign_tempo_expiring(
    payload: &TempoExpiringPayload,
    accounts: &AccountManager,
) -> Result<Bytes> {
    let mut request = payload.request.clone();
    request.set_valid_before(valid_before_from_now(payload.valid_for_secs)?);

    let signer = accounts.get_by_index(&payload.signer.pool, payload.signer.index)?;
    let sender = signer.address();
    if let Some(sponsor) = &payload.sponsor {
        let transaction = request
            .clone()
            .build_aa()
            .map_err(|error| eyre::eyre!("failed to build Tempo tx for sponsorship: {error}"))?;
        let sponsor = accounts.get_by_index(&sponsor.pool, sponsor.index)?;
        request.set_fee_payer_signature(
            sponsor.sign_hash_sync(&transaction.fee_payer_signature_hash(sender))?,
        );
    }

    let mut unsigned = request
        .build_unsigned()
        .map_err(|error| eyre::eyre!("failed to build Tempo unsigned tx: {error}"))?;
    let signature = signer
        .sign_transaction_sync(&mut unsigned)
        .map_err(|error| eyre::eyre!("failed to sign Tempo tx: {error}"))?;
    let envelope = TempoTxEnvelope::from(unsigned.into_signed(signature));
    let encoded = envelope.encoded_2718();
    if payload.padded_signature {
        pad_signature(&encoded)
    } else {
        Ok(Bytes::from(encoded))
    }
}

/// The envelope ends with its outer signature string. Only this string and the two RLP lengths
/// change; the signing payload stays byte-for-byte identical.
fn pad_signature(raw: &[u8]) -> Result<Bytes> {
    let (tx, signature) = split_signature(raw, SECP256K1_BYTES)
        .ok_or_else(|| eyre::eyre!("expected an ordinary secp256k1 Tempo transaction"))?;
    let mut padded = vec![0; PADDED_SIGNATURE_BYTES];
    padded[0] = PADDED_SIGNATURE_TYPE;
    padded[1..1 + SECP256K1_BYTES].copy_from_slice(signature);
    StdRng::from_seed(keccak256(signature).0).fill_bytes(&mut padded[1 + SECP256K1_BYTES..]);
    Ok(encode(tx, &padded))
}

/// Strips the benchmark extension for the load generator's validity tracker. This never changes
/// what is submitted on the wire.
pub(crate) fn unpad_signature(raw: &[u8]) -> Option<Bytes> {
    if raw.len() <= PADDED_SIGNATURE_BYTES {
        return None;
    }
    let (tx, signature) = split_signature(raw, PADDED_SIGNATURE_BYTES)?;
    if signature[0] != PADDED_SIGNATURE_TYPE {
        return None;
    }
    Some(encode(tx, &signature[1..1 + SECP256K1_BYTES]))
}

fn split_signature(raw: &[u8], size: usize) -> Option<(&[u8], &[u8])> {
    let (&tx_type, mut body) = raw.split_first()?;
    if tx_type != TEMPO_TX_TYPE {
        return None;
    }
    let list = Header::decode_bytes(&mut body, true).ok()?;
    if !body.is_empty() {
        return None;
    }
    let signature_len = Header { list: false, payload_length: size }.length_with_payload();
    let (tx, mut sig) = list.split_at_checked(list.len().checked_sub(signature_len)?)?;
    let signature = Header::decode_bytes(&mut sig, false).ok()?;
    (signature.len() == size && sig.is_empty()).then_some((tx, signature))
}

fn encode(tx: &[u8], signature: &[u8]) -> Bytes {
    let header = Header { list: true, payload_length: tx.len() + signature.length() };
    let mut out = Vec::with_capacity(1 + header.length_with_payload());
    out.push(TEMPO_TX_TYPE);
    header.encode(&mut out);
    out.extend_from_slice(tx);
    signature.encode(&mut out);
    out.into()
}

pub(crate) fn validate_valid_for_secs(valid_for_secs: u64) -> Result<()> {
    if valid_for_secs == 0 || valid_for_secs > TEMPO_EXPIRING_NONCE_MAX_EXPIRY_SECS {
        bail!(
            "Tempo expiring transactions require `valid_for_secs` in the range 1..={TEMPO_EXPIRING_NONCE_MAX_EXPIRY_SECS}"
        );
    }
    Ok(())
}

/// Validate `valid_for_secs` and add it to the current Unix time.
pub(crate) fn valid_before_from_now(valid_for_secs: u64) -> Result<NonZeroU64> {
    validate_valid_for_secs(valid_for_secs)?;
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .wrap_err("system clock is before the Unix epoch")?
        .as_secs()
        .checked_add(valid_for_secs)
        .and_then(NonZeroU64::new)
        .ok_or_else(|| eyre::eyre!("Tempo expiring `valid_before` overflowed Unix time"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padding_is_exact_deterministic_and_preserves_the_inner_signature() {
        let raw = encode(&[0xc0, 0x80], &[0xab; SECP256K1_BYTES]);
        let padded = pad_signature(&raw).unwrap();
        let (body, sig) = split_signature(&padded, PADDED_SIGNATURE_BYTES).unwrap();
        assert_eq!(body, [0xc0, 0x80]);
        assert_eq!(sig[0], PADDED_SIGNATURE_TYPE);
        assert_eq!(sig.len(), 7168);
        assert_eq!(unpad_signature(&padded), Some(raw.clone()));
        assert_eq!(pad_signature(&raw).unwrap(), padded);
        assert!(unpad_signature(&raw).is_none());
    }
}
