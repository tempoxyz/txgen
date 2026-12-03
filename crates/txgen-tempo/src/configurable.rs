//! Configurable account (TIP-1190) senders: a 2-of-2 account owned by the selected secp256k1
//! signer and a second owner derived from it (secp256k1, SLH-DSA-SHA2-128s or
//! SLH-DSA-SHAKE-256s). Every transaction carries both owner approvals.

use alloy_eips::eip2718::Encodable2718;
use alloy_primitives::{keccak256, Address, Bytes, B256, B512};
use alloy_signer::SignerSync;
use eyre::{Result, WrapErr};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tempo_alloy::rpc::TempoTransactionRequest;
use tempo_primitives::{
    crypto::{slh_dsa_128s_message, slh_dsa_256s_message},
    transaction::{
        configurable_account_digest, derive_slh_dsa_128s_address, derive_slh_dsa_256s_owner_id,
        AccountConfig, ConfigurableAccountConfig, ConfigurableAccountConfigV1,
        ConfigurableAccountOwner, ConfigurableAccountOwnerV1, ConfigurableAccountSignature,
        PrimitiveSignature, SlhDsa128sSignature, SlhDsa256sSignature,
    },
    TempoSignature, TempoTxEnvelope,
};
use txgen_core::{EcdsaSigner, GeneratedTx, SchedulingKey, TxPhase};

/// The second owner of a configurable account sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecondOwnerKind {
    Secp256k1,
    SlhDsa128s,
    SlhDsa256s,
}

impl SecondOwnerKind {
    pub fn from_env() -> Option<Self> {
        match std::env::var("TXGEN_CONFIGURABLE_SECOND_OWNER").ok()?.as_str() {
            "secp256k1" => Some(Self::Secp256k1),
            "slh_dsa_128s" => Some(Self::SlhDsa128s),
            "slh_dsa_256s" => Some(Self::SlhDsa256s),
            _ => None,
        }
    }
}

enum SecondOwner {
    Secp256k1(EcdsaSigner),
    SlhDsa128s { secret_key: [u8; 64], public_key: B256 },
    SlhDsa256s { secret_key: [u8; 128], public_key: B512 },
}

impl SecondOwner {
    fn derive(kind: SecondOwnerKind, owner: &EcdsaSigner) -> Self {
        let seed = |label: &[u8], index: u8| {
            keccak256([label, owner.to_bytes().as_slice(), &[index]].concat())
        };
        match kind {
            SecondOwnerKind::Secp256k1 => {
                Self::Secp256k1(EcdsaSigner::from_bytes(&seed(b"txgen:secp256k1", 0)).unwrap())
            }
            SecondOwnerKind::SlhDsa128s => {
                let mut sk_seed = [0u8; 48];
                sk_seed[..32].copy_from_slice(seed(b"txgen:slh-128s", 0).as_slice());
                sk_seed[32..].copy_from_slice(&seed(b"txgen:slh-128s", 1)[..16]);
                let (mut secret_key, mut public_key) = ([0u8; 64], [0u8; 32]);
                slhdsa::sha2_128s::keygen(&sk_seed, &mut secret_key, &mut public_key);
                Self::SlhDsa128s { secret_key, public_key: public_key.into() }
            }
            SecondOwnerKind::SlhDsa256s => {
                // Owner IDs starting with twelve zero bytes are reserved: retry the seed.
                for attempt in 0u8.. {
                    let mut sk_seed = [0u8; 96];
                    for (i, chunk) in sk_seed.chunks_mut(32).enumerate() {
                        chunk.copy_from_slice(
                            seed(b"txgen:slh-256s", attempt.wrapping_mul(3) + i as u8).as_slice(),
                        );
                    }
                    let (mut secret_key, mut public_key) = ([0u8; 128], [0u8; 64]);
                    slhdsa::shake_256s::keygen(&sk_seed, &mut secret_key, &mut public_key);
                    let public_key = B512::from(public_key);
                    if derive_slh_dsa_256s_owner_id(&public_key).is_some() {
                        return Self::SlhDsa256s { secret_key, public_key };
                    }
                }
                unreachable!()
            }
        }
    }

    fn owner_id(&self) -> B256 {
        match self {
            Self::Secp256k1(signer) => signer.address().into_word(),
            Self::SlhDsa128s { public_key, .. } => {
                derive_slh_dsa_128s_address(public_key).into_word()
            }
            Self::SlhDsa256s { public_key, .. } => {
                derive_slh_dsa_256s_owner_id(public_key).expect("checked at derivation")
            }
        }
    }

    fn sign(&self, digest: B256) -> Result<PrimitiveSignature> {
        Ok(match self {
            Self::Secp256k1(signer) => {
                PrimitiveSignature::Secp256k1(signer.sign_hash_sync(&digest)?)
            }
            Self::SlhDsa128s { secret_key, public_key } => {
                let addrnd: [u8; 16] = public_key[..16].try_into().unwrap();
                let signature = slhdsa::sha2_128s::slh_sign_internal(
                    &slh_dsa_128s_message(digest.as_slice()),
                    secret_key,
                    &addrnd,
                );
                PrimitiveSignature::SlhDsa128s(SlhDsa128sSignature {
                    public_key: *public_key,
                    signature: signature.into(),
                })
            }
            Self::SlhDsa256s { secret_key, public_key } => {
                let addrnd: [u8; 32] = public_key[..32].try_into().unwrap();
                let signature = slhdsa::shake_256s::slh_sign_internal(
                    &slh_dsa_256s_message(digest.as_slice()),
                    secret_key,
                    &addrnd,
                );
                PrimitiveSignature::SlhDsa256s(SlhDsa256sSignature {
                    public_key: *public_key,
                    signature: signature.into(),
                })
            }
        })
    }
}

/// A configurable account sender: its address, configuration and both owners.
pub struct ConfigurableSender {
    pub account: Address,
    config: AccountConfig,
    primary: EcdsaSigner,
    second: SecondOwner,
}

impl ConfigurableSender {
    pub fn derive(kind: SecondOwnerKind, primary: &EcdsaSigner) -> Self {
        let second = SecondOwner::derive(kind, primary);
        let salt = B256::repeat_byte(0x7e);
        let config: AccountConfig = match kind {
            SecondOwnerKind::SlhDsa256s => {
                let mut owners = [primary.address().into_word(), second.owner_id()]
                    .map(|owner_id| ConfigurableAccountOwnerV1 { owner_id, weight: 1 });
                owners.sort_by_key(|owner| owner.owner_id);
                ConfigurableAccountConfigV1 {
                    salt,
                    version: 0,
                    threshold: 2,
                    owners: owners.to_vec(),
                }
                .into()
            }
            _ => {
                let mut owners = [primary.address(), Address::from_word(second.owner_id())]
                    .map(|owner| ConfigurableAccountOwner { owner, weight: 1 });
                owners.sort_by_key(|owner| owner.owner);
                ConfigurableAccountConfig {
                    salt,
                    version: 0,
                    threshold: 2,
                    owners: owners.to_vec(),
                }
                .into()
            }
        };
        let account = config.derive_account().expect("valid 2-of-2 configuration");
        Self { account, config, primary: primary.clone(), second }
    }

    fn signature(&self, inner_digest: B256) -> Result<TempoSignature> {
        let digest = configurable_account_digest(inner_digest, self.account, self.config.version());
        let mut approvals = vec![
            (
                self.primary.address().into_word(),
                PrimitiveSignature::Secp256k1(self.primary.sign_hash_sync(&digest)?),
            ),
            (self.second.owner_id(), self.second.sign(digest)?),
        ];
        approvals.sort_by_key(|(owner, _)| *owner);
        Ok(TempoSignature::ConfigurableAccount(
            ConfigurableAccountSignature::try_new(
                self.account,
                self.config.clone(),
                approvals.into_iter().map(|(_, signature)| signature).collect(),
            )
            .map_err(|error| eyre::eyre!("configurable account signature: {error:?}"))?,
        ))
    }
}

/// Derived senders, keyed by owner address: SLH-DSA key generation is too slow to repeat.
#[derive(Default)]
pub struct ConfigurableSenders(Mutex<HashMap<(Address, SecondOwnerKind), Arc<ConfigurableSender>>>);

impl ConfigurableSenders {
    pub fn get(&self, kind: SecondOwnerKind, primary: &EcdsaSigner) -> Arc<ConfigurableSender> {
        let key = (primary.address(), kind);
        if let Some(sender) = self.0.lock().unwrap().get(&key) {
            return sender.clone();
        }
        let sender = Arc::new(ConfigurableSender::derive(kind, primary));
        self.0.lock().unwrap().entry(key).or_insert(sender).clone()
    }
}

pub fn sign_configurable_request(
    name: String,
    phase: TxPhase,
    request: TempoTransactionRequest,
    sender: &ConfigurableSender,
    key: [u8; 20],
    inclusion_keys: Vec<SchedulingKey>,
) -> Result<GeneratedTx> {
    let tx = request
        .build_aa()
        .map_err(|e| eyre::eyre!("failed to build AA tx from template '{name}': {e}"))?;
    let signature = sender.signature(tx.signature_hash()).wrap_err_with(|| {
        format!("failed to sign configurable account tx from template '{name}'")
    })?;
    let envelope = TempoTxEnvelope::AA(tx.into_signed(signature));
    Ok(GeneratedTx {
        depends_on: Vec::new(),
        phase,
        id: Some(name),
        raw: Bytes::from(envelope.encoded_2718()),
        late_sign: None,
        sender: Some(sender.account),
        submission_keys: vec![SchedulingKey::from(key)],
        inclusion_keys,
    })
}
