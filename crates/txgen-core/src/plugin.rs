use alloy_primitives::{Address, TxKind};
use eyre::{bail, ensure, Result};
use rand::{rngs::StdRng, Rng};
use std::sync::OnceLock;

use crate::{
    AccountManager, AccountRef, AddressPoolManager, ArtifactManager, GasConfig, NonceReservation,
    NonceReservationKind, NonceTracker, SelectMode,
};

/// Result of selecting a signer from a pool.
pub struct SelectedSigner {
    /// Signer address.
    pub address: Address,
    /// Pool name.
    pub pool: String,
    /// Index within the pool.
    pub index: usize,
}

/// One process's share of a workload that N generator processes produce in parallel.
///
/// Shard `I/N` signs only with its own contiguous slice of each account pool
/// selected with `select: random`, so sender nonces never cross processes, and
/// interleaves its consume-once uniqueness counters (`c * N + I`), so no two
/// shards emit the same expiring-nonce payload. Recipients and other values
/// still draw from the whole pool, so the combined mix matches one process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shard {
    index: usize,
    count: usize,
}

impl Shard {
    /// Shard `index` (0-based) of `count`.
    pub fn new(index: usize, count: usize) -> Result<Self> {
        ensure!(count > 0, "shard count must be at least 1");
        ensure!(index < count, "shard index {index} must be less than the shard count {count}");
        Ok(Self { index, count })
    }

    /// Parse `I/N`, such as `0/4`.
    pub fn parse(value: &str) -> Result<Self> {
        let Some((index, count)) = value.split_once('/') else {
            bail!("shard must be I/N, such as 0/4 (got '{value}')");
        };
        let index =
            index.trim().parse().map_err(|_| eyre::eyre!("invalid shard index in '{value}'"))?;
        let count =
            count.trim().parse().map_err(|_| eyre::eyre!("invalid shard count in '{value}'"))?;
        Self::new(index, count)
    }

    /// 0-based shard index.
    pub const fn index(&self) -> usize {
        self.index
    }

    /// Number of shards.
    pub const fn count(&self) -> usize {
        self.count
    }

    /// This shard's contiguous slice of `0..len`.
    pub fn slice(&self, len: usize) -> std::ops::Range<usize> {
        let bound = |shard: usize| {
            usize::try_from(len as u128 * shard as u128 / self.count as u128)
                .expect("slice bound fits in usize")
        };
        bound(self.index)..bound(self.index + 1)
    }

    /// Map a shard-local consume-once value to one no other shard produces.
    pub fn interleave(&self, local: u64) -> u64 {
        local
            .checked_mul(self.count as u64)
            .and_then(|value| value.checked_add(self.index as u64))
            .expect("sharded uniqueness counter overflowed u64")
    }
}

/// Context passed to plugins during transaction generation.
pub struct BuildContext<'a> {
    /// Chain ID for transaction signing.
    pub chain_id: u64,

    /// Default gas configuration.
    pub gas: &'a GasConfig,

    /// Account manager for signer access.
    pub accounts: &'a AccountManager,

    /// Destination-only address pool manager.
    pub address_pools: &'a AddressPoolManager,

    /// Artifact manager for ABI access.
    pub artifacts: &'a ArtifactManager,

    /// Nonce tracker for ordering.
    pub nonces: &'a mut NonceTracker,

    nonce_reservations: Vec<NonceReservation>,

    unique_nonce_hint: Option<u64>,
    dense_unique_nonce_hint: Option<u64>,
    defer_signing: bool,
    shard: Option<Shard>,

    /// Random number generator.
    pub rng: &'a mut StdRng,
}

fn empty_address_pools() -> &'static AddressPoolManager {
    static EMPTY_ADDRESS_POOLS: OnceLock<AddressPoolManager> = OnceLock::new();
    EMPTY_ADDRESS_POOLS.get_or_init(AddressPoolManager::empty)
}

impl<'a> BuildContext<'a> {
    /// Create a new build context with no destination-only address pools.
    pub fn new(
        chain_id: u64,
        gas: &'a GasConfig,
        accounts: &'a AccountManager,
        artifacts: &'a ArtifactManager,
        nonces: &'a mut NonceTracker,
        rng: &'a mut StdRng,
    ) -> Self {
        Self::new_with_address_pools(
            chain_id,
            gas,
            accounts,
            empty_address_pools(),
            artifacts,
            nonces,
            rng,
        )
    }

    /// Create a new build context with destination-only address pools.
    pub fn new_with_address_pools(
        chain_id: u64,
        gas: &'a GasConfig,
        accounts: &'a AccountManager,
        address_pools: &'a AddressPoolManager,
        artifacts: &'a ArtifactManager,
        nonces: &'a mut NonceTracker,
        rng: &'a mut StdRng,
    ) -> Self {
        Self {
            chain_id,
            gas,
            accounts,
            address_pools,
            artifacts,
            nonces,
            rng,
            nonce_reservations: Vec::new(),
            unique_nonce_hint: None,
            dense_unique_nonce_hint: None,
            defer_signing: false,
            shard: None,
        }
    }

    /// Generate only `shard`'s share: see [`Shard`]. A single shard (`0/1`) changes nothing.
    pub fn set_shard(&mut self, shard: Shard) {
        self.shard = (shard.count() > 1).then_some(shard);
    }

    /// The shard this context generates, when the workload is split across processes.
    pub const fn shard(&self) -> Option<Shard> {
        self.shard
    }

    /// Select deferred signing for adapters that support it.
    pub fn set_defer_signing(&mut self, defer_signing: bool) {
        self.defer_signing = defer_signing;
    }

    /// Whether the caller requested deferred signing.
    pub const fn defer_signing(&self) -> bool {
        self.defer_signing
    }

    /// Set a deterministic transaction identity for consume-once nonce reservations.
    ///
    /// Scenario execution uses this to decouple uniqueness from concurrent task
    /// scheduling. Adapters that do not use unique nonces ignore the hint.
    pub fn set_unique_nonce_hint(&mut self, hint: u64) {
        self.unique_nonce_hint = Some(hint);
    }

    /// Return the deterministic transaction identity, when the caller supplied one.
    pub fn unique_nonce_hint(&self) -> Option<u64> {
        self.unique_nonce_hint
    }

    /// Set a deterministic dense identity within an adapter-defined scenario group.
    ///
    /// Unlike [`Self::unique_nonce_hint`], this rank counts only submits in the
    /// same adapter uniqueness group and is suitable for finite key ranges.
    pub fn set_dense_unique_nonce_hint(&mut self, hint: u64) {
        self.dense_unique_nonce_hint = Some(hint);
    }

    /// Return the adapter-group-local deterministic identity, when available.
    pub fn dense_unique_nonce_hint(&self) -> Option<u64> {
        self.dense_unique_nonce_hint
    }

    /// Get the next nonce for a scheduling key.
    pub fn next_nonce(&mut self, key: [u8; 20]) -> u64 {
        let nonce = self.nonces.next(key);
        self.nonce_reservations.push(NonceReservation {
            key,
            nonce,
            kind: NonceReservationKind::Ordered,
        });
        nonce
    }

    /// Atomically consume a local uniqueness value without creating an ordering lane.
    ///
    /// This is for protocols whose replay protection permits independent
    /// transactions but still requires every signed payload to differ. The
    /// value is never rewound or reused after it has been handed out.
    pub fn next_unique_nonce(&mut self, key: [u8; 20]) -> u64 {
        let local = self.nonces.next(key);
        let nonce = self.shard.map_or(local, |shard| shard.interleave(local));
        self.nonce_reservations.push(NonceReservation {
            key,
            nonce,
            kind: NonceReservationKind::Unique,
        });
        nonce
    }

    /// Record an exact deterministic consume-once value.
    ///
    /// Callers must derive values from an injective transaction identity. The
    /// reservation is metadata for submission handling and never creates an
    /// ordering lane or rewinds a shared counter.
    pub fn reserve_unique_nonce(&mut self, key: [u8; 20], value: u64) {
        self.nonce_reservations.push(NonceReservation {
            key,
            nonce: value,
            kind: NonceReservationKind::Unique,
        });
    }

    /// Commit and return nonce values consumed since the previous drain.
    pub fn take_nonce_reservations(&mut self) -> Vec<NonceReservation> {
        std::mem::take(&mut self.nonce_reservations)
    }

    /// Rewind nonce values consumed since the previous drain.
    ///
    /// Reservations are unwound in reverse order so multiple uses of one lane
    /// are restored correctly. Returns false if external mutation made a
    /// reservation unsafe to rewind.
    pub fn rollback_nonce_reservations(&mut self) -> bool {
        let reservations = std::mem::take(&mut self.nonce_reservations);
        let mut restored = true;
        for reservation in reservations.into_iter().rev() {
            if reservation.kind == NonceReservationKind::Ordered {
                restored &= self.nonces.rewind(reservation.key, reservation.nonce);
            }
        }
        restored
    }

    /// Create a value resolver for this context.
    pub fn resolver(&mut self) -> crate::ValueResolver<'_> {
        crate::ValueResolver {
            accounts: self.accounts,
            address_pools: self.address_pools,
            rng: self.rng,
        }
    }

    /// Select a signer from a pool based on the account reference.
    pub fn select_signer(&mut self, from: &AccountRef) -> Result<SelectedSigner> {
        let index = match from.select {
            SelectMode::Random => {
                let len = self.accounts.get_pool(&from.pool)?.len();
                ensure!(len > 0, "account pool '{}' is empty", from.pool);
                match self.shard {
                    Some(shard) => {
                        let slice = shard.slice(len);
                        ensure!(
                            !slice.is_empty(),
                            "account pool '{}' has {len} account(s), fewer than the {} shards",
                            from.pool,
                            shard.count(),
                        );
                        self.rng.random_range(slice)
                    }
                    None => self.rng.random_range(0..len),
                }
            }
            SelectMode::Index(idx) => idx,
        };
        let address = self.accounts.get_by_index(&from.pool, index)?.address();
        Ok(SelectedSigner { address, pool: from.pool.clone(), index })
    }

    /// Encode a contract call definition into calldata.
    pub fn encode_call(&mut self, call_def: &crate::CallDef) -> Result<crate::EncodedCall> {
        let artifacts = self.artifacts;
        let mut resolver = self.resolver();
        call_def.encode(artifacts, &mut resolver)
    }

    /// Resolve an optional address to a transaction target.
    pub fn resolve_to(&mut self, to: &Option<crate::GenValue<Address>>) -> Result<TxKind> {
        match to {
            Some(gen_value) => {
                let mut resolver = self.resolver();
                let addr: Address = resolver.resolve_gen(gen_value)?;
                Ok(TxKind::Call(addr))
            }
            None => Ok(TxKind::Create),
        }
    }

    /// Resolve a generator value to its concrete type.
    pub fn resolve_value<T: Clone + serde::de::DeserializeOwned + crate::FromGenerator>(
        &mut self,
        value: &crate::GenValue<T>,
    ) -> Result<T> {
        let mut resolver = self.resolver();
        resolver.resolve_gen(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AccountPoolDef;
    use rand::SeedableRng;
    use std::collections::HashMap;

    #[test]
    fn test_select_signer_by_index() {
        let pool_def = AccountPoolDef {
            mnemonic: "test test test test test test test test test test test junk".into(),
            index: None,
            range: Some([0, 3]),
        };
        let accounts =
            AccountManager::from_spec(&HashMap::from([("default".to_string(), pool_def)])).unwrap();
        let gas = GasConfig::default();
        let artifacts = ArtifactManager::empty();
        let mut nonces = NonceTracker::new();
        let mut rng = StdRng::seed_from_u64(42);

        let mut ctx = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);

        let account_ref = AccountRef { pool: "default".into(), select: SelectMode::Index(1) };
        let selected = ctx.select_signer(&account_ref).unwrap();
        assert_eq!(selected.index, 1);
        assert_eq!(selected.pool, "default");

        let expected = accounts.get_by_index("default", 1).unwrap().address();
        assert_eq!(selected.address, expected);
    }

    #[test]
    fn test_select_signer_random() {
        let pool_def = AccountPoolDef {
            mnemonic: "test test test test test test test test test test test junk".into(),
            index: None,
            range: Some([0, 3]),
        };
        let accounts =
            AccountManager::from_spec(&HashMap::from([("default".to_string(), pool_def)])).unwrap();
        let gas = GasConfig::default();
        let artifacts = ArtifactManager::empty();
        let mut nonces = NonceTracker::new();
        let mut rng = StdRng::seed_from_u64(42);

        let mut ctx = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);

        let account_ref = AccountRef { pool: "default".into(), select: SelectMode::Random };
        let selected = ctx.select_signer(&account_ref).unwrap();
        assert_eq!(selected.pool, "default");
        assert!(selected.index < 3);
    }

    #[test]
    fn test_shard_parse_and_slices_cover_pool() {
        assert_eq!(Shard::parse("2/4").unwrap(), Shard::new(2, 4).unwrap());
        assert!(Shard::parse("4/4").is_err());
        assert!(Shard::parse("0/0").is_err());
        assert!(Shard::parse("1").is_err());
        let slices: Vec<_> = (0..3).map(|i| Shard::new(i, 3).unwrap().slice(1000)).collect();
        assert_eq!(slices, vec![0..333, 333..666, 666..1000]);
    }

    #[test]
    fn test_sharded_signers_and_unique_nonces_are_disjoint() {
        let pool_def = AccountPoolDef {
            mnemonic: "test test test test test test test test test test test junk".into(),
            index: None,
            range: Some([0, 8]),
        };
        let accounts =
            AccountManager::from_spec(&HashMap::from([("default".to_string(), pool_def)])).unwrap();
        let gas = GasConfig::default();
        let artifacts = ArtifactManager::empty();
        let account_ref = AccountRef { pool: "default".into(), select: SelectMode::Random };
        let mut seen_nonces = std::collections::HashSet::new();
        for index in 0..4 {
            let shard = Shard::new(index, 4).unwrap();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(42);
            let mut ctx = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);
            ctx.set_shard(shard);
            for _ in 0..64 {
                let selected = ctx.select_signer(&account_ref).unwrap();
                assert!(shard.slice(8).contains(&selected.index));
                assert!(seen_nonces.insert(ctx.next_unique_nonce([7; 20])));
            }
        }
    }

    #[test]
    fn test_shard_rejects_pool_smaller_than_shard_count() {
        let pool_def = AccountPoolDef {
            mnemonic: "test test test test test test test test test test test junk".into(),
            index: None,
            range: Some([0, 2]),
        };
        let accounts =
            AccountManager::from_spec(&HashMap::from([("default".to_string(), pool_def)])).unwrap();
        let gas = GasConfig::default();
        let artifacts = ArtifactManager::empty();
        let mut nonces = NonceTracker::new();
        let mut rng = StdRng::seed_from_u64(42);
        let mut ctx = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);
        ctx.set_shard(Shard::new(0, 3).unwrap());
        let account_ref = AccountRef { pool: "default".into(), select: SelectMode::Random };
        assert!(ctx.select_signer(&account_ref).is_err());
    }
}
