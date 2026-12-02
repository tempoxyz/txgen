use alloy_consensus::{SignableTransaction, Signed};
use alloy_dyn_abi::{DynSolType, DynSolValue};
use alloy_eips::eip2718::Encodable2718;
use alloy_network::{
    AnyNetwork, Network, NetworkTransactionBuilder, TransactionBuilder, TxSignerSync,
};
use alloy_primitives::{keccak256, Address, Bytes, TxKind, B256, U256};
use alloy_provider::{DynProvider, Provider};
use clap::{ArgGroup, Args};
use eyre::{bail, Result, WrapErr};
use futures::{stream, StreamExt};
use rand::{rngs::StdRng, Rng, SeedableRng};
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    io::Write,
    path::PathBuf,
    sync::mpsc,
    time::{Duration, Instant},
};
use txgen_core::{
    dedup_scheduling_keys, merge_yaml, AbiValuesDef, AccountManager, AddressPoolManager,
    ArtifactManager, BuildContext, EcdsaSigner, GeneratedTx, LateSignSpec, MixItem, NdjsonWriter,
    NonceTracker, SchedulingKey, SequenceBinding, SetupStep, Shard, TxPhase, WorkloadSpec,
};

const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(5);
const GAS_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);
/// Entries per gas refresh. Building a probe copies the nonce tracker, so building every probe of
/// a large mix at once paused generation for seconds; a pass goes through the mix this many at a
/// time instead.
const GAS_SAMPLE_BATCH: usize = 64;
const NONCE_FETCH_CONCURRENCY: usize = 32;

#[derive(Args)]
#[command(group(
    ArgGroup::new("limit")
        .required(true)
        .multiple(true)
        .args(["count", "duration"])
))]
pub struct GenerateArgs {
    /// Workload spec file (YAML)
    #[arg(short, long)]
    pub spec: PathBuf,

    /// Number of transactions to generate
    #[arg(short = 'n', long)]
    pub count: Option<u64>,

    /// Maximum workload generation duration.
    ///
    /// The timer starts after setup transactions are emitted. Txgen checks the
    /// deadline before starting each workload item, so transaction sequences
    /// are never emitted partially.
    #[arg(long, value_parser = humantime::parse_duration)]
    pub duration: Option<Duration>,

    /// Output file (default: stdout)
    #[arg(short, long)]
    pub output: Option<PathBuf>,

    /// RPC endpoint URL (to fetch current nonces from chain)
    #[arg(long)]
    pub rpc: Option<String>,

    /// RNG seed for reproducibility
    #[arg(long)]
    pub seed: Option<u64>,

    /// Number of worker threads used to sign and encode workload transactions.
    #[arg(long, visible_alias = "workers", default_value_t = 2)]
    pub signing_workers: usize,

    /// Generate only shard I of N (0-based, such as 0/4), so N processes with the
    /// same spec and seed produce one workload in parallel.
    ///
    /// One process prepares transactions on a single thread, which caps its rate
    /// whatever --signing-workers is. Each shard signs only with its own slice of
    /// every `select: random` account pool (so per-account nonces stay in one
    /// process), uses its own RNG stream, and keeps expiring-nonce payloads unique
    /// across shards. Recipients still come from the whole pool. Accounts chosen
    /// with `select: {index}` are not split. Specs with setup steps need
    /// --setup-state-in: run setup once, unsharded, first.
    #[arg(long, value_parser = Shard::parse)]
    pub shard: Option<Shard>,

    /// Emit deferred-signing envelopes instead of signed workload transactions.
    ///
    /// The output must be consumed by a sender configured with the matching
    /// network-specific signing key material.
    #[arg(long)]
    pub defer_signing: bool,

    /// Save setup bindings for a separate workload run. Requires --count 0.
    #[arg(long, conflicts_with = "setup_state_in")]
    pub setup_state_out: Option<PathBuf>,

    /// Reuse bindings from a successfully submitted setup run without emitting
    /// setup again. Fetches current workload nonces using --rpc.
    #[arg(long, requires = "rpc", conflicts_with = "setup_state_out")]
    pub setup_state_in: Option<PathBuf>,

    /// Interpret mix weights as gas shares, sampling each workload item every 10s.
    /// Setup must be confirmed before workload generation starts.
    #[arg(long, requires = "rpc")]
    pub gas_weighted_mix: bool,
}

// ---------------------------------------------------------------------------
// GenerateContext — bundles common setup for generation
// ---------------------------------------------------------------------------

pub struct GenerateContext {
    spec: WorkloadSpec,
    accounts: AccountManager,
    address_pools: AddressPoolManager,
    artifacts: ArtifactManager,
    nonces: NonceTracker,
    rng: StdRng,
    limit: GenerationLimit,
    signing_workers: usize,
    shard: Option<Shard>,
    defer_signing: bool,
    setup_state_in: Option<SetupState>,
    setup_state_out: Option<PathBuf>,
    gas_sample_rpc: Option<String>,
}

impl GenerateContext {
    pub fn from_args(args: &GenerateArgs) -> Result<Self> {
        if args.signing_workers == 0 {
            bail!("--signing-workers must be at least 1");
        }

        let spec = WorkloadSpec::load(&args.spec)
            .wrap_err_with(|| format!("failed to load spec: {}", args.spec.display()))?;
        if args.setup_state_out.is_some() && args.count != Some(0) {
            bail!("--setup-state-out requires --count 0; submit setup successfully before generating workload");
        }
        if args.gas_weighted_mix &&
            args.count != Some(0) &&
            spec.setup.as_ref().is_some_and(|setup| !setup.steps.is_empty()) &&
            args.setup_state_in.is_none()
        {
            bail!("gas-weighted generation requires confirmed setup via --setup-state-in");
        }
        let setup_state_in = args
            .setup_state_in
            .as_ref()
            .map(|path| {
                let state: SetupState = serde_json::from_reader(std::fs::File::open(path)?)?;
                state.validate(&spec)?;
                Ok::<_, eyre::Report>(state)
            })
            .transpose()
            .wrap_err("failed to load setup state")?;
        let base_path = args.spec.parent().unwrap_or_else(|| std::path::Path::new("."));
        let accounts = AccountManager::from_spec(&spec.accounts)?;
        let address_pools = AddressPoolManager::from_spec(&spec.address_pools)?;
        let artifacts = ArtifactManager::load(&spec.artifacts, base_path)?;
        let nonces = NonceTracker::new();
        let shard = args.shard.filter(|shard| shard.count() > 1);
        if shard.is_some() {
            if args.setup_state_out.is_some() {
                bail!("--shard cannot save setup state; run setup once, unsharded, first");
            }
            if spec.setup.as_ref().is_some_and(|setup| !setup.steps.is_empty()) &&
                setup_state_in.is_none()
            {
                bail!("--shard needs --setup-state-in for a spec with setup steps; run setup once, unsharded, first");
            }
        }
        let rng = match (args.seed, shard) {
            // Each shard draws its own stream; shard 0/1 keeps the unsharded sequence.
            (Some(seed), Some(shard)) => StdRng::seed_from_u64(
                seed ^ (shard.index() as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15),
            ),
            (Some(seed), None) => StdRng::seed_from_u64(seed),
            (None, _) => StdRng::from_os_rng(),
        };
        let limit = GenerationLimit { count: args.count, duration: args.duration };
        Ok(Self {
            spec,
            accounts,
            address_pools,
            artifacts,
            nonces,
            rng,
            limit,
            signing_workers: args.signing_workers,
            shard,
            defer_signing: args.defer_signing,
            setup_state_in,
            setup_state_out: args.setup_state_out.clone(),
            gas_sample_rpc: args.gas_weighted_mix.then(|| args.rpc.clone()).flatten(),
        })
    }

    /// Borrow spec, accounts, and nonces simultaneously for prefetching.
    pub fn prefetch_state(&mut self) -> (&WorkloadSpec, &AccountManager, &mut NonceTracker) {
        (&self.spec, &self.accounts, &mut self.nonces)
    }
}

// ---------------------------------------------------------------------------
// NetworkAdapter trait — implemented by per-network binaries
// ---------------------------------------------------------------------------

/// Output from [`NetworkAdapter::build_request`].
pub struct TxRequest<R, C = ()> {
    /// The network-specific transaction request.
    pub request: R,
    /// Signer pool name.
    pub signer_pool: String,
    /// Signer index within the pool.
    pub signer_index: usize,
    /// Scheduling key (e.g. sender address or hash of sender+nonce_key).
    pub key: [u8; 20],
    /// State the signing worker needs in addition to the selected account.
    ///
    /// Most adapters use `()`. Tempo keychain auth uses this to carry the
    /// access-key signer and authorized user address without adding
    /// Tempo-specific branches to the generic generation loop.
    pub sign_context: C,
    /// Optional opaque instructions for signing at submission time.
    pub late_sign: Option<LateSignSpec>,
}

/// One network-adapter template materialized, signed, and ready for submission.
///
/// This is the reusable online counterpart to the NDJSON generation path. It
/// deliberately contains no signer material and is safe to pass to reporting
/// and submission layers.
#[derive(Debug)]
pub struct MaterializedTx {
    /// Signed transaction plus scheduling metadata used by bench senders.
    pub generated: GeneratedTx,
    /// Sender selected while materializing the template.
    pub sender: Address,
    /// Hash of the signed EIP-2718 payload, or zero until a deferred payload is signed.
    pub tx_hash: B256,
    /// Nonce populated by the adapter, when present.
    pub nonce: Option<u64>,
    /// Tracker entries consumed while building this transaction.
    pub nonce_reservations: Vec<txgen_core::NonceReservation>,
    /// Contract creation address, when the request creates a contract and has a nonce.
    pub created_address: Option<Address>,
}

/// Adapter request and nonce reservations prepared before final transaction signing.
pub(crate) struct PreparedMaterializedTx<A: NetworkAdapter> {
    name: String,
    phase: TxPhase,
    tx_req: AdapterTxRequest<A>,
    signer: EcdsaSigner,
    inclusion_keys: Vec<SchedulingKey>,
    sender: Address,
    nonce: Option<u64>,
    nonce_reservations: Vec<txgen_core::NonceReservation>,
    created_address: Option<Address>,
}

impl<A: NetworkAdapter> PreparedMaterializedTx<A> {
    pub(crate) fn nonce_reservations(&self) -> &[txgen_core::NonceReservation] {
        &self.nonce_reservations
    }

    pub(crate) fn scheduling_keys(&self) -> BTreeSet<[u8; 20]> {
        std::iter::once(self.tx_req.key)
            .chain(self.inclusion_keys.iter().map(|key| key.into_inner()))
            .collect()
    }
}

/// Setup transactions and substitutions materialized from one workload spec.
pub struct MaterializedSetup {
    /// Signed setup transactions in workload order.
    pub transactions: Vec<GeneratedTx>,
    bindings: std::collections::HashMap<String, ResolvedBinding>,
}

impl MaterializedSetup {
    /// Resolve `chain_id` and `setup.<step>.*` references in a transaction template.
    pub fn resolve_template(&self, value: serde_yaml::Value) -> Result<serde_yaml::Value> {
        substitute_vars(value, &self.bindings)
    }
}

/// Converts an adapter-built request into the raw transaction emitted by txgen.
///
/// The default implementation signs with the selected account. Adapters can
/// carry request-local context when the final signature is not the network's
/// standard account signature, such as Tempo keychain access-key signing.
pub trait RequestSignContext<N: Network>: Send + 'static {
    /// Sign and encode one request with its scheduling metadata.
    fn sign_request(
        self,
        name: String,
        phase: TxPhase,
        request: <N as Network>::TransactionRequest,
        signer: EcdsaSigner,
        key: [u8; 20],
        inclusion_keys: Vec<SchedulingKey>,
    ) -> Result<GeneratedTx>
    where
        <N as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
        <N as Network>::TxEnvelope: From<Signed<<N as Network>::UnsignedTx>> + Encodable2718;
}

impl<N: Network> RequestSignContext<N> for () {
    fn sign_request(
        self,
        name: String,
        phase: TxPhase,
        request: <N as Network>::TransactionRequest,
        signer: EcdsaSigner,
        key: [u8; 20],
        inclusion_keys: Vec<SchedulingKey>,
    ) -> Result<GeneratedTx>
    where
        <N as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
        <N as Network>::TxEnvelope: From<Signed<<N as Network>::UnsignedTx>> + Encodable2718,
    {
        sign_standard_request::<N>(name, phase, request, signer, key, inclusion_keys)
    }
}

/// Sign and encode a request with the network's standard secp256k1 transaction signature.
pub fn sign_standard_request<N: Network>(
    name: String,
    phase: TxPhase,
    request: <N as Network>::TransactionRequest,
    signer: EcdsaSigner,
    key: [u8; 20],
    inclusion_keys: Vec<SchedulingKey>,
) -> Result<GeneratedTx>
where
    <N as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <N as Network>::TxEnvelope: From<Signed<<N as Network>::UnsignedTx>> + Encodable2718,
{
    let sender = signer.address();
    let mut unsigned = request
        .build_unsigned()
        .map_err(|e| eyre::eyre!("failed to build unsigned tx from template '{name}': {e}"))?;

    let sig = signer
        .sign_transaction_sync(&mut unsigned)
        .map_err(|e| eyre::eyre!("failed to sign tx from template '{name}': {e}"))?;

    let signed = unsigned.into_signed(sig);
    let envelope = <N as Network>::TxEnvelope::from(signed);
    let raw = Bytes::from(envelope.encoded_2718());

    Ok(GeneratedTx {
        depends_on: Vec::new(),
        phase,
        id: Some(name),
        raw,
        late_sign: None,
        sender: Some(sender),
        submission_keys: vec![SchedulingKey::from(key)],
        inclusion_keys,
    })
}

/// Parse, build, sign, and encode one already-materialized adapter template.
///
/// Callers are responsible for applying overlays and resolving any outer
/// runtime expressions before invoking this function. Network-specific signing
/// behavior (including Tempo keychain and sponsor signatures) remains owned by
/// the adapter's [`RequestSignContext`].
pub fn materialize_and_sign_template<A: NetworkAdapter>(
    adapter: &A,
    name: &str,
    value: serde_yaml::Value,
    phase: TxPhase,
    inclusion_keys: &[SchedulingKey],
    ctx: &mut BuildContext<'_>,
) -> Result<MaterializedTx>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let prepared = prepare_materialized_template(adapter, name, value, phase, inclusion_keys, ctx)?;
    let reservations = prepared.nonce_reservations.clone();
    match sign_prepared_materialized_template(prepared) {
        Ok(transaction) => Ok(transaction),
        Err(error) => {
            if !rollback_nonce_reservations(ctx.nonces, &reservations) {
                return Err(error.wrap_err("failed to rewind nonce state after materialization"));
            }
            Err(error)
        }
    }
}

/// Build a request and commit its nonce reservations without performing the final signature.
pub(crate) fn prepare_materialized_template<A: NetworkAdapter>(
    adapter: &A,
    name: &str,
    value: serde_yaml::Value,
    phase: TxPhase,
    inclusion_keys: &[SchedulingKey],
    ctx: &mut BuildContext<'_>,
) -> Result<PreparedMaterializedTx<A>> {
    match build_prepared_template(adapter, name, value, phase, inclusion_keys, ctx) {
        Ok(mut prepared) => {
            prepared.nonce_reservations = ctx.take_nonce_reservations();
            Ok(prepared)
        }
        Err(error) => {
            if !ctx.rollback_nonce_reservations() {
                return Err(error.wrap_err("failed to rewind nonce state after materialization"));
            }
            Err(error)
        }
    }
}

fn build_prepared_template<A: NetworkAdapter>(
    adapter: &A,
    name: &str,
    value: serde_yaml::Value,
    phase: TxPhase,
    inclusion_keys: &[SchedulingKey],
    ctx: &mut BuildContext<'_>,
) -> Result<PreparedMaterializedTx<A>> {
    let template: A::Template = serde_yaml::from_value(value)
        .wrap_err_with(|| format!("failed to parse template '{name}'"))?;
    let tx_req = adapter
        .build_request(template, ctx)
        .wrap_err_with(|| format!("failed to build request from template '{name}'"))?;
    let signer = ctx.accounts.get_by_index(&tx_req.signer_pool, tx_req.signer_index)?.clone();
    let sender = signer.address();
    let nonce = tx_req.request.nonce();
    let created_address = match (tx_req.request.kind(), nonce) {
        (Some(TxKind::Create), Some(nonce)) => Some(sender.create(nonce)),
        _ => None,
    };
    Ok(PreparedMaterializedTx {
        name: name.to_string(),
        phase,
        tx_req,
        signer,
        inclusion_keys: dedup_scheduling_keys(inclusion_keys.iter().copied()),
        sender,
        nonce,
        nonce_reservations: Vec::new(),
        created_address,
    })
}

/// Sign and encode a previously prepared adapter request.
pub(crate) fn sign_prepared_materialized_template<A: NetworkAdapter>(
    prepared: PreparedMaterializedTx<A>,
) -> Result<MaterializedTx>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let PreparedMaterializedTx {
        name,
        phase,
        tx_req,
        signer,
        inclusion_keys,
        sender,
        nonce,
        nonce_reservations,
        created_address,
    } = prepared;
    let TxRequest { request, signer_pool: _, signer_index: _, key, sign_context, late_sign } =
        tx_req;
    let expected_keys = std::iter::once(key)
        .chain(inclusion_keys.iter().map(|key| key.into_inner()))
        .collect::<BTreeSet<_>>();
    let generated = match late_sign {
        Some(late_sign) => {
            if phase == TxPhase::Setup {
                bail!("deferred signing is not supported for setup transactions");
            }
            GeneratedTx {
                depends_on: Vec::new(),
                phase,
                id: Some(name),
                raw: Bytes::new(),
                late_sign: Some(late_sign),
                sender: Some(sender),
                submission_keys: vec![SchedulingKey::from(key)],
                inclusion_keys,
            }
        }
        None => sign_context.sign_request(name, phase, request, signer, key, inclusion_keys)?,
    };
    let generated_keys = generated
        .submission_keys
        .iter()
        .chain(&generated.inclusion_keys)
        .map(|key| key.into_inner())
        .collect::<BTreeSet<_>>();
    if generated_keys != expected_keys {
        bail!("transaction signer changed the prepared scheduling keys");
    }
    let tx_hash =
        if generated.late_sign.is_some() { B256::ZERO } else { keccak256(&generated.raw) };
    Ok(MaterializedTx { generated, sender, tx_hash, nonce, nonce_reservations, created_address })
}

fn rollback_nonce_reservations(
    nonces: &mut NonceTracker,
    reservations: &[txgen_core::NonceReservation],
) -> bool {
    let mut restored = true;
    for reservation in reservations.iter().rev() {
        if reservation.kind == txgen_core::NonceReservationKind::Ordered {
            restored &= nonces.rewind(reservation.key, reservation.nonce);
        }
    }
    restored
}

/// Materialize setup transactions after asynchronously preparing adapter state.
///
/// Scenario execution uses this path because an online adapter may need to read
/// a nonce lane selected by a setup template before its synchronous
/// [`NetworkAdapter::build_request`] implementation can reserve that nonce.
/// Each signed transaction is passed to `submit` before the following setup
/// transaction is materialized, keeping relative-expiry fields fresh and
/// preserving ordered setup side effects. Adapter preparation for each
/// transaction is bounded by `prepare_timeout`.
pub async fn materialize_setup_online<A, F, Fut>(
    adapter: &mut A,
    spec: &WorkloadSpec,
    ctx: &mut BuildContext<'_>,
    prepare_timeout: Duration,
    mut submit: F,
) -> Result<MaterializedSetup>
where
    A: NetworkAdapter,
    F: FnMut(GeneratedTx) -> Fut,
    Fut: std::future::Future<Output = Result<GeneratedTx>>,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let mut transactions = Vec::new();
    let mut bindings = std::collections::HashMap::new();
    bindings.insert("chain_id".to_string(), ResolvedBinding::U64(ctx.chain_id));

    let Some(setup) = &spec.setup else {
        return Ok(MaterializedSetup { transactions, bindings });
    };

    validate_setup_steps(&setup.steps, true)?;

    let mut output =
        OnlineSetupOutput { prepare_timeout, transactions: &mut transactions, submit: &mut submit };
    for step in &setup.steps {
        materialize_setup_step_online(adapter, step, &mut bindings, ctx, &mut output)
            .await
            .wrap_err_with(|| format!("failed to materialize setup step '{}'", step.id))?;
    }

    Ok(MaterializedSetup { transactions, bindings })
}

struct OnlineSetupOutput<'a, F> {
    prepare_timeout: Duration,
    transactions: &'a mut Vec<GeneratedTx>,
    submit: &'a mut F,
}

async fn materialize_setup_step_online<A, F, Fut>(
    adapter: &mut A,
    step: &SetupStep,
    setup_bindings: &mut std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
    output: &mut OnlineSetupOutput<'_, F>,
) -> Result<()>
where
    A: NetworkAdapter,
    F: FnMut(GeneratedTx) -> Fut,
    Fut: std::future::Future<Output = Result<GeneratedTx>>,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    for template in setup_step_templates(adapter, step, setup_bindings, ctx)? {
        let (generated, info) = materialize_setup_value_online(
            adapter,
            &template.name,
            template.value,
            ctx,
            output.prepare_timeout,
        )
        .await?;
        bind_setup_tx(step, info, template.created_address, setup_bindings)?;
        output.transactions.push((output.submit)(generated).await?);
    }
    Ok(())
}

async fn materialize_setup_value_online<A: NetworkAdapter>(
    adapter: &A,
    name: &str,
    value: serde_yaml::Value,
    ctx: &mut BuildContext<'_>,
    prepare_timeout: Duration,
) -> Result<(GeneratedTx, EmittedTxInfo)>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let preparation =
        tokio::time::timeout(prepare_timeout, adapter.prepare_request(&value, ctx)).await;
    match preparation {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            if !ctx.rollback_nonce_reservations() {
                return Err(
                    error.wrap_err("failed to rewind nonce state after request preparation failed")
                );
            }
            return Err(error)
                .wrap_err_with(|| format!("failed to prepare request from template '{name}'"));
        }
        Err(_) => {
            if !ctx.rollback_nonce_reservations() {
                bail!("failed to rewind nonce state after request preparation timed out");
            }
            bail!("timed out preparing request from template '{name}'");
        }
    }
    materialize_setup_value(adapter, name, value, ctx)
}

/// Runtime context supplied to an adapter-defined scenario action.
pub struct ScenarioActionContext<'a> {
    /// Scenario-local chain name.
    pub chain: &'a str,
    /// Effective chain ID returned by the chain RPC.
    pub chain_id: u64,
    /// Provider connected to the chain's configured query endpoint.
    pub query_provider: &'a DynProvider<AnyNetwork>,
}

/// Trait for network-specific transaction generation.
///
/// Each network (Ethereum, Tempo, etc.) implements this trait to map
/// templates into network-specific transaction requests. The generic
/// generation loop handles building, signing, and encoding.
pub trait NetworkAdapter: Send + Sync {
    /// The template type deserialized from YAML.
    type Template: serde::de::DeserializeOwned + Send;

    /// The alloy [`Network`] whose types are used.
    type Network: Network;

    /// Extra per-request state needed by the signing worker.
    type SignContext: RequestSignContext<Self::Network>;

    /// Stable network name used by scenario chain definitions.
    fn network_name() -> &'static str;

    /// Adapter-defined actions available to scenario `invoke` steps.
    fn scenario_actions() -> &'static [&'static str] {
        &[]
    }

    /// Execute an adapter-defined scenario action without submitting a transaction.
    fn invoke_scenario_action<'a>(
        &'a self,
        action: &'a str,
        _arguments: &'a serde_yaml::Value,
        _context: ScenarioActionContext<'a>,
    ) -> impl std::future::Future<Output = Result<serde_yaml::Value>> + Send + 'a {
        async move {
            Err(eyre::eyre!(
                "network '{}' does not support scenario action '{action}'",
                Self::network_name()
            ))
        }
    }

    /// Map a template to a network-specific transaction request.
    fn build_request(
        &self,
        template: Self::Template,
        ctx: &mut BuildContext<'_>,
    ) -> Result<TxRequest<<Self::Network as Network>::TransactionRequest, Self::SignContext>>;

    /// Return an adapter-defined dense uniqueness group for one scenario submit.
    ///
    /// Steps in the same group receive deterministic consecutive identities,
    /// independent of unrelated submits. Adapters use this for finite
    /// per-transaction resources such as a configured signing-key range.
    fn scenario_unique_nonce_group(
        &self,
        _template: &serde_yaml::Value,
        _overlay: &serde_yaml::Value,
    ) -> Result<Option<String>> {
        Ok(None)
    }

    /// Build the network-specific signer used for deferred transaction envelopes.
    fn late_signer(
        &self,
        _spec: &WorkloadSpec,
    ) -> Result<Option<std::sync::Arc<dyn bench_core::LateSigner>>> {
        Ok(None)
    }

    /// Prepare asynchronous state needed before synchronous request building.
    ///
    /// Ordinary adapters need no hook. Online adapters can use it to populate
    /// lazily selected nonce lanes without blocking a runtime thread inside
    /// [`Self::build_request`].
    fn prepare_request<'a>(
        &'a self,
        _value: &'a serde_yaml::Value,
        _ctx: &'a mut BuildContext<'_>,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async { Ok(()) }
    }

    /// Expand an adapter-specific setup step into ordinary transaction templates.
    ///
    /// Returning `Ok(None)` means the adapter does not support the extension.
    fn expand_setup_extension(
        &mut self,
        _step_id: &str,
        _extension_name: &str,
        _value: serde_yaml::Value,
        _ctx: &mut BuildContext<'_>,
    ) -> Result<Option<Vec<serde_yaml::Value>>> {
        Ok(None)
    }

    /// Prepare one chain's nonce state before online transaction materialization.
    ///
    /// The default handles protocol nonces through `eth_getTransactionCount`.
    /// Adapters may additionally populate network-specific nonce lanes and retain
    /// chain-local RPC state used for lazy nonce reads.
    fn prepare_nonces<'a>(
        &'a self,
        _spec: &'a WorkloadSpec,
        accounts: &'a AccountManager,
        nonces: &'a mut NonceTracker,
        rpc: &'a str,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move { fetch_pending_protocol_nonces(accounts, nonces, rpc).await }
    }

    /// Prefetch nonces from the chain before ordinary generation.
    ///
    /// Called when `--rpc` is provided. The legacy generation path reads the
    /// latest mined nonce, while online scenarios use pending nonce state.
    fn prefetch_nonces<'a>(
        &'a self,
        ctx: &'a mut GenerateContext,
        rpc: &'a str,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        async move {
            let (_, accounts, nonces) = ctx.prefetch_state();
            fetch_protocol_nonces(accounts, nonces, rpc).await
        }
    }

    /// Normalize adapter-specific fields for eth_simulateV1.
    fn simulation_request(
        &self,
        request: &TxRequest<<Self::Network as Network>::TransactionRequest, Self::SignContext>,
        _signer: &EcdsaSigner,
    ) -> Result<serde_json::Value> {
        Ok(serde_json::to_value(&request.request)?)
    }
}

pub(crate) async fn run_generate<A>(mut adapter: A, args: GenerateArgs) -> Result<()>
where
    A: NetworkAdapter + 'static,
    <A::Network as Network>::TransactionRequest: Send + 'static,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let output = args.output.clone();
    let rpc = args.rpc.clone();
    let mut ctx = GenerateContext::from_args(&args)?;
    let started = Instant::now();

    eprintln!(
        "starting transaction generation: output={} count={:?} duration={:?} signing_workers={}",
        output.as_ref().map_or_else(|| "stdout".to_string(), |path| path.display().to_string()),
        args.count,
        args.duration,
        args.signing_workers,
    );

    if let Some(ref rpc) = rpc {
        let nonce_prefetch_started = Instant::now();
        eprintln!("starting nonce prefetch");
        adapter.prefetch_nonces(&mut ctx, rpc).await?;
        eprintln!("nonce prefetch completed: elapsed={:?}", nonce_prefetch_started.elapsed());
        ensure_createx_deployed(&ctx.spec, rpc).await?;
    }

    let stdout = output.is_none();
    let result =
        tokio::task::spawn_blocking(move || generate_loop(&mut adapter, &mut ctx, output)).await?;
    if let Err(error) = result {
        // A duration-limited consumer may finish before this producer.
        let closed = stdout &&
            error.chain().any(|cause| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe)
            });
        if !closed {
            return Err(error);
        }
    }
    eprintln!("transaction generation completed: elapsed={:?}", started.elapsed());
    Ok(())
}

// ---------------------------------------------------------------------------
// Public helpers — used by per-network generate implementations
// ---------------------------------------------------------------------------

/// Fetch protocol nonces (nonce_key=0) for all accounts from an EVM RPC.
///
/// Uses `eth_getTransactionCount` to fetch the current nonce for each
/// account address and stores it in the tracker with the sender address
/// as the scheduling key.
pub async fn fetch_protocol_nonces(
    accounts: &AccountManager,
    nonces: &mut NonceTracker,
    rpc_url: &str,
) -> Result<()> {
    fetch_protocol_nonces_with_state(accounts, nonces, rpc_url, false).await
}

/// Fetch pending protocol nonces for online transaction submission.
pub async fn fetch_pending_protocol_nonces(
    accounts: &AccountManager,
    nonces: &mut NonceTracker,
    rpc_url: &str,
) -> Result<()> {
    fetch_protocol_nonces_with_state(accounts, nonces, rpc_url, true).await
}

async fn fetch_protocol_nonces_with_state(
    accounts: &AccountManager,
    nonces: &mut NonceTracker,
    rpc_url: &str,
    pending: bool,
) -> Result<()> {
    let provider =
        alloy_provider::ProviderBuilder::<_, _, alloy_provider::network::Ethereum>::new()
            .connect_http(rpc_url.parse().wrap_err("invalid RPC URL")?);
    let state = if pending { "pending" } else { "latest" };

    for (pool_name, addresses) in accounts.all_addresses() {
        let total = addresses.len();
        let started = Instant::now();
        let mut last_progress = started;
        eprintln!("fetching {state} nonces for {pool_name} ({total} accounts)...");
        let mut fetches = stream::iter(addresses.into_iter().enumerate())
            .map(|(idx, address)| {
                let provider = &provider;
                async move {
                    let request = Provider::get_transaction_count(provider, address);
                    let request = if pending { request.pending() } else { request.latest() };
                    let nonce = tokio::time::timeout(std::time::Duration::from_secs(10), request)
                        .await
                        .wrap_err_with(|| format!("timeout fetching nonce for {pool_name}[{idx}]"))?
                        .wrap_err_with(|| {
                            format!("failed to fetch nonce for {pool_name}[{idx}] ({address})")
                        })?;
                    Ok::<_, eyre::Report>((address, nonce))
                }
            })
            .buffer_unordered(NONCE_FETCH_CONCURRENCY);
        let mut completed = 0;
        while let Some(result) = fetches.next().await {
            let (address, nonce) = result?;
            nonces.reset(address.0 .0, nonce);
            completed += 1;

            if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
                eprintln!(
                    "nonce prefetch progress: pool={pool_name} completed={completed} total={total} state={state} elapsed={:?}",
                    started.elapsed(),
                );
                last_progress = Instant::now();
            }
        }
        eprintln!(
            "fetched {state} nonces for {pool_name} ({total} accounts): elapsed={:?}",
            started.elapsed(),
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct GenerationLimit {
    count: Option<u64>,
    duration: Option<Duration>,
}

struct GenerationConfig<'a> {
    limit: GenerationLimit,
    signing_workers: usize,
    gas_sample_rpc: Option<&'a str>,
    gas_sample_interval: Duration,
    gas_sample_batch: usize,
}

fn generate_loop<A>(
    adapter: &mut A,
    ctx: &mut GenerateContext,
    output: Option<PathBuf>,
) -> Result<()>
where
    A: NetworkAdapter + 'static,
    <A::Network as Network>::TransactionRequest: Send + 'static,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    if ctx.spec.total_weight() == 0 {
        bail!("no workload entries in mix (total weight is 0)");
    }

    let mut build_ctx = BuildContext::new_with_address_pools(
        ctx.spec.chain_id,
        &ctx.spec.gas,
        &ctx.accounts,
        &ctx.address_pools,
        &ctx.artifacts,
        &mut ctx.nonces,
        &mut ctx.rng,
    );
    build_ctx.set_defer_signing(ctx.defer_signing);
    if let Some(shard) = ctx.shard {
        eprintln!("generating shard {}/{}", shard.index(), shard.count());
        build_ctx.set_shard(shard);
    }

    let mut writer = txgen_core::output::ndjson_writer(output.as_deref())?;
    let setup_bindings = if let Some(state) = &ctx.setup_state_in {
        let bindings = state.bindings();
        restore_setup_extensions(adapter, &ctx.spec, &bindings, &mut build_ctx)?;
        bindings
    } else {
        let bindings = emit_setup(adapter, &ctx.spec, &mut build_ctx, &mut writer)?;
        if let Some(path) = &ctx.setup_state_out {
            writer.flush()?;
            SetupState::from_bindings(&ctx.spec, &bindings)?.save(path)?;
        }
        bindings
    };
    let written = generate_txs(
        adapter,
        &ctx.spec,
        GenerationConfig {
            limit: ctx.limit,
            signing_workers: ctx.signing_workers,
            gas_sample_rpc: ctx.gas_sample_rpc.as_deref(),
            gas_sample_interval: GAS_SAMPLE_INTERVAL,
            gas_sample_batch: GAS_SAMPLE_BATCH,
        },
        &setup_bindings,
        &mut build_ctx,
        &mut writer,
    )?;
    if let Some(path) = output {
        eprintln!("wrote {} workload transactions to {}", written, path.display());
    }

    Ok(())
}

/// Rebuild adapter state from setup extensions without emitting their transactions.
///
/// Extension steps such as `keychain_authorize_pool` derive their state (access keys)
/// from the spec alone, so a resumed workload expands them again and discards the
/// setup transactions the caller already submitted.
fn restore_setup_extensions<A: NetworkAdapter>(
    adapter: &mut A,
    spec: &WorkloadSpec,
    setup_bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
) -> Result<()> {
    for step in spec.setup.iter().flat_map(|setup| &setup.steps) {
        let Some(keychain_authorize_pool) = &step.keychain_authorize_pool else {
            continue;
        };
        let local_bindings = resolve_sequence_bindings(&step.bindings, ctx, setup_bindings)?;
        let materialized = substitute_vars(keychain_authorize_pool.clone(), &local_bindings)?;
        adapter
            .expand_setup_extension(&step.id, "keychain_authorize_pool", materialized, ctx)
            .wrap_err_with(|| format!("failed to restore setup step '{}'", step.id))?
            .ok_or_else(|| {
                eyre::eyre!("adapter does not support setup step `keychain_authorize_pool`")
            })?;
    }
    Ok(())
}

/// Public setup outputs only; this file is not evidence that setup succeeded.
/// The caller must wait for successful submission/inclusion before reusing it.
#[derive(serde::Serialize, serde::Deserialize)]
struct SetupState {
    version: u32,
    chain_id: u64,
    transactions: BTreeMap<String, EmittedTxInfo>,
    /// Setup extension steps, which bind no transaction, by `setup.<id>`: a hash of
    /// each step's definition, so a resumed spec cannot sign with unauthorized keys.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    extensions: BTreeMap<String, B256>,
}

impl SetupState {
    fn from_bindings(
        spec: &WorkloadSpec,
        bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ) -> Result<Self> {
        let transactions = bindings
            .iter()
            .filter_map(|(id, binding)| match binding {
                ResolvedBinding::SetupTx(info) => Some((id.clone(), info.clone())),
                _ => None,
            })
            .collect();
        Ok(Self {
            version: 1,
            chain_id: spec.chain_id,
            transactions,
            extensions: Self::extension_hashes(spec)?,
        })
    }

    fn extension_hashes(spec: &WorkloadSpec) -> Result<BTreeMap<String, B256>> {
        spec.setup
            .iter()
            .flat_map(|setup| &setup.steps)
            .filter_map(|step| step.keychain_authorize_pool.as_ref().map(|def| (step, def)))
            .map(|(step, def)| {
                Ok((format!("setup.{}", step.id), keccak256(serde_yaml::to_string(def)?)))
            })
            .collect()
    }

    fn save(&self, path: &std::path::Path) -> Result<()> {
        std::fs::write(path, serde_json::to_vec_pretty(self)?)
            .wrap_err_with(|| format!("failed to save setup state to {}", path.display()))
    }

    fn validate(&self, spec: &WorkloadSpec) -> Result<()> {
        if self.version != 1 || self.chain_id != spec.chain_id {
            bail!("setup state version or chain ID does not match this workload");
        }
        let expected: BTreeSet<_> = spec
            .setup
            .iter()
            .flat_map(|setup| &setup.steps)
            // Extension steps emit many transactions and no single binding.
            .filter(|step| step.keychain_authorize_pool.is_none())
            .map(|step| format!("setup.{}", step.id))
            .collect();
        if self.transactions.keys().cloned().collect::<BTreeSet<_>>() != expected {
            bail!("setup state step IDs do not match this workload");
        }
        if self.extensions != Self::extension_hashes(spec)? {
            bail!("setup state keychain_authorize_pool steps do not match this workload");
        }
        Ok(())
    }

    fn bindings(&self) -> std::collections::HashMap<String, ResolvedBinding> {
        let mut bindings = std::collections::HashMap::from([(
            "chain_id".to_owned(),
            ResolvedBinding::U64(self.chain_id),
        )]);
        bindings.extend(
            self.transactions
                .iter()
                .map(|(id, info)| (id.clone(), ResolvedBinding::SetupTx(info.clone()))),
        );
        bindings
    }
}

#[derive(Debug, Clone)]
enum ResolvedBinding {
    Account { pool: String, index: usize, address: Address },
    Address(Address),
    Bytes32(B256),
    Bytes(Bytes),
    U256(U256),
    U64(u64),
    String(String),
    SetupTx(EmittedTxInfo),
}

struct WeightedWorkloadItem {
    /// Position in the spec's mix; pruning keeps entries in this order.
    id: usize,
    item: MixItem,
    tx_count: u64,
    weight: u64,
    cumulative_weight: u64,
    gas_weight: f64,
    cumulative_gas_weight: f64,
}

/// Precompute weights and validate references once. The remaining transaction
/// budget only decreases, so entries that stop fitting can be removed permanently.
struct WorkloadSelector {
    entries: Vec<WeightedWorkloadItem>,
    total_weight: u64,
    max_tx_count: u64,
    gas_weighted: bool,
    total_gas_weight: f64,
}

impl WorkloadSelector {
    fn new(spec: &WorkloadSpec, remaining_txs: u64) -> Result<Self> {
        let mut selector = Self {
            entries: Vec::new(),
            total_weight: 0,
            max_tx_count: 0,
            gas_weighted: false,
            total_gas_weight: 0.0,
        };
        if remaining_txs == 0 {
            return Ok(selector);
        }
        for (id, entry) in spec.mix.iter().enumerate() {
            let tx_count = workload_item_tx_count(spec, &entry.item)?;
            if tx_count > 0 && tx_count <= remaining_txs && entry.weight > 0 {
                selector.total_weight = selector
                    .total_weight
                    .checked_add(entry.weight)
                    .ok_or_else(|| eyre::eyre!("mix weights overflowed u64"))?;
                selector.max_tx_count = selector.max_tx_count.max(tx_count);
                selector.entries.push(WeightedWorkloadItem {
                    id,
                    item: entry.item.clone(),
                    tx_count,
                    weight: entry.weight,
                    cumulative_weight: selector.total_weight,
                    gas_weight: 0.0,
                    cumulative_gas_weight: 0.0,
                });
            }
        }
        Ok(selector)
    }

    fn pick(&mut self, rng: &mut StdRng, remaining_txs: u64) -> Option<&MixItem> {
        if remaining_txs < self.max_tx_count {
            // Rebuild only when a sequence no longer fits the remaining budget.
            // Retaining list order preserves seeded choices from the old sampler.
            self.entries.retain(|entry| entry.tx_count <= remaining_txs);
            self.total_weight = 0;
            self.max_tx_count = 0;
            self.total_gas_weight = 0.0;
            for entry in &mut self.entries {
                self.total_weight += entry.weight;
                entry.cumulative_weight = self.total_weight;
                self.total_gas_weight += entry.gas_weight;
                entry.cumulative_gas_weight = self.total_gas_weight;
                self.max_tx_count = self.max_tx_count.max(entry.tx_count);
            }
        }
        if self.total_weight == 0 {
            return None;
        }
        if self.gas_weighted {
            let roll = rng.random_range(0.0..self.total_gas_weight);
            let index = self.entries.partition_point(|entry| entry.cumulative_gas_weight <= roll);
            return Some(&self.entries[index].item);
        }
        let roll = rng.random_range(0..self.total_weight);
        let index = self.entries.partition_point(|entry| entry.cumulative_weight <= roll);
        Some(&self.entries[index].item)
    }

    /// Up to `batch` entries from the entry id `cursor`, and the cursor after them: 0 once the
    /// window reaches the last entry, which ends a refresh pass.
    fn gas_refresh_window(&self, cursor: usize, batch: usize) -> (&[WeightedWorkloadItem], usize) {
        let start = self.entries.partition_point(|entry| entry.id < cursor);
        let end = start.saturating_add(batch.max(1)).min(self.entries.len());
        let next = self.entries.get(end).map_or(0, |entry| entry.id);
        (&self.entries[start..end], next)
    }

    /// Apply estimates by entry id and keep the rest. Entries may have been pruned since they
    /// were sampled; pruning keeps ids in order, so their samples are skipped. The first sample
    /// must cover every entry.
    fn set_sampled_gas_estimates(&mut self, sampled: &[(usize, u64)]) -> Result<()> {
        let mut sampled = sampled.iter().peekable();
        let mut updates = Vec::with_capacity(sampled.len());
        for (index, entry) in self.entries.iter().enumerate() {
            while sampled.next_if(|(id, _)| *id < entry.id).is_some() {}
            let Some(&(_, gas)) = sampled.next_if(|(id, _)| *id == entry.id) else {
                if !self.gas_weighted {
                    bail!("gas sampling is missing {:?}", entry.item);
                }
                continue;
            };
            updates.push((index, gas));
        }
        if updates.iter().any(|(_, gas)| *gas == 0) {
            bail!("gas sampling must return positive gas usage for each workload item");
        }
        for (index, gas) in updates {
            let entry = &mut self.entries[index];
            entry.gas_weight = entry.weight as f64 / gas as f64;
        }
        self.accumulate_gas_weights();
        Ok(())
    }

    #[cfg(test)]
    fn set_gas_estimates(&mut self, estimates: &[u64]) -> Result<()> {
        if estimates.len() != self.entries.len() || estimates.contains(&0) {
            bail!("gas sampling must return positive gas usage for each workload item");
        }
        for (entry, gas) in self.entries.iter_mut().zip(estimates) {
            entry.gas_weight = entry.weight as f64 / *gas as f64;
        }
        self.accumulate_gas_weights();
        Ok(())
    }

    fn accumulate_gas_weights(&mut self) {
        self.total_gas_weight = 0.0;
        for entry in &mut self.entries {
            self.total_gas_weight += entry.gas_weight;
            entry.cumulative_gas_weight = self.total_gas_weight;
        }
        self.gas_weighted = true;
    }
}

fn workload_item_tx_count(spec: &WorkloadSpec, item: &MixItem) -> Result<u64> {
    match item {
        MixItem::Template(name) => {
            if !spec.templates.contains_key(name) {
                bail!("template '{}' not found", name);
            }
            Ok(1)
        }
        MixItem::Sequence(name) => {
            let sequence = spec
                .sequences
                .get(name)
                .ok_or_else(|| eyre::eyre!("sequence '{}' not found", name))?;
            if sequence.steps.is_empty() {
                bail!("sequence '{}' has no steps", name);
            }
            Ok(sequence.steps.len() as u64)
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct EmittedTxInfo {
    sender: Address,
    nonce: u64,
    tx_hash: B256,
    created_address: Option<Address>,
}

fn emit_setup<A: NetworkAdapter, W: Write>(
    adapter: &mut A,
    spec: &WorkloadSpec,
    ctx: &mut BuildContext<'_>,
    writer: &mut NdjsonWriter<W>,
) -> Result<std::collections::HashMap<String, ResolvedBinding>>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let setup = materialize_setup(adapter, spec, ctx)?;
    for tx in &setup.transactions {
        writer.write(tx)?;
    }
    Ok(setup.bindings)
}

/// Online scenarios intentionally materialize and confirm setup in list order.
/// Reject forward receipt dependencies there instead of silently violating them.
fn validate_setup_steps(steps: &[SetupStep], online: bool) -> Result<()> {
    let mut ids = std::collections::HashMap::new();
    for (index, step) in steps.iter().enumerate() {
        if step.id.is_empty() || ids.insert(step.id.as_str(), index).is_some() {
            bail!("setup step IDs must be nonempty and unique: '{}'", step.id);
        }
    }
    for (index, step) in steps.iter().enumerate() {
        for dependency in &step.depends_on {
            let Some(&prior) = ids.get(dependency.as_str()) else {
                bail!("setup step '{}' depends on unknown step '{dependency}'", step.id);
            };
            if prior == index {
                bail!("setup dependency cycle: '{}' depends on itself", step.id);
            }
            if online && prior > index {
                bail!("online scenario setup runs in list order: '{}' depends on later step '{dependency}'; put prerequisites first", step.id);
            }
        }
    }
    Ok(())
}

/// Materialize a workload's setup section for direct online submission.
pub fn materialize_setup<A: NetworkAdapter>(
    adapter: &mut A,
    spec: &WorkloadSpec,
    ctx: &mut BuildContext<'_>,
) -> Result<MaterializedSetup>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let mut bindings = std::collections::HashMap::new();
    bindings.insert("chain_id".to_string(), ResolvedBinding::U64(ctx.chain_id));

    let Some(setup) = &spec.setup else {
        return Ok(MaterializedSetup { transactions: Vec::new(), bindings });
    };

    validate_setup_steps(&setup.steps, false)?;
    let mut transactions = Vec::new();
    let mut ranges = Vec::new();
    let started = Instant::now();
    let mut last_progress = started;
    let total_steps = setup.steps.len();
    eprintln!("starting setup generation: steps={total_steps}");
    for (idx, step) in setup.steps.iter().enumerate() {
        let start = transactions.len();
        emit_setup_step(adapter, step, &mut bindings, ctx, &mut transactions)
            .wrap_err_with(|| format!("failed to emit setup step '{}'", step.id))?;

        ranges.push(start..transactions.len());
        if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
            eprintln!(
                "setup generation progress: completed_steps={} total_steps={total_steps} elapsed={:?}",
                idx + 1,
                started.elapsed(),
            );
            last_progress = Instant::now();
        }
    }
    eprintln!("setup generation completed: steps={total_steps} elapsed={:?}", started.elapsed(),);

    let outputs: std::collections::HashMap<_, Vec<_>> = setup
        .steps
        .iter()
        .zip(&ranges)
        .map(|(step, range)| {
            (
                step.id.as_str(),
                transactions[range.clone()]
                    .iter()
                    .map(|tx| tx.id.clone().expect("generated setup id"))
                    .collect(),
            )
        })
        .collect();
    for (step, range) in setup.steps.iter().zip(ranges) {
        let dependencies: Vec<_> =
            step.depends_on.iter().flat_map(|id| outputs[id.as_str()].iter().cloned()).collect();
        for tx in &mut transactions[range] {
            tx.depends_on = dependencies.clone();
        }
    }
    txgen_core::setup_submission_order(&transactions)?;
    Ok(MaterializedSetup { transactions, bindings })
}

fn emit_setup_step<A: NetworkAdapter>(
    adapter: &mut A,
    step: &SetupStep,
    setup_bindings: &mut std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
    transactions: &mut Vec<GeneratedTx>,
) -> Result<()>
where
    A::SignContext: RequestSignContext<A::Network>,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    for template in setup_step_templates(adapter, step, setup_bindings, ctx)? {
        let (generated, info) =
            materialize_setup_value(adapter, &template.name, template.value, ctx)?;
        bind_setup_tx(step, info, template.created_address, setup_bindings)?;
        transactions.push(generated);
    }
    Ok(())
}

/// One transaction template of a setup step, named for its `setup.<id>` binding.
struct SetupTemplate {
    name: String,
    value: serde_yaml::Value,
    /// The address a CREATE2 `deploy` creates, which overrides the transaction's own.
    created_address: Option<Address>,
}

/// Expand a setup step into its transaction templates, in submission order.
///
/// `deploy` and `tx` steps yield one template; adapter extensions may yield several.
fn setup_step_templates<A: NetworkAdapter>(
    adapter: &mut A,
    step: &SetupStep,
    setup_bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
) -> Result<Vec<SetupTemplate>> {
    let has_deploy = step.deploy.is_some();
    let has_tx = step.tx.is_some();
    let has_keychain_authorize_pool = step.keychain_authorize_pool.is_some();
    let action_count =
        usize::from(has_deploy) + usize::from(has_tx) + usize::from(has_keychain_authorize_pool);
    if action_count != 1 {
        bail!("setup step must set exactly one of `deploy`, `tx`, or `keychain_authorize_pool`");
    }

    let local_bindings = resolve_sequence_bindings(&step.bindings, ctx, setup_bindings)?;
    if let Some(keychain_authorize_pool) = &step.keychain_authorize_pool {
        let materialized = substitute_vars(keychain_authorize_pool.clone(), &local_bindings)?;
        let templates = adapter
            .expand_setup_extension(&step.id, "keychain_authorize_pool", materialized, ctx)?
            .ok_or_else(|| {
                eyre::eyre!("adapter does not support setup step `keychain_authorize_pool`")
            })?;
        if templates.is_empty() {
            bail!("setup step `keychain_authorize_pool` produced no transactions");
        }
        return Ok(templates
            .into_iter()
            .enumerate()
            .map(|(idx, value)| SetupTemplate {
                name: format!("setup.{}[{idx}]", step.id),
                value,
                created_address: None,
            })
            .collect());
    }

    let name = format!("setup.{}", step.id);
    let template = if let Some(deploy) = &step.deploy {
        let (value, created_address) =
            build_deploy_template_value(substitute_vars(deploy.clone(), &local_bindings)?, ctx)?;
        SetupTemplate { name, value, created_address }
    } else {
        let tx = step.tx.as_ref().expect("checked exactly one setup action");
        SetupTemplate {
            name,
            value: substitute_vars(tx.clone(), &local_bindings)?,
            created_address: None,
        }
    };
    Ok(vec![template])
}

/// Expose a `deploy` or `tx` step's transaction to later steps as `setup.<id>`.
fn bind_setup_tx(
    step: &SetupStep,
    mut info: EmittedTxInfo,
    created_address: Option<Address>,
    setup_bindings: &mut std::collections::HashMap<String, ResolvedBinding>,
) -> Result<()> {
    if step.keychain_authorize_pool.is_some() {
        return Ok(());
    }
    if created_address.is_some() {
        info.created_address = created_address;
    }
    if step.deploy.is_some() && info.created_address.is_none() {
        bail!("deploy setup step did not produce a contract creation transaction");
    }
    setup_bindings.insert(format!("setup.{}", step.id), ResolvedBinding::SetupTx(info));
    Ok(())
}

/// CreateX (https://github.com/pcaversaccio/createx), predeployed at the same address on Tempo
/// and most EVM chains. Setup deploys with a `create2` block go through it.
const CREATEX_ADDRESS: Address =
    alloy_primitives::address!("ba5Ed099633D3B313e4D5F7bdc1305d3c28ba5Ed");

/// Selector of CreateX `deployCreate2(bytes32,bytes)`.
const CREATEX_DEPLOY_CREATE2_SELECTOR: [u8; 4] = [0x26, 0x30, 0x76, 0x68];

/// The CreateX salt for a deploy step's `create2.salt`: zero sender bytes and a zero
/// redeploy-protection byte, so the address depends on neither the sender nor the chain ID,
/// with the step's salt in the low 11 bytes.
fn createx_salt(salt: u128) -> Result<B256> {
    if salt >> 88 != 0 {
        bail!("create2 salt {salt} does not fit CreateX's 11 free salt bytes");
    }
    Ok(B256::from(U256::from(salt)))
}

/// The address CreateX `deployCreate2(salt, init_code)` creates for a salt from
/// [`createx_salt`]: CreateX hashes such a salt as `keccak256(abi.encode(salt))`.
fn createx_create2_address(salt: B256, init_code: &[u8]) -> Address {
    CREATEX_ADDRESS.create2(keccak256(salt), keccak256(init_code))
}

fn createx_deploy_create2_calldata(salt: B256, init_code: Bytes) -> Bytes {
    let args = DynSolValue::Tuple(vec![
        DynSolValue::FixedBytes(salt, 32),
        DynSolValue::Bytes(init_code.to_vec()),
    ])
    .abi_encode_params();
    let mut calldata = CREATEX_DEPLOY_CREATE2_SELECTOR.to_vec();
    calldata.extend(args);
    calldata.into()
}

/// Whether any setup step deploys with `create2`.
fn spec_uses_create2(spec: &WorkloadSpec) -> bool {
    let key = serde_yaml::Value::String("create2".to_string());
    spec.setup.as_ref().is_some_and(|setup| {
        setup.steps.iter().any(|step| {
            step.deploy
                .as_ref()
                .and_then(|deploy| deploy.as_mapping())
                .is_some_and(|deploy| deploy.contains_key(&key))
        })
    })
}

/// Fails before generation when a spec has CREATE2 deploys but the chain has no CreateX: a call
/// to an account without code succeeds, so setup would bind addresses where nothing was deployed.
async fn ensure_createx_deployed(spec: &WorkloadSpec, rpc_url: &str) -> Result<()> {
    if !spec_uses_create2(spec) {
        return Ok(());
    }
    let provider =
        alloy_provider::ProviderBuilder::<_, _, alloy_provider::network::Ethereum>::new()
            .connect_http(rpc_url.parse().wrap_err("invalid RPC URL")?);
    ensure_createx_code(spec, &provider).await
}

/// [`ensure_createx_deployed`] over an existing provider, for scenario setup.
pub(crate) async fn ensure_createx_code<N: Network>(
    spec: &WorkloadSpec,
    provider: &impl Provider<N>,
) -> Result<()> {
    if !spec_uses_create2(spec) {
        return Ok(());
    }
    let code = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        provider.get_code_at(CREATEX_ADDRESS),
    )
    .await
    .wrap_err("timeout fetching CreateX code")?
    .wrap_err("failed to fetch CreateX code")?;
    if code.is_empty() {
        bail!("create2 deploy steps need CreateX at {CREATEX_ADDRESS}, which has no code on this chain");
    }
    Ok(())
}

/// Builds the transaction template for a deploy step. A step with `create2: {salt: N}`
/// deploys through CreateX, so its address is known before it lands and does not depend on
/// the sender's nonce: such steps may use expiring or 2D nonces and share one sender. Returns
/// that address for CREATE2 deploys.
fn build_deploy_template_value(
    value: serde_yaml::Value,
    ctx: &mut BuildContext<'_>,
) -> Result<(serde_yaml::Value, Option<Address>)> {
    let serde_yaml::Value::Mapping(mut mapping) = value else {
        bail!("deploy setup step must be a mapping");
    };

    let artifact_key = serde_yaml::Value::String("artifact".to_string());
    let constructor_args_key = serde_yaml::Value::String("constructor_args".to_string());
    let input_key = serde_yaml::Value::String("input".to_string());
    let to_key = serde_yaml::Value::String("to".to_string());

    if ["to", "input", "call", "calls"]
        .iter()
        .any(|key| mapping.contains_key(serde_yaml::Value::String((*key).to_string())))
    {
        bail!("deploy setup steps must not set `to`, `input`, `call` or `calls`");
    }
    let create2 = mapping
        .remove(serde_yaml::Value::String("create2".to_string()))
        .map(serde_yaml::from_value::<Create2Deploy>)
        .transpose()
        .wrap_err("invalid deploy `create2`")?;

    let artifact_value = mapping
        .remove(&artifact_key)
        .ok_or_else(|| eyre::eyre!("deploy setup step requires `artifact`"))?;
    let artifact: String = serde_yaml::from_value(artifact_value)?;
    let constructor_args: Vec<serde_yaml::Value> = mapping
        .remove(&constructor_args_key)
        .map(serde_yaml::from_value)
        .transpose()?
        .unwrap_or_default();

    let initcode = {
        let artifacts = ctx.artifacts;
        let mut resolver = ctx.resolver();
        artifacts.encode_constructor(&artifact, &constructor_args, &mut resolver)?
    };
    let Some(create2) = create2 else {
        mapping.insert(input_key, serde_yaml::Value::String(initcode.to_string()));
        return Ok((serde_yaml::Value::Mapping(mapping), None));
    };
    let salt = createx_salt(create2.salt)?;
    let address = createx_create2_address(salt, &initcode);
    let calldata = createx_deploy_create2_calldata(salt, initcode);
    mapping.insert(to_key, serde_yaml::Value::String(CREATEX_ADDRESS.to_string()));
    mapping.insert(input_key, serde_yaml::Value::String(calldata.to_string()));
    Ok((serde_yaml::Value::Mapping(mapping), Some(address)))
}

/// A deploy step's `create2` block.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Create2Deploy {
    /// Salt in CreateX's 11 free bytes; give each deployment of the same init code its own.
    salt: u128,
}

type NetworkRequest<A> = <<A as NetworkAdapter>::Network as Network>::TransactionRequest;
type AdapterTxRequest<A> = TxRequest<NetworkRequest<A>, <A as NetworkAdapter>::SignContext>;

struct SigningResult {
    sequence: u64,
    result: Result<GeneratedTx>,
}

/// Prepared transactions signed per worker job. One job per transaction kept every worker
/// spinning between jobs (rayon idles hot) for little work each; a batch amortizes that.
const SIGNING_BATCH: usize = 32;

struct SigningPool<A: NetworkAdapter> {
    pool: ThreadPool,
    batch: Vec<(u64, PreparedMaterializedTx<A>)>,
    result_tx: mpsc::Sender<SigningResult>,
    result_rx: mpsc::Receiver<SigningResult>,
    completed: BTreeMap<u64, GeneratedTx>,
    next_sequence: u64,
    next_to_write: u64,
    in_flight: usize,
    max_in_flight: usize,
}

impl<A: NetworkAdapter + 'static> SigningPool<A>
where
    NetworkRequest<A>: Send + 'static,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    fn new(worker_count: usize) -> Result<Self> {
        let (result_tx, result_rx) = mpsc::channel();
        let pool = ThreadPoolBuilder::new()
            .num_threads(worker_count)
            .thread_name(|worker_id| format!("txgen-sign-{worker_id}"))
            .build()
            .wrap_err("failed to create signing worker pool")?;

        Ok(Self {
            pool,
            batch: Vec::with_capacity(SIGNING_BATCH),
            result_tx,
            result_rx,
            completed: BTreeMap::new(),
            next_sequence: 0,
            next_to_write: 0,
            in_flight: 0,
            max_in_flight: worker_count.saturating_mul(64),
        })
    }

    fn submit<W: Write>(
        &mut self,
        prepared: PreparedMaterializedTx<A>,
        writer: &mut NdjsonWriter<W>,
    ) -> Result<()> {
        self.drain_available(writer)?;
        while self.in_flight >= self.max_in_flight {
            // A queued batch may hold the next transaction to write: start it before blocking.
            self.flush_batch();
            self.recv_one(writer)?;
        }

        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.batch.push((sequence, prepared));
        self.in_flight += 1;
        if self.batch.len() >= SIGNING_BATCH {
            self.flush_batch();
        }

        Ok(())
    }

    fn flush_batch(&mut self) {
        if self.batch.is_empty() {
            return;
        }
        let batch = std::mem::replace(&mut self.batch, Vec::with_capacity(SIGNING_BATCH));
        let result_tx = self.result_tx.clone();
        self.pool.spawn_fifo(move || {
            for (sequence, prepared) in batch {
                submit_signing_job::<A>(sequence, prepared, result_tx.clone());
            }
        });
    }

    fn finish<W: Write>(&mut self, writer: &mut NdjsonWriter<W>) -> Result<()> {
        self.flush_batch();
        while self.in_flight > 0 {
            self.recv_one(writer)?;
        }
        Ok(())
    }

    fn drain_available<W: Write>(&mut self, writer: &mut NdjsonWriter<W>) -> Result<()> {
        while let Ok(result) = self.result_rx.try_recv() {
            self.handle_result(result, writer)?;
        }
        Ok(())
    }

    fn recv_one<W: Write>(&mut self, writer: &mut NdjsonWriter<W>) -> Result<()> {
        let result = self.result_rx.recv().expect("the pool holds a result sender");
        self.handle_result(result, writer)
    }

    fn handle_result<W: Write>(
        &mut self,
        result: SigningResult,
        writer: &mut NdjsonWriter<W>,
    ) -> Result<()> {
        self.completed.insert(result.sequence, result.result?);
        self.write_ready(writer)
    }

    fn write_ready<W: Write>(&mut self, writer: &mut NdjsonWriter<W>) -> Result<()> {
        while let Some(tx) = self.completed.remove(&self.next_to_write) {
            writer.write(&tx)?;
            self.in_flight -= 1;
            self.next_to_write += 1;
        }
        Ok(())
    }
}

fn submit_signing_job<A: NetworkAdapter>(
    sequence: u64,
    prepared: PreparedMaterializedTx<A>,
    result_tx: mpsc::Sender<SigningResult>,
) where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sign_prepared_materialized_template(prepared).map(|materialized| materialized.generated)
    }))
    .unwrap_or_else(|panic| Err(eyre::eyre!("signing worker panicked: {}", panic_msg(&panic))));
    let _ = result_tx.send(SigningResult { sequence, result });
}

fn panic_msg(panic: &(dyn std::any::Any + Send)) -> &str {
    if let Some(message) = panic.downcast_ref::<&'static str>() {
        message
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.as_str()
    } else {
        "unknown panic payload"
    }
}

fn generate_txs<A, W: Write>(
    adapter: &A,
    spec: &WorkloadSpec,
    config: GenerationConfig<'_>,
    setup_bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
    writer: &mut NdjsonWriter<W>,
) -> Result<u64>
where
    A: NetworkAdapter + 'static,
    NetworkRequest<A>: Send + 'static,
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let GenerationConfig {
        limit,
        signing_workers,
        gas_sample_rpc,
        gas_sample_interval,
        gas_sample_batch,
    } = config;
    let mut selector = WorkloadSelector::new(spec, limit.count.unwrap_or(u64::MAX))?;
    let gas_client = gas_sample_rpc
        .map(|rpc| {
            Ok::<_, eyre::Report>(alloy_rpc_client::RpcClient::new_http(
                rpc.parse().wrap_err("invalid gas sampling RPC URL")?,
            ))
        })
        .transpose()?;
    let runtime = tokio::runtime::Handle::current();
    // The first sample sets the mix before any workload is emitted. Later samples run on the
    // runtime while generation continues, a window of entries at a time, and each window's
    // weights apply once all of its calls return.
    if let Some(client) = &gas_client {
        let samples = gas_samples(adapter, spec, setup_bindings, ctx, &selector.entries)?;
        let estimates = runtime.block_on(simulate_gas_samples(client.clone(), samples))?;
        selector.set_sampled_gas_estimates(&estimates)?;
    }
    let mut last_gas_sample = Instant::now();
    let mut gas_refresh: Option<GasRefresh> = None;
    // The next entry id to sample; 0 between refresh passes.
    let mut gas_refresh_cursor = 0;
    let mut signing_pool = SigningPool::new(signing_workers)?;
    let mut written = 0u64;
    let mut sequence_instances = 0u64;
    let start = Instant::now();
    let mut last_progress = start;

    eprintln!(
        "starting workload generation: count={:?} duration={:?} signing_workers={signing_workers}",
        limit.count, limit.duration,
    );

    while limit.count.is_none_or(|count| written < count) {
        if limit.duration.is_some_and(|duration| start.elapsed() > duration) {
            break;
        }
        if gas_refresh.as_ref().is_some_and(|refresh| refresh.is_finished()) {
            let refresh = gas_refresh.take().expect("finished refresh exists");
            // A failed refresh keeps the weights in use; only the first sample must succeed.
            match runtime.block_on(refresh).wrap_err("gas sampling task failed").and_then(|r| r) {
                Ok(estimates) => selector.set_sampled_gas_estimates(&estimates)?,
                Err(error) => eprintln!("gas sampling refresh failed; keeping weights: {error:#}"),
            }
        }
        // A pass starts each interval and samples the mix a window at a time, starting the next
        // window as soon as the previous one returns.
        if let Some(client) = &gas_client &&
            gas_refresh.is_none() &&
            (gas_refresh_cursor > 0 || last_gas_sample.elapsed() >= gas_sample_interval)
        {
            if gas_refresh_cursor == 0 {
                last_gas_sample = Instant::now();
            }
            let (window, next_cursor) =
                selector.gas_refresh_window(gas_refresh_cursor, gas_sample_batch);
            let samples = gas_samples(adapter, spec, setup_bindings, ctx, window)?;
            gas_refresh = Some(runtime.spawn(simulate_gas_samples(client.clone(), samples)));
            gas_refresh_cursor = next_cursor;
        }

        let remaining = limit.count.map(|count| count - written).unwrap_or(u64::MAX);
        let Some(item) = selector.pick(ctx.rng, remaining).cloned() else {
            break;
        };

        match item {
            MixItem::Template(name) => {
                let value = spec
                    .templates
                    .get(&name)
                    .ok_or_else(|| eyre::eyre!("template '{}' not found", name))?
                    .clone();
                let materialized = substitute_vars(value, setup_bindings)
                    .wrap_err_with(|| format!("failed to materialize template '{name}'"))?;
                let prepared = prepare_materialized_template(
                    adapter,
                    &name,
                    materialized,
                    TxPhase::Workload,
                    &[],
                    ctx,
                )?;
                signing_pool.submit(prepared, writer)?;
                written += 1;
            }
            MixItem::Sequence(name) => {
                let sequence = spec
                    .sequences
                    .get(&name)
                    .ok_or_else(|| eyre::eyre!("sequence '{}' not found", name))?;
                let sequence_key = compute_sequence_key(&name, sequence_instances);
                sequence_instances += 1;
                // A single step has no dependent transaction to wait for its inclusion.
                let inclusion_keys = (sequence.steps.len() > 1).then_some(sequence_key);
                let bindings = resolve_sequence_bindings(&sequence.bindings, ctx, setup_bindings)
                    .wrap_err_with(|| {
                    format!("failed to resolve bindings for sequence '{name}'")
                })?;

                for (idx, step) in sequence.steps.iter().enumerate() {
                    let label = step.name.as_deref().unwrap_or(&step.template);
                    let mut merged = spec
                        .templates
                        .get(&step.template)
                        .ok_or_else(|| eyre::eyre!("template '{}' not found", step.template))?
                        .clone();
                    merge_yaml(&mut merged, step.with_value.clone());
                    let materialized = substitute_vars(merged, &bindings).wrap_err_with(|| {
                        format!("failed to materialize sequence '{name}' step {idx} ('{label}')")
                    })?;
                    let prepared = prepare_materialized_template(
                        adapter,
                        &format!("{name}.{label}"),
                        materialized,
                        TxPhase::Workload,
                        inclusion_keys.as_slice(),
                        ctx,
                    )?;
                    signing_pool.submit(prepared, writer)?;
                    written += 1;
                }
            }
        }

        if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
            eprintln!(
                "workload generation progress: prepared={written} signing_in_flight={} elapsed={:?}",
                signing_pool.in_flight,
                start.elapsed(),
            );
            last_progress = Instant::now();
        }
    }

    if let Some(refresh) = gas_refresh {
        refresh.abort();
    }
    signing_pool.finish(writer)?;
    writer.flush()?;
    eprintln!("workload generation completed: prepared={written} elapsed={:?}", start.elapsed(),);
    Ok(written)
}

fn materialize_setup_value<A: NetworkAdapter>(
    adapter: &A,
    name: &str,
    value: serde_yaml::Value,
    ctx: &mut BuildContext<'_>,
) -> Result<(GeneratedTx, EmittedTxInfo)>
where
    <A::Network as Network>::UnsignedTx: SignableTransaction<alloy_primitives::Signature>,
    <A::Network as Network>::TxEnvelope:
        From<Signed<<A::Network as Network>::UnsignedTx>> + Encodable2718,
{
    let materialized =
        materialize_and_sign_template(adapter, name, value, TxPhase::Setup, &[], ctx)?;
    let nonce =
        materialized.nonce.ok_or_else(|| eyre::eyre!("template '{name}' did not set a nonce"))?;
    let info = EmittedTxInfo {
        sender: materialized.sender,
        nonce,
        tx_hash: materialized.tx_hash,
        created_address: materialized.created_address,
    };
    Ok((materialized.generated, info))
}

fn resolve_sequence_bindings(
    bindings: &BTreeMap<String, SequenceBinding>,
    ctx: &mut BuildContext<'_>,
    globals: &std::collections::HashMap<String, ResolvedBinding>,
) -> Result<std::collections::HashMap<String, ResolvedBinding>> {
    let mut resolved = globals.clone();
    for name in bindings.keys() {
        resolved.remove(name);
    }
    if !bindings.contains_key("chain_id") && !resolved.contains_key("chain_id") {
        resolved.insert("chain_id".to_string(), ResolvedBinding::U64(ctx.chain_id));
    }

    let mut resolving = HashSet::new();
    for name in bindings.keys() {
        resolve_sequence_binding(name, bindings, &mut resolved, &mut resolving, ctx)?;
    }

    Ok(resolved)
}

fn resolve_sequence_binding(
    name: &str,
    bindings: &BTreeMap<String, SequenceBinding>,
    resolved: &mut std::collections::HashMap<String, ResolvedBinding>,
    resolving: &mut HashSet<String>,
    ctx: &mut BuildContext<'_>,
) -> Result<()> {
    if resolved.contains_key(name) {
        return Ok(());
    }

    let binding =
        bindings.get(name).ok_or_else(|| eyre::eyre!("unknown sequence binding '{name}'"))?;
    if !resolving.insert(name.to_string()) {
        bail!("circular sequence binding dependency involving '{name}'");
    }

    resolve_binding_dependencies(binding, bindings, resolved, resolving, ctx)?;

    let value = match binding {
        SequenceBinding::Account(account) => {
            let selected = ctx.select_signer(account)?;
            ResolvedBinding::Account {
                pool: selected.pool,
                index: selected.index,
                address: selected.address,
            }
        }
        SequenceBinding::Address(address) => ResolvedBinding::Address(ctx.resolve_value(address)?),
        SequenceBinding::Bytes32(bytes32) => ResolvedBinding::Bytes32(ctx.resolve_value(bytes32)?),
        SequenceBinding::AbiEncodePacked(def) => {
            ResolvedBinding::Bytes(resolve_abi_encode_packed(def, resolved)?)
        }
        SequenceBinding::AbiHash(abi_hash) => {
            ResolvedBinding::Bytes32(resolve_abi_hash(abi_hash, resolved)?)
        }
        SequenceBinding::U256(u256) => ResolvedBinding::U256(ctx.resolve_value(u256)?),
        SequenceBinding::U64(u64_value) => ResolvedBinding::U64(ctx.resolve_value(u64_value)?),
        SequenceBinding::String(string) => ResolvedBinding::String(ctx.resolve_value(string)?),
    };

    resolving.remove(name);
    resolved.insert(name.to_string(), value);
    Ok(())
}

fn resolve_binding_dependencies(
    binding: &SequenceBinding,
    bindings: &BTreeMap<String, SequenceBinding>,
    resolved: &mut std::collections::HashMap<String, ResolvedBinding>,
    resolving: &mut HashSet<String>,
    ctx: &mut BuildContext<'_>,
) -> Result<()> {
    for dep in binding_dependency_names(binding, bindings) {
        resolve_sequence_binding(&dep, bindings, resolved, resolving, ctx)?;
    }
    Ok(())
}

fn binding_dependency_names(
    binding: &SequenceBinding,
    bindings: &BTreeMap<String, SequenceBinding>,
) -> BTreeSet<String> {
    let mut deps = BTreeSet::new();
    match binding {
        SequenceBinding::AbiEncodePacked(def) | SequenceBinding::AbiHash(def) => {
            for value in &def.values {
                collect_var_names(value, bindings, &mut deps);
            }
        }
        _ => {}
    }
    deps
}

fn resolve_abi_encode_packed(
    def: &AbiValuesDef,
    bindings: &std::collections::HashMap<String, ResolvedBinding>,
) -> Result<Bytes> {
    let values = resolve_abi_values(&def.types, &def.values, bindings, "abi_encode_packed")?;
    Ok(Bytes::from(DynSolValue::Tuple(values).abi_encode_packed()))
}

fn resolve_abi_hash(
    def: &AbiValuesDef,
    bindings: &std::collections::HashMap<String, ResolvedBinding>,
) -> Result<B256> {
    let values = resolve_abi_values(&def.types, &def.values, bindings, "abi_hash")?;
    Ok(keccak256(DynSolValue::Tuple(values).abi_encode_params()))
}

fn resolve_abi_values(
    types: &[String],
    raw_values: &[serde_yaml::Value],
    bindings: &std::collections::HashMap<String, ResolvedBinding>,
    context: &str,
) -> Result<Vec<DynSolValue>> {
    if types.len() != raw_values.len() {
        bail!(
            "{context} expects the same number of types and values, got {} types and {} values",
            types.len(),
            raw_values.len()
        );
    }

    let mut values = Vec::with_capacity(raw_values.len());
    for (idx, (sol_type, value)) in types.iter().zip(raw_values).enumerate() {
        let substituted = substitute_vars(value.clone(), bindings)?;
        let json = serde_json::to_value(substituted)?;
        let ty = DynSolType::parse(sol_type)
            .wrap_err_with(|| format!("failed to parse {context} type {idx} ('{sol_type}')"))?;
        let value = ty
            .coerce_json(&json)
            .wrap_err_with(|| format!("failed to coerce {context} value {idx} as '{sol_type}'"))?;
        values.push(value);
    }

    Ok(values)
}

fn collect_var_names(
    value: &serde_yaml::Value,
    bindings: &BTreeMap<String, SequenceBinding>,
    names: &mut BTreeSet<String>,
) {
    match value {
        serde_yaml::Value::Mapping(mapping) => {
            if let Some(path) = var_path(mapping) {
                if let Some(name) = referenced_local_binding(path, bindings) {
                    names.insert(name);
                }
                return;
            }
            for value in mapping.values() {
                collect_var_names(value, bindings, names);
            }
        }
        serde_yaml::Value::Sequence(values) => {
            for value in values {
                collect_var_names(value, bindings, names);
            }
        }
        _ => {}
    }
}

fn referenced_local_binding(
    path: &str,
    bindings: &BTreeMap<String, SequenceBinding>,
) -> Option<String> {
    let first = path.split('.').next().unwrap_or(path);
    if bindings.contains_key(first) {
        Some(first.to_string())
    } else {
        None
    }
}

fn scheduling_key_from_hash(hash: B256) -> SchedulingKey {
    let mut key = [0u8; 20];
    key.copy_from_slice(&hash[..20]);
    SchedulingKey::from(key)
}

fn compute_sequence_key(sequence_name: &str, sequence_instance: u64) -> SchedulingKey {
    let mut data = Vec::with_capacity(16 + sequence_name.len() + 8);
    data.extend_from_slice(b"txgen:sequence:");
    data.extend_from_slice(sequence_name.as_bytes());
    data.extend_from_slice(&sequence_instance.to_be_bytes());

    scheduling_key_from_hash(keccak256(data))
}

fn substitute_vars(
    value: serde_yaml::Value,
    bindings: &std::collections::HashMap<String, ResolvedBinding>,
) -> Result<serde_yaml::Value> {
    match value {
        serde_yaml::Value::Mapping(mapping) => {
            if let Some(path) = var_path(&mapping) {
                // If we don't yet have a binding for this variable, leave it for later parsing.
                return match split_binding_path(path, bindings) {
                    Some((name, field)) => binding_to_value(name, field, &bindings[name]),
                    None => Ok(serde_yaml::Value::Mapping(mapping)),
                };
            }
            let substituted = mapping
                .into_iter()
                .map(|(key, value)| Ok((key, substitute_vars(value, bindings)?)))
                .collect::<Result<serde_yaml::Mapping>>()?;
            Ok(serde_yaml::Value::Mapping(substituted))
        }
        serde_yaml::Value::Sequence(values) => {
            let substituted = values
                .into_iter()
                .map(|value| substitute_vars(value, bindings))
                .collect::<Result<Vec<_>>>()?;
            Ok(serde_yaml::Value::Sequence(substituted))
        }
        other => Ok(other),
    }
}

/// The path of a `{ var: <path> }` reference.
fn var_path(mapping: &serde_yaml::Mapping) -> Option<&str> {
    match mapping.get("var") {
        Some(serde_yaml::Value::String(path)) if mapping.len() == 1 => Some(path),
        _ => None,
    }
}

fn binding_to_value(
    name: &str,
    field: Option<&str>,
    binding: &ResolvedBinding,
) -> Result<serde_yaml::Value> {
    match (binding, field) {
        (ResolvedBinding::Account { pool, index, .. }, Some("ref")) => {
            account_ref_value(pool, *index)
        }
        (ResolvedBinding::Account { address, .. }, Some("address")) => {
            Ok(serde_yaml::Value::String(address.to_string()))
        }
        (ResolvedBinding::Account { .. }, None) => {
            bail!("account binding '{name}' requires `.ref` or `.address`");
        }
        (ResolvedBinding::Address(address), None) => {
            Ok(serde_yaml::Value::String(address.to_string()))
        }
        (ResolvedBinding::Bytes32(value), None) => Ok(serde_yaml::Value::String(value.to_string())),
        (ResolvedBinding::Bytes(value), None) => Ok(serde_yaml::Value::String(value.to_string())),
        (ResolvedBinding::U256(value), None) => Ok(serde_yaml::Value::String(value.to_string())),
        (ResolvedBinding::U64(value), None) => Ok(serde_yaml::to_value(value)?),
        (ResolvedBinding::String(value), None) => Ok(serde_yaml::Value::String(value.clone())),
        (
            ResolvedBinding::SetupTx(EmittedTxInfo { created_address: Some(address), .. }),
            Some("address"),
        ) => Ok(serde_yaml::Value::String(address.to_string())),
        (ResolvedBinding::SetupTx(_), Some("address")) => {
            bail!("setup transaction binding '{name}' has no deployed address");
        }
        (ResolvedBinding::SetupTx(info), Some("tx_hash")) => {
            Ok(serde_yaml::Value::String(info.tx_hash.to_string()))
        }
        (ResolvedBinding::SetupTx(info), Some("sender")) => {
            Ok(serde_yaml::Value::String(info.sender.to_string()))
        }
        (ResolvedBinding::SetupTx(info), Some("nonce")) => Ok(serde_yaml::to_value(info.nonce)?),
        (ResolvedBinding::SetupTx(_), None) => {
            bail!("setup transaction binding '{name}' requires a field");
        }
        (_, Some(field)) => {
            bail!("binding '{name}' has no field '{field}'");
        }
    }
}

fn split_binding_path<'a>(
    path: &'a str,
    bindings: &std::collections::HashMap<String, ResolvedBinding>,
) -> Option<(&'a str, Option<&'a str>)> {
    if bindings.contains_key(path) {
        return Some((path, None));
    }

    for (idx, _) in path.match_indices('.').rev() {
        let name = &path[..idx];
        let field = &path[idx + 1..];
        if bindings.contains_key(name) {
            return Some((name, Some(field)));
        }
    }

    None
}

fn account_ref_value(pool: &str, index: usize) -> Result<serde_yaml::Value> {
    let mut select = serde_yaml::Mapping::new();
    select.insert(serde_yaml::Value::String("index".to_string()), serde_yaml::to_value(index)?);

    let mut account = serde_yaml::Mapping::new();
    account.insert(
        serde_yaml::Value::String("pool".to_string()),
        serde_yaml::Value::String(pool.to_string()),
    );
    account.insert(
        serde_yaml::Value::String("select".to_string()),
        serde_yaml::Value::Mapping(select),
    );

    Ok(serde_yaml::Value::Mapping(account))
}

fn sample_workload_calls<A: NetworkAdapter>(
    adapter: &A,
    spec: &WorkloadSpec,
    item: &MixItem,
    setup_bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
) -> Result<Vec<serde_json::Value>> {
    let mut nonces = ctx.nonces.clone();
    let mut rng = ctx.rng.clone();
    let mut sample_ctx = BuildContext::new_with_address_pools(
        ctx.chain_id,
        ctx.gas,
        ctx.accounts,
        ctx.address_pools,
        ctx.artifacts,
        &mut nonces,
        &mut rng,
    );
    let templates = match item {
        MixItem::Template(name) => {
            vec![(name.clone(), substitute_vars(spec.templates[name].clone(), setup_bindings)?)]
        }
        MixItem::Sequence(name) => {
            let sequence = &spec.sequences[name];
            let bindings =
                resolve_sequence_bindings(&sequence.bindings, &mut sample_ctx, setup_bindings)?;
            sequence
                .steps
                .iter()
                .map(|step| {
                    let mut value = spec.templates[&step.template].clone();
                    merge_yaml(&mut value, step.with_value.clone());
                    Ok((
                        format!("{name}.{}", step.name.as_deref().unwrap_or(&step.template)),
                        substitute_vars(value, &bindings)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?
        }
    };
    templates
        .into_iter()
        .map(|(name, value)| {
            let prepared = prepare_materialized_template(
                adapter,
                &name,
                value,
                TxPhase::Workload,
                &[],
                &mut sample_ctx,
            )?;
            let mut call = adapter.simulation_request(&prepared.tx_req, &prepared.signer)?;
            call["from"] = serde_json::to_value(prepared.sender)?;
            call.as_object_mut()
                .ok_or_else(|| eyre::eyre!("simulation request must be an object"))?
                .remove("nonce");
            Ok(call)
        })
        .collect()
}

fn simulation_gas(response: &serde_json::Value, expected_calls: usize) -> Result<u64> {
    let blocks = response.as_array().ok_or_else(|| eyre::eyre!("invalid simulation response"))?;
    if blocks.len() != 1 {
        bail!("gas sampling expected one simulated block");
    }
    let calls = blocks[0]["calls"]
        .as_array()
        .ok_or_else(|| eyre::eyre!("simulation response is missing calls"))?;
    if calls.len() != expected_calls {
        bail!("gas sampling returned {} calls, expected {expected_calls}", calls.len());
    }
    for (index, call) in calls.iter().enumerate() {
        if call["status"] != "0x1" {
            bail!("gas sample call {index} failed: {}", call["error"]);
        }
    }
    let gas = blocks[0]["gasUsed"]
        .as_str()
        .ok_or_else(|| eyre::eyre!("simulation response is missing block gasUsed"))?;
    let gas = u64::from_str_radix(
        gas.strip_prefix("0x").ok_or_else(|| eyre::eyre!("invalid simulation gasUsed"))?,
        16,
    )?;
    if gas == 0 {
        bail!("gas sample consumed zero block gas");
    }
    Ok(gas)
}

/// A background gas refresh: each sampled entry's id with its block gas.
type GasRefresh = tokio::task::JoinHandle<Result<Vec<(usize, u64)>>>;

/// One workload item's gas sample: the eth_simulateV1 calls of one instance.
struct GasSample {
    id: usize,
    item: MixItem,
    weight: u64,
    calls: Vec<serde_json::Value>,
}

/// Build each entry's simulation calls from the current generation state.
fn gas_samples<A: NetworkAdapter>(
    adapter: &A,
    spec: &WorkloadSpec,
    setup_bindings: &std::collections::HashMap<String, ResolvedBinding>,
    ctx: &mut BuildContext<'_>,
    entries: &[WeightedWorkloadItem],
) -> Result<Vec<GasSample>> {
    entries
        .iter()
        .map(|entry| {
            Ok(GasSample {
                id: entry.id,
                item: entry.item.clone(),
                weight: entry.weight,
                calls: sample_workload_calls(adapter, spec, &entry.item, setup_bindings, ctx)?,
            })
        })
        .collect()
}

/// How far past the send time a sampled call's expiry is set.
const GAS_SAMPLE_VALID_FOR_SECS: u64 = 20;

/// A refresh sends its calls long after building them, so an expiring-nonce call's expiry may
/// already have passed: move it to just ahead of the send time.
fn refresh_expiry(calls: &mut [serde_json::Value], now: u64) {
    for call in calls {
        if let Some(call) = call.as_object_mut() &&
            call.contains_key("validBefore")
        {
            call.insert(
                "validBefore".to_string(),
                serde_json::json!(format!("{:#x}", now + GAS_SAMPLE_VALID_FOR_SECS)),
            );
            call.remove("validAfter");
        }
    }
}

/// Simulate each sample against the latest block and return its block gas, in order.
async fn simulate_gas_samples(
    client: alloy_rpc_client::RpcClient,
    samples: Vec<GasSample>,
) -> Result<Vec<(usize, u64)>> {
    let mut estimates = Vec::with_capacity(samples.len());
    for mut sample in samples {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
        refresh_expiry(&mut sample.calls, now);
        let expected_calls = sample.calls.len();
        let payload = serde_json::json!({
            "blockStateCalls": [{"calls": sample.calls}],
            "validation": false,
            "traceTransfers": false,
        });
        let response = client
            .request::<_, serde_json::Value>("eth_simulateV1", (payload, "latest"))
            .await
            .wrap_err_with(|| format!("gas sampling failed for {:?}", sample.item))?;
        let gas = simulation_gas(&response, expected_calls)
            .wrap_err_with(|| format!("invalid gas sample for {:?}", sample.item))?;
        eprintln!(
            "gas sample: item={:?} block_gas={gas} target_weight={}",
            sample.item, sample.weight
        );
        estimates.push((sample.id, gas));
    }
    Ok(estimates)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_network::Ethereum;
    use alloy_rpc_types_eth::TransactionRequest;
    use std::collections::HashMap;
    use txgen_core::{derive_mnemonic_signer, GasConfig};

    #[test]
    fn createx_create2_address_matches_createx() {
        // eth_call of CreateX deployCreate2(salt 42, init code returning 0x01) on Ethereum mainnet.
        let salt = createx_salt(42).unwrap();
        let init_code = alloy_primitives::hex!("600160005360016000f3");
        assert_eq!(
            createx_create2_address(salt, &init_code),
            alloy_primitives::address!("fe440002F39c56EC83D442734e15Dd79F4c9ac3f")
        );
        let calldata = createx_deploy_create2_calldata(salt, Bytes::from_static(&[0x60, 0x80]));
        assert_eq!(&calldata[..4], &[0x26, 0x30, 0x76, 0x68]);
        assert!(createx_salt(1u128 << 88).is_err());
    }

    struct PendingPrepareAdapter;
    struct MutatingKeyAdapter;
    struct MutatingKeySignContext;

    impl NetworkAdapter for PendingPrepareAdapter {
        type Template = serde_yaml::Value;
        type Network = Ethereum;
        type SignContext = ();

        fn network_name() -> &'static str {
            "pending-test"
        }

        fn build_request(
            &self,
            _template: Self::Template,
            _ctx: &mut BuildContext<'_>,
        ) -> Result<TxRequest<TransactionRequest>> {
            unreachable!("timed-out preparation must not build a request")
        }

        async fn prepare_request(
            &self,
            _value: &serde_yaml::Value,
            ctx: &mut BuildContext<'_>,
        ) -> Result<()> {
            ctx.next_nonce([0x44; 20]);
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    impl RequestSignContext<Ethereum> for MutatingKeySignContext {
        fn sign_request(
            self,
            name: String,
            phase: TxPhase,
            _request: TransactionRequest,
            signer: EcdsaSigner,
            _key: [u8; 20],
            _inclusion_keys: Vec<SchedulingKey>,
        ) -> Result<GeneratedTx> {
            Ok(GeneratedTx {
                depends_on: Vec::new(),
                phase,
                id: Some(name),
                raw: Bytes::new(),
                late_sign: None,
                sender: Some(signer.address()),
                submission_keys: vec![SchedulingKey::from([0x99; 20])],
                inclusion_keys: Vec::new(),
            })
        }
    }

    impl NetworkAdapter for MutatingKeyAdapter {
        type Template = serde_yaml::Value;
        type Network = Ethereum;
        type SignContext = MutatingKeySignContext;

        fn network_name() -> &'static str {
            "mutating-key-test"
        }

        fn build_request(
            &self,
            _template: Self::Template,
            _ctx: &mut BuildContext<'_>,
        ) -> Result<TxRequest<TransactionRequest, Self::SignContext>> {
            unreachable!("test constructs its prepared request directly")
        }
    }

    fn reference_pick_workload_item(
        spec: &WorkloadSpec,
        rng: &mut StdRng,
        remaining_txs: u64,
    ) -> Result<Option<MixItem>> {
        let mut total_weight = 0u64;
        let mut candidates = Vec::new();

        for entry in &spec.mix {
            let item = entry.item.clone();
            let tx_count = workload_item_tx_count(spec, &item)?;
            if tx_count > 0 && tx_count <= remaining_txs && entry.weight > 0 {
                total_weight = total_weight
                    .checked_add(entry.weight)
                    .ok_or_else(|| eyre::eyre!("mix weights overflowed u64"))?;
                candidates.push((item, entry.weight));
            }
        }

        if total_weight == 0 {
            return Ok(None);
        }

        let roll = rng.random_range(0..total_weight);
        let mut cumulative = 0;
        for (item, weight) in candidates {
            cumulative += weight;
            if roll < cumulative {
                return Ok(Some(item));
            }
        }

        unreachable!("workload selection failed with roll={roll} total_weight={total_weight}")
    }

    fn selector_spec() -> WorkloadSpec {
        WorkloadSpec::parse(r#"
chain_id: 1
templates:
  a: {}
  b: {}
sequences:
  short:
    steps: [{template: a}, {template: b}, {template: a}]
  long:
    steps: [{template: a}, {template: b}, {template: a}, {template: b}, {template: a}, {template: b}, {template: a}]
mix:
  - {template: a, weight: 2}
  - {sequence: long, weight: 23}
  - {template: b, weight: 0}
  - {sequence: short, weight: 11}
  - {template: b, weight: 5}
  - {template: a, weight: 1}
"#).unwrap()
    }

    #[test]
    fn weighted_selector_preserves_seeded_choices_and_sequence_boundaries() -> Result<()> {
        for sequences_only in [false, true] {
            let mut spec = selector_spec();
            if sequences_only {
                spec.mix.retain(|entry| matches!(entry.item, MixItem::Sequence(_)));
            }
            for seed in 0..32 {
                for count in 0..100 {
                    let mut selector = WorkloadSelector::new(&spec, count)?;
                    let mut expected_rng = StdRng::seed_from_u64(seed);
                    let mut actual_rng = expected_rng.clone();
                    let mut remaining = count;
                    while remaining > 0 {
                        let expected =
                            reference_pick_workload_item(&spec, &mut expected_rng, remaining)?;
                        let actual = selector.pick(&mut actual_rng, remaining).cloned();
                        assert_eq!(
                            actual, expected,
                            "seed={seed}, count={count}, remaining={remaining}"
                        );
                        let Some(item) = actual else { break };
                        let size = workload_item_tx_count(&spec, &item)?;
                        assert!(size <= remaining);
                        remaining -= size;
                    }
                    assert_eq!(actual_rng.random::<u64>(), expected_rng.random::<u64>());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn weighted_selector_handles_zero_weights_and_count_filtered_overflow() -> Result<()> {
        let mut spec = selector_spec();
        for entry in &mut spec.mix {
            entry.weight = 0;
        }
        let mut selector = WorkloadSelector::new(&spec, u64::MAX)?;
        let mut rng = StdRng::seed_from_u64(1);
        let mut untouched_rng = rng.clone();
        assert!(selector.pick(&mut rng, u64::MAX).is_none());
        assert_eq!(rng.random::<u64>(), untouched_rng.random::<u64>());

        // A sequence that cannot fit must not contribute to the weight sum.
        spec.mix[0].weight = u64::MAX;
        spec.mix[1].weight = 1;
        let mut selector = WorkloadSelector::new(&spec, 1)?;
        assert_eq!(selector.pick(&mut rng, 1), Some(&MixItem::Template("a".to_owned())));
        assert!(WorkloadSelector::new(&spec, 7).err().unwrap().to_string().contains("overflowed"));
        assert!(WorkloadSelector::new(&spec, 0)?.pick(&mut rng, 0).is_none());
        Ok(())
    }

    #[test]
    fn weighted_selector_validates_references_and_rejects_empty_sequences() {
        let mut spec = selector_spec();
        spec.templates.remove("a");
        assert!(WorkloadSelector::new(&spec, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("template 'a' not found"));
        let mut spec = selector_spec();
        spec.sequences.remove("long");
        assert!(WorkloadSelector::new(&spec, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("sequence 'long' not found"));
        let mut spec = selector_spec();
        spec.sequences.get_mut("long").unwrap().steps.clear();
        assert!(WorkloadSelector::new(&spec, 100)
            .err()
            .unwrap()
            .to_string()
            .contains("has no steps"));
    }

    fn var(path: &str) -> serde_yaml::Value {
        let mut mapping = serde_yaml::Mapping::new();
        mapping.insert(
            serde_yaml::Value::String("var".to_string()),
            serde_yaml::Value::String(path.to_string()),
        );
        serde_yaml::Value::Mapping(mapping)
    }

    fn yaml_get<'a>(value: &'a serde_yaml::Value, key: &str) -> &'a serde_yaml::Value {
        value
            .as_mapping()
            .and_then(|mapping| mapping.get(serde_yaml::Value::String(key.to_string())))
            .unwrap_or_else(|| panic!("missing YAML key '{key}'"))
    }

    #[test]
    fn substitute_vars_preserves_call_arg_local_vars() -> Result<()> {
        let token = Address::from([0x20; 20]);
        let value = serde_yaml::from_str::<serde_yaml::Value>(
            r#"
call:
  args:
    vars:
      is_bid:
        choice: [true, false]
      tick:
        uniform: { min: { var: min_tick }, max: 30, step: 10 }
    values:
      - { var: token }
      - { uniform: { min: { var: global_amount }, max: 500, step: 100 } }
      - { var: is_bid }
      - { var: tick }
      - if:
          cond: { var: is_bid }
          then: { uniform: { min: { var: tick }, max: 30, step: 10 } }
          else: { uniform: { min: -30, max: { var: tick }, step: 10 } }
"#,
        )?;
        let bindings = HashMap::from([
            ("global_amount".to_string(), ResolvedBinding::U64(123)),
            ("min_tick".to_string(), ResolvedBinding::U64(0)),
            ("token".to_string(), ResolvedBinding::Address(token)),
        ]);

        let materialized = substitute_vars(value, &bindings)?;

        let args = yaml_get(yaml_get(&materialized, "call"), "args");
        let vars = yaml_get(args, "vars");

        let tick_uniform = yaml_get(yaml_get(vars, "tick"), "uniform");
        assert_eq!(yaml_get(tick_uniform, "min"), &serde_yaml::to_value(0u64)?);

        let values = yaml_get(args, "values").as_sequence().expect("values sequence");
        assert_eq!(values[0], serde_yaml::Value::String(token.to_string()));
        assert_eq!(
            yaml_get(yaml_get(&values[1], "uniform"), "min"),
            &serde_yaml::to_value(123u64)?
        );
        assert_eq!(values[2], var("is_bid"));
        assert_eq!(values[3], var("tick"));
        assert_eq!(yaml_get(yaml_get(&values[4], "if"), "cond"), &var("is_bid"));
        Ok(())
    }

    #[test]
    fn seeded_sequence_bindings_resolve_deterministically() -> Result<()> {
        let yaml = r#"
chain_id: 1
templates: {t: {}}
sequences:
  s:
    bindings:
      digest:
        abi_hash: { types: [bytes32, bytes32, bytes32], values: [{ var: x6 }, { var: x4 }, { var: x2 }] }
      x1: { bytes32: { random_bytes: 32 } }
      x2: { bytes32: { random_bytes: 32 } }
      x3: { bytes32: { random_bytes: 32 } }
      x4: { bytes32: { random_bytes: 32 } }
      x5: { bytes32: { random_bytes: 32 } }
      x6: { bytes32: { random_bytes: 32 } }
    steps: [{template: t}]
mix: [{sequence: s, weight: 1}]
"#;
        let names = ["digest", "x1", "x2", "x3", "x4", "x5", "x6"];

        let resolve = || -> Result<Vec<String>> {
            let spec = WorkloadSpec::parse(yaml)?;
            let accounts = AccountManager::empty();
            let artifacts = ArtifactManager::empty();
            let gas = GasConfig::default();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(7);
            let mut ctx = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);
            let resolved = resolve_sequence_bindings(
                &spec.sequences["s"].bindings,
                &mut ctx,
                &HashMap::new(),
            )?;
            Ok(names.iter().map(|name| format!("{:?}", resolved[*name])).collect())
        };

        let expected = resolve()?;
        for _ in 0..8 {
            assert_eq!(resolve()?, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn timed_out_async_preparation_rewinds_ordered_nonce_reservations() {
        let accounts = AccountManager::empty();
        let artifacts = ArtifactManager::empty();
        let gas = GasConfig::default();
        let mut nonces = NonceTracker::new();
        let mut rng = StdRng::seed_from_u64(1);
        let mut context = BuildContext::new(1, &gas, &accounts, &artifacts, &mut nonces, &mut rng);

        let error = materialize_setup_value_online(
            &PendingPrepareAdapter,
            "pending",
            serde_yaml::Value::Null,
            &mut context,
            Duration::from_millis(1),
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("timed out preparing request"));
        assert_eq!(context.next_nonce([0x44; 20]), 0);
    }

    #[test]
    fn prepared_signer_cannot_change_scheduling_keys() {
        let signer = derive_mnemonic_signer(
            "test test test test test test test test test test test junk",
            0,
        )
        .unwrap();
        let prepared = PreparedMaterializedTx::<MutatingKeyAdapter> {
            name: "mutating".to_string(),
            phase: TxPhase::Workload,
            tx_req: TxRequest {
                request: TransactionRequest::default(),
                signer_pool: "unused".to_string(),
                signer_index: 0,
                key: [0x11; 20],
                sign_context: MutatingKeySignContext,
                late_sign: None,
            },
            signer: signer.clone(),
            inclusion_keys: vec![SchedulingKey::from([0x22; 20])],
            sender: signer.address(),
            nonce: None,
            nonce_reservations: Vec::new(),
            created_address: None,
        };

        let error = sign_prepared_materialized_template(prepared).unwrap_err();
        assert!(error.to_string().contains("changed the prepared scheduling keys"));
    }

    #[test]
    fn gas_selector_targets_gas_shares_and_refreshes() -> Result<()> {
        let spec = WorkloadSpec::parse("chain_id: 1\ntemplates: {cheap: {}, expensive: {}}\nmix:\n- {template: cheap, weight: 80}\n- {template: expensive, weight: 20}\n")?;
        let mut selector = WorkloadSelector::new(&spec, u64::MAX)?;
        let mut rng = StdRng::seed_from_u64(42);
        for estimates in [[10, 100], [100, 10]] {
            selector.set_gas_estimates(&estimates)?;
            let mut gas = [0u64; 2];
            for _ in 0..100_000 {
                let index = match selector.pick(&mut rng, u64::MAX).unwrap() {
                    MixItem::Template(name) if name == "cheap" => 0,
                    _ => 1,
                };
                gas[index] += estimates[index];
            }
            let share = gas[0] as f64 / (gas[0] + gas[1]) as f64;
            assert!((share - 0.8).abs() < 0.01, "gas share was {share}");
        }
        assert!(selector.set_gas_estimates(&[0, 1]).is_err());
        assert!(selector.set_gas_estimates(&[1]).is_err());
        Ok(())
    }

    #[test]
    fn gas_selector_prunes_sequences_without_losing_gas_weights() -> Result<()> {
        let mut spec = selector_spec();
        spec.mix.retain(|entry| entry.weight > 0);
        let mut selector = WorkloadSelector::new(&spec, 100)?;
        selector.set_gas_estimates(&[10, 70, 30, 10, 10])?;
        let mut rng = StdRng::seed_from_u64(3);
        assert!(selector.pick(&mut rng, 1).is_some());
        assert_eq!(selector.entries.len(), 3);
        assert!((selector.total_gas_weight - 0.8).abs() < f64::EPSILON);
        for _ in 0..100 {
            assert!(matches!(selector.pick(&mut rng, 1), Some(MixItem::Template(_))));
        }
        Ok(())
    }

    #[test]
    fn simulation_gas_uses_block_capacity_and_rejects_failed_samples() -> Result<()> {
        let response = serde_json::json!([{
            "gasUsed": "0x100", "calls": [
                {"status": "0x1", "gasUsed": "0x100"},
                {"status": "0x1", "gasUsed": "0x200"}
            ]
        }]);
        assert_eq!(simulation_gas(&response, 2)?, 256);
        assert!(simulation_gas(&response, 1).is_err());
        let mut response = response;
        response[0]["calls"][1]["status"] = serde_json::json!("0x0");
        assert!(simulation_gas(&response, 2).is_err());
        assert!(simulation_gas(&serde_json::json!([]), 0).is_err());
        assert!(simulation_gas(&serde_json::json!([{"gasUsed": "0x0", "calls": []}]), 0).is_err());
        Ok(())
    }

    struct SamplingAdapter;

    impl NetworkAdapter for SamplingAdapter {
        type Template = serde_yaml::Value;
        type Network = Ethereum;
        type SignContext = ();

        fn network_name() -> &'static str {
            "sampling-test"
        }

        fn build_request(
            &self,
            _template: Self::Template,
            ctx: &mut BuildContext<'_>,
        ) -> Result<TxRequest<TransactionRequest>> {
            Ok(TxRequest {
                request: TransactionRequest {
                    nonce: Some(ctx.next_nonce([0x33; 20])),
                    value: Some(U256::from(ctx.rng.random::<u64>())),
                    to: Some(TxKind::Call(Address::ZERO)),
                    gas: Some(21_000),
                    max_fee_per_gas: Some(1),
                    max_priority_fee_per_gas: Some(1),
                    ..Default::default()
                },
                signer_pool: "users".to_string(),
                signer_index: 0,
                key: [0x33; 20],
                sign_context: (),
                late_sign: None,
            })
        }
    }

    fn sampling_spec() -> Result<WorkloadSpec> {
        WorkloadSpec::parse(
            r#"
chain_id: 1
accounts:
  users:
    mnemonic: "test test test test test test test test test test test junk"
    range: [0, 1]
templates: {transfer: {}}
sequences:
  pair:
    steps: [{template: transfer}, {template: transfer}]
mix: [{template: transfer, weight: 1}]
"#,
        )
    }

    #[test]
    fn gas_sampling_preserves_nonce_rng_and_sequence_order() -> Result<()> {
        let spec = sampling_spec()?;
        let accounts = AccountManager::from_spec(&spec.accounts)?;
        let artifacts = ArtifactManager::empty();
        let mut nonces = NonceTracker::new();
        nonces.reset([0x33; 20], 7);
        let mut rng = StdRng::seed_from_u64(42);
        let mut expected_rng = rng.clone();
        let mut ctx = BuildContext::new(1, &spec.gas, &accounts, &artifacts, &mut nonces, &mut rng);
        let calls = sample_workload_calls(
            &SamplingAdapter,
            &spec,
            &MixItem::Sequence("pair".to_string()),
            &HashMap::new(),
            &mut ctx,
        )?;
        assert_eq!(calls.len(), 2);
        for call in calls {
            assert!(call.get("nonce").is_none());
            assert_eq!(
                call["from"],
                serde_json::to_value(accounts.get_by_index("users", 0)?.address())?
            );
            assert_eq!(
                call["value"],
                serde_json::to_value(U256::from(expected_rng.random::<u64>()))?
            );
        }
        assert_eq!(ctx.nonces.current(&[0x33; 20]), 7);
        assert_eq!(ctx.rng.random::<u64>(), StdRng::seed_from_u64(42).random::<u64>());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn initial_simulation_failure_aborts_before_emitting_workload() -> Result<()> {
        let app = axum::Router::new().route("/", axum::routing::post(|axum::Json(request): axum::Json<serde_json::Value>| async move {
            assert_eq!(request["method"], "eth_simulateV1");
            assert_eq!(request["params"][0]["blockStateCalls"][0]["calls"].as_array().unwrap().len(), 1);
            axum::Json(serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32000, "message": "simulation failed"}}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let rpc = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        tokio::task::spawn_blocking(move || {
            let spec = sampling_spec()?;
            let accounts = AccountManager::from_spec(&spec.accounts)?;
            let artifacts = ArtifactManager::empty();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(42);
            let mut ctx =
                BuildContext::new(1, &spec.gas, &accounts, &artifacts, &mut nonces, &mut rng);
            let mut output = NdjsonWriter::new(Vec::new());
            let result = generate_txs(
                &SamplingAdapter,
                &spec,
                GenerationConfig {
                    limit: GenerationLimit { count: Some(1), duration: None },
                    signing_workers: 1,
                    gas_sample_rpc: Some(&rpc),
                    gas_sample_interval: GAS_SAMPLE_INTERVAL,
                    gas_sample_batch: GAS_SAMPLE_BATCH,
                },
                &HashMap::new(),
                &mut ctx,
                &mut output,
            );
            assert!(result.is_err());
            assert_eq!(output.count(), 0);
            assert!(output.into_inner().is_empty());
            Ok::<_, eyre::Report>(())
        })
        .await??;
        server.abort();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_gas_refresh_does_not_pause_generation() -> Result<()> {
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().route("/", axum::routing::post(move |axum::Json(request): axum::Json<serde_json::Value>| {
            let counter = counter.clone();
            async move {
                // Every refresh after the first takes far longer than generating the workload.
                if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                axum::Json(serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "result": [{"gasUsed": "0x5208", "calls": [{"status": "0x1"}]}]}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let rpc = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let started = Instant::now();
        let written = tokio::task::spawn_blocking(move || {
            let spec = sampling_spec()?;
            let accounts = AccountManager::from_spec(&spec.accounts)?;
            let artifacts = ArtifactManager::empty();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(42);
            let mut ctx =
                BuildContext::new(1, &spec.gas, &accounts, &artifacts, &mut nonces, &mut rng);
            let mut output = NdjsonWriter::new(Vec::new());
            generate_txs(
                &SamplingAdapter,
                &spec,
                GenerationConfig {
                    limit: GenerationLimit { count: Some(100), duration: None },
                    signing_workers: 1,
                    gas_sample_rpc: Some(&rpc),
                    gas_sample_interval: Duration::ZERO,
                    gas_sample_batch: GAS_SAMPLE_BATCH,
                },
                &HashMap::new(),
                &mut ctx,
                &mut output,
            )
        })
        .await??;
        assert_eq!(written, 100);
        assert!(started.elapsed() < Duration::from_secs(5), "generation waited for a refresh");
        assert!(requests.load(std::sync::atomic::Ordering::SeqCst) >= 2, "no refresh started");
        server.abort();
        Ok(())
    }

    #[test]
    fn sampled_gas_estimates_skip_pruned_entries() -> Result<()> {
        let mut spec = selector_spec();
        spec.mix.retain(|entry| entry.weight > 0);
        let mut selector = WorkloadSelector::new(&spec, 100)?;
        let sampled: Vec<_> = selector.entries.iter().map(|entry| (entry.id, 10)).collect();
        let mut rng = StdRng::seed_from_u64(3);
        assert!(selector.pick(&mut rng, 1).is_some());
        assert!(selector.entries.len() < sampled.len());
        selector.set_sampled_gas_estimates(&sampled)?;
        assert!(selector.gas_weighted);
        assert!(selector.set_gas_estimates(&[10; 5]).is_err());
        Ok(())
    }

    #[test]
    fn gas_refresh_windows_cover_every_entry_once_per_pass() -> Result<()> {
        let selector = WorkloadSelector::new(&selector_spec(), u64::MAX)?;
        let ids: Vec<_> = selector.entries.iter().map(|entry| entry.id).collect();
        let mut cursor = 0;
        let mut sampled = Vec::new();
        loop {
            let (window, next) = selector.gas_refresh_window(cursor, 2);
            assert!(!window.is_empty() && window.len() <= 2);
            sampled.extend(window.iter().map(|entry| entry.id));
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        assert_eq!(sampled, ids);
        // A mix that fits in one window refreshes whole every pass.
        let (window, next) = selector.gas_refresh_window(0, GAS_SAMPLE_BATCH);
        assert_eq!(window.len(), ids.len());
        assert_eq!(next, 0);

        // Pruning mid-pass resumes at the next remaining entry.
        let mut pruned = WorkloadSelector::new(&selector_spec(), 100)?;
        assert!(pruned.pick(&mut StdRng::seed_from_u64(3), 1).is_some());
        let (window, next) = pruned.gas_refresh_window(3, 2);
        assert_eq!(window.iter().map(|entry| entry.id).collect::<Vec<_>>(), [4, 5]);
        assert_eq!(next, 0);
        Ok(())
    }

    #[test]
    fn gas_refresh_window_updates_only_its_entries() -> Result<()> {
        let mut selector = WorkloadSelector::new(&selector_spec(), u64::MAX)?;
        let all: Vec<_> = selector.entries.iter().map(|entry| (entry.id, 10)).collect();
        assert!(selector.set_sampled_gas_estimates(&all[1..]).is_err(), "first sample was partial");
        assert!(!selector.gas_weighted);
        selector.set_sampled_gas_estimates(&all)?;

        let (window, _) = selector.gas_refresh_window(0, 2);
        let refreshed: Vec<_> = window.iter().map(|entry| (entry.id, 100)).collect();
        selector.set_sampled_gas_estimates(&refreshed)?;
        for entry in &selector.entries {
            let gas = if refreshed.iter().any(|(id, _)| *id == entry.id) { 100.0 } else { 10.0 };
            assert!((entry.gas_weight - entry.weight as f64 / gas).abs() < f64::EPSILON);
        }
        let total: f64 = selector.entries.iter().map(|entry| entry.gas_weight).sum();
        assert!((selector.total_gas_weight - total).abs() < 1e-12);
        assert_eq!(
            selector.entries.last().unwrap().cumulative_gas_weight,
            selector.total_gas_weight
        );
        assert!(selector.set_sampled_gas_estimates(&[(all[0].0, 0)]).is_err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn gas_refresh_windows_smaller_than_the_mix_keep_generating() -> Result<()> {
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |axum::Json(request): axum::Json<serde_json::Value>| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::Json(serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "result": [{"gasUsed": "0x5208", "calls": [{"status": "0x1"}]}]}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let rpc = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let written = tokio::task::spawn_blocking(move || {
            // Three entries, so a pass of one-entry windows takes three refreshes.
            let mut spec = sampling_spec()?;
            spec.mix = [2, 1, 1]
                .into_iter()
                .map(|weight| txgen_core::MixEntry {
                    item: MixItem::Template("transfer".to_string()),
                    weight,
                })
                .collect();
            let accounts = AccountManager::from_spec(&spec.accounts)?;
            let artifacts = ArtifactManager::empty();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(42);
            let mut ctx =
                BuildContext::new(1, &spec.gas, &accounts, &artifacts, &mut nonces, &mut rng);
            let mut output = NdjsonWriter::new(Vec::new());
            generate_txs(
                &SamplingAdapter,
                &spec,
                GenerationConfig {
                    limit: GenerationLimit {
                        count: None,
                        duration: Some(Duration::from_millis(500)),
                    },
                    signing_workers: 1,
                    gas_sample_rpc: Some(&rpc),
                    gas_sample_interval: Duration::ZERO,
                    gas_sample_batch: 1,
                },
                &HashMap::new(),
                &mut ctx,
                &mut output,
            )
        })
        .await??;
        assert!(written > 0);
        // The first sample covers all three entries; a pass then takes three one-entry windows.
        assert!(
            requests.load(std::sync::atomic::Ordering::SeqCst) >= 6,
            "no refresh pass finished"
        );
        server.abort();
        Ok(())
    }

    #[test]
    fn refresh_expiry_moves_only_expiring_calls_ahead_of_the_send_time() {
        let mut calls = vec![
            serde_json::json!({"validBefore": "0x1", "validAfter": "0x1", "to": "0x00"}),
            serde_json::json!({"to": "0x00"}),
        ];
        refresh_expiry(&mut calls, 1_000);
        assert_eq!(calls[0]["validBefore"], format!("{:#x}", 1_000 + GAS_SAMPLE_VALID_FOR_SECS));
        assert!(calls[0].get("validAfter").is_none());
        assert_eq!(calls[1], serde_json::json!({"to": "0x00"}));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_gas_refresh_keeps_generating_with_previous_weights() -> Result<()> {
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |axum::Json(request): axum::Json<serde_json::Value>| {
                let counter = counter.clone();
                async move {
                    // Only the first sample succeeds.
                    let body = if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "result": [{"gasUsed": "0x5208", "calls": [{"status": "0x1"}]}]})
                    } else {
                        serde_json::json!({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32003, "message": "transaction expired"}})
                    };
                    axum::Json(body)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let rpc = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let written = tokio::task::spawn_blocking(move || {
            let spec = sampling_spec()?;
            let accounts = AccountManager::from_spec(&spec.accounts)?;
            let artifacts = ArtifactManager::empty();
            let mut nonces = NonceTracker::new();
            let mut rng = StdRng::seed_from_u64(42);
            let mut ctx =
                BuildContext::new(1, &spec.gas, &accounts, &artifacts, &mut nonces, &mut rng);
            let mut output = NdjsonWriter::new(Vec::new());
            generate_txs(
                &SamplingAdapter,
                &spec,
                GenerationConfig {
                    limit: GenerationLimit { count: Some(2_000), duration: None },
                    signing_workers: 1,
                    gas_sample_rpc: Some(&rpc),
                    gas_sample_interval: Duration::ZERO,
                    gas_sample_batch: GAS_SAMPLE_BATCH,
                },
                &HashMap::new(),
                &mut ctx,
                &mut output,
            )
        })
        .await??;
        assert_eq!(written, 2_000);
        assert!(requests.load(std::sync::atomic::Ordering::SeqCst) >= 2, "no refresh ran");
        server.abort();
        Ok(())
    }
}
