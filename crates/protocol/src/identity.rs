#![allow(
    clippy::disallowed_types,
    reason = "This module owns the UUID representation for registered identifiers."
)]

use std::fmt;

use anyhow::{Context, Result, ensure};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
pub use loro::Frontiers;
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};
use uuid::{Builder, Uuid};

fn parse_uuid(value: &str, field: &str) -> Result<Uuid> {
    let invalid = || anyhow::anyhow!("invalid_params: {field} must be a canonical UUID");
    let id = Uuid::parse_str(value).map_err(|_| invalid())?;
    if id.is_nil() || id.hyphenated().encode_lower(&mut Uuid::encode_buffer()) != value {
        return Err(invalid());
    }
    Ok(id)
}

/// Domain separation keeps deterministic UUIDs distinct across kinds of records.
fn stable_uuid(domain: &str, key: impl AsRef<[u8]>) -> Uuid {
    let digest = Sha256::new()
        .chain_update(domain)
        .chain_update([0])
        .chain_update(key)
        .finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    Builder::from_custom_bytes(bytes).into_uuid()
}

/// Validate a wire field whose semantic type is selected dynamically.
pub fn validate_uuid(value: &str, field: &str) -> Result<()> {
    parse_uuid(value, field).map(drop)
}

mod sealed {
    pub trait Registered {}
}

/// Only types declared in this module can identify an entity.
pub trait EntityId: sealed::Registered + Copy + Ord + fmt::Display {
    fn parse(value: &str, field: &str) -> Result<Self>;
}

/// Only IDs with a defined checkout lookup can appear in a pin.
pub trait Pinnable: EntityId {
    type Version: Clone + fmt::Debug + Eq + Serialize + serde::de::DeserializeOwned;
}

/// Fresh allocation is opt-in. Registering an ID only permits parsing it.
/// Deterministic records must go through their domain constructors.
///
/// ```compile_fail
/// use protocol::{DeltaId, RandomId};
/// let _ = DeltaId::random();
/// ```
///
/// ```compile_fail
/// use protocol::{PublicationId, RandomId};
/// let _ = PublicationId::random();
/// ```
pub trait RandomId: EntityId {
    fn random() -> Self;
}

macro_rules! identifier {
    (@random $name:ident) => {
        impl RandomId for $name {
            fn random() -> Self {
                Self(Uuid::new_v4())
            }
        }
    };
    (@derive $name:ident) => {
        impl $name {
            pub fn derive(domain: &str, key: impl AsRef<[u8]>) -> Self {
                Self(stable_uuid(domain, key))
            }
        }
    };
    ($($name:ident $(($($constructor:ident),+))?),+ $(,)?) => {$(
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String")]
        pub struct $name(Uuid);

        impl $name {
            pub fn parse(value: &str, field: &str) -> Result<Self> {
                parse_uuid(value, field).map(Self)
            }
        }

        $($(identifier!(@$constructor $name);)+)?

        impl sealed::Registered for $name {}
        impl EntityId for $name {
            fn parse(value: &str, field: &str) -> Result<Self> {
                Self::parse(value, field)
            }
        }

        impl TryFrom<String> for $name {
            type Error = anyhow::Error;
            fn try_from(value: String) -> Result<Self> { Self::parse(&value, stringify!($name)) }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(formatter)
            }
        }
    )+

    #[cfg(test)]
    const REGISTERED_IDS: &[&str] = &[$(stringify!($name)),+];

    #[test]
    fn registered_ids_use_canonical_strings() -> Result<()> {
        $(
            let id = $name(Uuid::new_v4());
            let text = id.to_string();
            assert_eq!($name::parse(&text, "id")?, id);
            assert_eq!(serde_json::to_value(id)?, text);
            assert_eq!(serde_json::from_value::<$name>(serde_json::json!(text))?, id);
            assert!($name::parse("00000000-0000-0000-0000-000000000000", "id").is_err());
            assert!($name::parse("ABCDEF01-0000-4000-8000-000000000001", "id").is_err());
        )+
        Ok(())
    }
    };
}

// Each line registers one key. Bare names expose only domain-specific
// constructors in addition to the common parsing and serialization API.
identifier!(
    SnapshotId(random),
    WorkspaceId(random),
    ThreadId(random),
    DocumentId(random),
    AnnotationId(random),
    ActorId(random, derive),
    RunId(random),
    TaskId(random),
    ClientId(random, derive),
    OperationId(random, derive),
    ReplicaId(random),
    ReviewSourceId(random),
    ReviewCandidateId,
    ReadReceiptId(random),
    ProposalId(random),
    EventId(random),
    InvocationReceiptId(random),
    ResponsibilityId(random),
    OccurrenceId(random),
    ConnectionId(random),
    ServerGenerationId(random),
    MessageId(random),
    DeltaId,
    PublicationId,
    ClaimId,
    ReplyId,
    ContextId,
    RootId,
    IntegrationCandidateId,
    VerificationId,
    StreamId,
    LanguageModelId,
    LanguageModelProviderId,
);

impl Pinnable for DocumentId {
    type Version = Version;
}

impl Pinnable for PublicationId {
    type Version = PublishedVersion;
}

/// A single-use bearer credential. Only the issuance response may reveal its value.
///
/// ```compile_fail
/// let _ = serde_json::to_value(protocol::ReviewGrant::issue());
/// ```
pub struct ReviewGrant(Uuid);

impl ReviewGrant {
    pub fn issue() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn parse(value: &str) -> Result<Self> {
        parse_uuid(value, "grant").map(Self)
    }

    /// The digest covers the canonical wire text, including hyphens.
    pub fn token_hash(&self) -> String {
        format!("{:x}", Sha256::digest(self.0.to_string().as_bytes()))
    }

    pub fn into_wire(self) -> String {
        self.0.to_string()
    }
}

impl fmt::Debug for ReviewGrant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ReviewGrant([redacted])")
    }
}

/// Only our native endpoint issues UUID-shaped ACP handles. External handles are opaque.
pub fn new_native_session_id() -> String {
    Uuid::new_v4().to_string()
}

/// The ACP adapter owns the prompt ID. Provider call IDs have separate lifetimes.
pub fn new_acp_prompt_id() -> String {
    Uuid::new_v4().to_string()
}

impl ReplicaId {
    /// A primary cursor uses the replica UUID. Sibling sequences are independent.
    pub fn stream_for(self, child: Option<ThreadId>) -> StreamId {
        match child {
            None => StreamId(self.0),
            Some(thread) => StreamId(stable_uuid("stream", format!("{self}/{thread}"))),
        }
    }
}

/// Only the owner qualifies shared issuers. Local operations already have an owner.
impl OperationId {
    pub fn for_client(self, uid: u32, client: ClientId) -> Result<Self> {
        Ok(Self::derive(
            "shared-operation",
            serde_json::to_vec(&(uid, client, self))?,
        ))
    }

    pub fn qualify(self, child: Option<ThreadId>) -> QualifiedOperationId {
        QualifiedOperationId(match child {
            None => self,
            Some(thread) => Self::derive("branch-operation", format!("{thread}/{self}")),
        })
    }
}

/// A mutation key after issuer resolution and branch selection. No wire decoder.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct QualifiedOperationId(OperationId);

impl fmt::Display for QualifiedOperationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl ClaimId {
    /// Call only after applying issuer and branch scoping to the operation.
    pub fn from_operation(operation: QualifiedOperationId) -> Self {
        Self(operation.0.0)
    }

    pub fn preview(candidate: IntegrationCandidateId) -> Self {
        Self(stable_uuid("preview", candidate.to_string()))
    }
}

impl ReplyId {
    /// Observed replies reference the qualified operation's exact UUID.
    pub fn from_operation(operation: QualifiedOperationId) -> Self {
        Self(operation.0.0)
    }
}

// Byte lengths make arbitrary provider paths and model names unambiguous.
// The domains and big-endian u64 framing are part of the durable session key.
fn model_uuid(domain: &str, fields: &[&[u8]]) -> Uuid {
    let mut key = Vec::new();
    for field in fields {
        key.extend_from_slice(&(field.len() as u64).to_be_bytes());
        key.extend_from_slice(field);
    }
    stable_uuid(domain, key)
}

impl LanguageModelProviderId {
    pub fn from_config(key: &str, selection: &str, route: &str, endpoint: &str) -> Self {
        Self(model_uuid(
            "language-model-provider/v1",
            &[
                key.as_bytes(),
                selection.as_bytes(),
                route.as_bytes(),
                endpoint.as_bytes(),
            ],
        ))
    }
}

impl LanguageModelId {
    pub fn from_provider(provider: LanguageModelProviderId, upstream: &str) -> Self {
        Self(model_uuid(
            "language-model/v1",
            &[provider.0.as_bytes(), upstream.as_bytes()],
        ))
    }
}

impl ContextId {
    pub fn from_seed(seed: &[u8]) -> Self {
        Self(stable_uuid("context", seed))
    }
}

impl TaskId {
    /// One scheduled root task per occurrence, including a reservation on denial.
    /// Unscheduled and spawned tasks allocate independently.
    pub fn for_occurrence(occurrence: OccurrenceId) -> Self {
        Self(stable_uuid(
            "teammates:task:occurrence:v1",
            occurrence.0.as_bytes(),
        ))
    }
}

impl ReviewCandidateId {
    /// A source permits one stage. The predictable key proves neither staging nor authority.
    ///
    /// ```compile_fail
    /// use protocol::{RandomId, ReviewCandidateId};
    /// let _ = ReviewCandidateId::random();
    /// ```
    pub fn for_source(source: ReviewSourceId) -> Self {
        Self(stable_uuid(
            "teammates:review:candidate:v1",
            source.0.as_bytes(),
        ))
    }
}

impl IntegrationCandidateId {
    pub fn from_comparison(encoded: &str) -> Self {
        Self(stable_uuid("candidate", encoded))
    }
}

impl VerificationId {
    pub fn from_evidence(encoded: &str) -> Self {
        Self(stable_uuid("verification", encoded))
    }
}

impl DeltaId {
    /// Receipts store an already qualified key. Reapplying branch scope changes its bytes.
    pub fn matches_receipt(self, thread: ThreadId, stored: OperationId) -> bool {
        self == Self::from_operation(thread, QualifiedOperationId(stored))
    }

    pub fn from_operation(thread: ThreadId, operation: QualifiedOperationId) -> Self {
        Self(stable_uuid("delta", format!("{thread}/{operation}")))
    }
}

/// A scoped Loro checkout, including detached states with no publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Version {
    pub thread_id: ThreadId,
    #[serde(with = "frontiers")]
    pub frontiers: Frontiers,
}

impl Version {
    pub fn new(thread_id: ThreadId, frontiers: Frontiers) -> Self {
        Self {
            thread_id,
            frontiers,
        }
    }
}

/// Only publication identifiers carry a local log position. Decoding a pin
/// does not establish membership in a Thread's admitted history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedVersion {
    #[serde(flatten)]
    pub checkout: Version,
    pub revision: u64,
}

/// An entity observed at a particular checkout. Keep the stable UUID alone
/// for routing and storage. The owning thread checks the thread ID and
/// history when resolving the version.
///
/// ```compile_fail
/// fn pin_run(_: protocol::Identifier<protocol::RunId>) {}
/// ```
///
/// ```compile_fail
/// fn pin_connection(_: protocol::Identifier<protocol::ConnectionId>) {}
/// ```
///
/// ```compile_fail
/// use protocol::Identifier;
/// fn unregistered(_: Identifier<String>) {}
/// ```
///
/// ```compile_fail
/// use protocol::{ReviewCandidateId, IntegrationCandidateId};
/// let _: ReviewCandidateId = IntegrationCandidateId::from_comparison("example");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identifier<Id: Pinnable> {
    pub uuid: Id,
    pub version: Id::Version,
}

/// Authorship belongs to the admitted checkout. A pin alone never conveys authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "PublicationRecord")]
pub struct Publication {
    pub id: Identifier<PublicationId>,
    pub actor: crate::Actor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationRecord {
    id: Identifier<PublicationId>,
    #[serde(deserialize_with = "crate::actor::deserialize_snapshot")]
    actor: crate::Actor,
}

impl TryFrom<PublicationRecord> for Publication {
    type Error = anyhow::Error;

    fn try_from(record: PublicationRecord) -> Result<Self> {
        ensure!(
            (record.id.revision() == 0) == (record.actor.kind == crate::ActorKind::Origin),
            "only revision zero may have the origin actor"
        );
        ensure!(
            record.id
                == Identifier::publication(
                    record.id.version.checkout.clone(),
                    record.id.revision()
                ),
            "inconsistent publication identity"
        );
        Ok(Self {
            id: record.id,
            actor: record.actor,
        })
    }
}

impl Publication {
    pub fn origin(checkout: Version) -> Self {
        Self {
            id: Identifier::publication(checkout, 0),
            actor: crate::Actor::origin(),
        }
    }
}

impl Identifier<PublicationId> {
    /// The immutable checkout determines the UUID. Its local ordinal is
    /// checked independently against the owning Thread's publication log.
    pub fn publication(checkout: Version, revision: u64) -> Self {
        let key = format!(
            "{}/{}",
            checkout.thread_id,
            encode_frontiers(&checkout.frontiers)
        );
        Self {
            uuid: PublicationId(stable_uuid("publication", key)),
            version: PublishedVersion { checkout, revision },
        }
    }

    pub fn thread_id(&self) -> ThreadId {
        self.version.checkout.thread_id
    }

    pub fn frontiers(&self) -> &Frontiers {
        &self.version.checkout.frontiers
    }

    pub fn revision(&self) -> u64 {
        self.version.revision
    }
}

impl WorkspaceId {
    pub fn primary_thread_id(self) -> ThreadId {
        ThreadId(stable_uuid("thread", self.to_string()))
    }

    pub fn root_id(self) -> RootId {
        RootId(stable_uuid("root", self.0.as_bytes()))
    }
}

impl DocumentId {
    /// Keep child syntax separate from the live editor's per-document bindings.
    pub fn semantic_key(self, child: Option<ThreadId>) -> String {
        match child {
            None => self.to_string(),
            Some(thread) => stable_uuid("semantic-file", format!("{thread}/{self}")).to_string(),
        }
    }

    pub fn buffer_number(self) -> u64 {
        self.0.as_u64_pair().1.max(1)
    }
}

/// Canonical base64 for a causal position. The owning Thread is selected separately.
pub fn encode_frontiers(value: &Frontiers) -> String {
    BASE64.encode(value.encode())
}

pub fn decode_frontiers(encoded: &str) -> Result<Frontiers> {
    let bytes = BASE64
        .decode(encoded)
        .context("invalid_params: invalid frontier encoding")?;
    let value = Frontiers::decode(&bytes).context("invalid_params: invalid Loro frontiers")?;
    ensure!(
        value.encode() == bytes,
        "invalid_params: noncanonical frontiers"
    );
    Ok(value)
}

pub mod frontiers {
    use serde::Deserializer;
    use serde::de::Error;

    use super::*;

    pub fn serialize<S: Serializer>(value: &Frontiers, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode_frontiers(value))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Frontiers, D::Error> {
        decode_frontiers(&String::deserialize(deserializer)?).map_err(D::Error::custom)
    }

    pub mod optional {
        use super::*;

        pub fn serialize<S: Serializer>(
            value: &Option<Frontiers>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            value.as_ref().map(encode_frontiers).serialize(serializer)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<Frontiers>, D::Error> {
            Option::<String>::deserialize(deserializer)?
                .as_deref()
                .map(decode_frontiers)
                .transpose()
                .map_err(D::Error::custom)
        }
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroDoc;

    use super::*;

    #[test]
    fn native_handles_are_canonical_and_fresh() -> Result<()> {
        let first = new_native_session_id();
        validate_uuid(&first, "sessionId")?;
        assert_ne!(first, new_native_session_id());
        Ok(())
    }

    #[test]
    fn durable_identity_vectors() -> Result<()> {
        let key = "10000000-0000-4000-8000-000000000001";
        let occurrence = OccurrenceId::parse(key, "occurrence_id")?;
        let source = ReviewSourceId::parse(key, "source_id")?;
        assert_eq!(
            TaskId::for_occurrence(occurrence).to_string(),
            "cfdd367f-0412-8ebc-b087-94f69a3fa9ef"
        );
        assert_eq!(
            ReviewCandidateId::for_source(source).to_string(),
            "013fe1dc-f308-8eb1-a669-5fc5dc1d3e50"
        );
        let workspace = WorkspaceId::parse(key, "workspace_id")?;
        let thread = workspace.primary_thread_id();
        let replica = ReplicaId::parse(key, "replica_id")?;
        let client = ClientId::parse(key, "client_id")?;
        let operation = OperationId::parse(key, "op_id")?;
        let issued = operation.for_client(42, client)?;
        let qualified = issued.qualify(Some(thread));
        let provider = LanguageModelProviderId::from_config("p", "s", "chat", "url");
        assert_ne!(issued, operation.for_client(42, ClientId::random())?);
        assert_ne!(issued, operation.for_client(43, client)?);
        assert_ne!(qualified, issued.qualify(None));
        assert_eq!(replica.stream_for(None).to_string(), key);
        assert_eq!(issued.qualify(None).to_string(), issued.to_string());
        assert_eq!(
            ClaimId::from_operation(qualified).to_string(),
            ReplyId::from_operation(qualified).to_string()
        );
        assert_eq!(
            workspace.root_id().to_string(),
            "ba0c31ea-60ca-8efc-8d28-547aacffb9d1"
        );
        assert_eq!(thread.to_string(), "637e13af-85ee-8bda-a3c5-5eb1ada6f1b6");
        assert_eq!(
            replica.stream_for(Some(thread)).to_string(),
            "5d6265ad-9840-864d-a344-d6ece4b730b7"
        );
        assert_eq!(issued.to_string(), "40c17899-0403-8224-8926-5d35b64990e5");
        assert_eq!(
            qualified.to_string(),
            "082cf779-d44e-8f59-b092-cb91a7e21dd1"
        );
        assert_eq!(
            DeltaId::from_operation(thread, qualified).to_string(),
            "dc17439e-6ef9-85b7-bfe6-0f5b612d00b1"
        );
        assert_eq!(
            Publication::origin(Version::new(thread, Frontiers::new()))
                .id
                .uuid
                .to_string(),
            "12a95663-5948-821b-b3bf-fbd3d518bb31"
        );
        assert_eq!(
            ContextId::from_seed("🙂".as_bytes()).to_string(),
            "ae8f6d86-f17f-8582-8cf8-75ff472bf6e2"
        );
        assert_eq!(
            IntegrationCandidateId::from_comparison("🙂").to_string(),
            "4d5b91c3-df9e-8480-9ec2-cf5d1b2c383e"
        );
        assert_eq!(
            VerificationId::from_evidence("🙂").to_string(),
            "1a9ce615-463f-8065-8253-fe0c814bddb2"
        );
        assert_eq!(provider.to_string(), "a5d3f342-0b02-87a4-ab29-52dcc63a7e4a");
        assert_eq!(
            LanguageModelId::from_provider(provider, "模型").to_string(),
            "525a956c-a42d-8f75-9b2d-080c2f531c2e"
        );
        assert_eq!(
            crate::Actor::system().id.to_string(),
            "5d6c8307-6d2a-85bd-a1df-5452037ff2bc"
        );
        assert_eq!(
            crate::Actor::origin().id.to_string(),
            "3ab70c6a-378f-8609-9264-1ac0864633ab"
        );
        Ok(())
    }

    #[test]
    fn model_identity_frames_each_component() {
        let provider = LanguageModelProviderId::from_config;
        let a = provider("a", "b/c", "chat", "https://example.org/v1");
        assert_ne!(a, provider("a/b", "c", "chat", "https://example.org/v1"));
        assert_ne!(
            a,
            provider("a", "b/c", "responses", "https://example.org/v1")
        );
        let model = LanguageModelId::from_provider;
        assert_ne!(model(a, "org/a:b"), model(a, "org:a/b"));
        assert_ne!(model(a, "org/a:b"), model(a, "org/A:b"));
        assert_ne!(a.to_string(), model(a, "org/a:b").to_string());
    }

    #[test]
    fn readme_lists_every_registered_id_once() {
        let documented: Vec<_> = include_str!("../README.md")
            .lines()
            .skip_while(|line| *line != "## Identifier registry")
            .skip(1)
            .take_while(|line| !line.starts_with("## "))
            .filter_map(|line| {
                line.strip_prefix("| `")?
                    .split_once("` |")
                    .map(|(name, _)| name)
            })
            .collect();
        assert_eq!(documented, REGISTERED_IDS);
    }

    #[test]
    fn credential_and_acp_prompt_are_canonical_and_independent() -> Result<()> {
        let grant = ReviewGrant::issue();
        assert_eq!(format!("{grant:?}"), "ReviewGrant([redacted])");
        let digest = grant.token_hash();
        let wire = grant.into_wire();
        assert_eq!(ReviewGrant::parse(&wire)?.token_hash(), digest);
        assert_eq!(digest, format!("{:x}", Sha256::digest(wire.as_bytes())));
        assert!(ReviewGrant::parse("00000000-0000-0000-0000-000000000000").is_err());
        assert!(ReviewGrant::parse("ABCDEF01-0000-4000-8000-000000000001").is_err());
        let prompt = new_acp_prompt_id();
        validate_uuid(&prompt, "tool_call_id")?;
        assert_ne!(prompt, new_acp_prompt_id());
        Ok(())
    }

    #[test]
    fn streams_and_semantic_keys_use_distinct_scopes() {
        let replica = ReplicaId::random();
        let file = DocumentId::random();
        let left = ThreadId::random();
        let right = ThreadId::random();
        assert_eq!(replica.stream_for(None).to_string(), replica.to_string());
        assert_eq!(file.semantic_key(None), file.to_string());
        assert_ne!(
            replica.stream_for(Some(left)),
            replica.stream_for(Some(right))
        );
        assert_ne!(
            replica.stream_for(Some(left)),
            ReplicaId::random().stream_for(Some(left))
        );
        assert_ne!(
            file.semantic_key(Some(left)),
            file.semantic_key(Some(right))
        );
        assert_eq!(
            replica.stream_for(Some(left)).0,
            stable_uuid("stream", format!("{replica}/{left}"))
        );
        assert_eq!(
            file.semantic_key(Some(left)),
            stable_uuid("semantic-file", format!("{left}/{file}")).to_string()
        );
    }

    #[test]
    fn a_pin_changes_without_rekeying_the_entity() -> Result<()> {
        let doc = LoroDoc::new();
        let thread_id = ThreadId::random();
        let uuid = DocumentId::random();
        let before = Identifier {
            uuid,
            version: Version::new(thread_id, doc.state_frontiers()),
        };
        doc.get_text("text").insert(0, "abc")?;
        let after = Identifier {
            uuid,
            version: Version::new(thread_id, doc.state_frontiers()),
        };
        assert_ne!(before, after);
        assert_eq!(before.uuid, after.uuid);
        let mut wire = serde_json::to_value(&after)?;
        assert_eq!(wire["uuid"], uuid.to_string());
        assert_eq!(
            wire["version"]["frontiers"],
            encode_frontiers(&after.version.frontiers)
        );
        assert_eq!(
            serde_json::from_value::<Identifier<DocumentId>>(wire.clone())?,
            after
        );
        wire["uuid"] = format!("{uuid}@1").into();
        assert!(serde_json::from_value::<Identifier<DocumentId>>(wire).is_err());
        assert!(DocumentId::parse(&format!("{uuid}@1"), "document_id").is_err());
        assert!(decode_frontiers(&format!("{uuid}@1:AA==")).is_err());
        Ok(())
    }

    #[test]
    fn internal_snapshots_require_canonical_identity_and_revision() -> Result<()> {
        let checkout = Version::new(ThreadId::random(), Frontiers::new());
        let origin = Publication::origin(checkout.clone());
        let system = Publication {
            id: Identifier::publication(checkout, 1),
            actor: crate::Actor::system(),
        };
        for publication in [&origin, &system] {
            let wire = serde_json::to_value(publication)?;
            assert_eq!(
                &serde_json::from_value::<Publication>(wire.clone())?,
                publication
            );
            for field in ["id", "name", "grants", "kind"] {
                let mut forged = wire.clone();
                forged["actor"][field] = serde_json::Value::Null;
                assert!(serde_json::from_value::<Publication>(forged).is_err());
            }
            let mut forged = wire;
            forged["id"]["version"]["revision"] = serde_json::json!(1 - publication.id.revision());
            assert!(serde_json::from_value::<Publication>(forged).is_err());
        }
        Ok(())
    }

    #[test]
    fn publication_pins_require_a_scoped_version_and_revision() -> Result<()> {
        let thread = ThreadId::random();
        let checkout = Version::new(thread, Frontiers::new());
        let origin = Identifier::publication(checkout.clone(), 0);
        let wire = serde_json::to_value(&origin)?;
        assert_eq!(
            wire,
            serde_json::json!({"uuid":origin.uuid, "version":{"thread_id":thread, "frontiers":"AA==", "revision":0}})
        );
        assert_eq!(
            serde_json::from_value::<Identifier<PublicationId>>(wire.clone())?,
            origin
        );
        assert_ne!(
            origin.uuid,
            Identifier::publication(Version::new(ThreadId::random(), Frontiers::new()), 0).uuid
        );
        for key in ["thread_id", "frontiers", "revision"] {
            let mut damaged = wire.clone();
            damaged["version"]
                .as_object_mut()
                .context("missing version")?
                .remove(key);
            assert!(serde_json::from_value::<Identifier<PublicationId>>(damaged).is_err());
        }
        assert!(serde_json::from_value::<Identifier<DocumentId>>(wire).is_err());
        assert!(
            serde_json::from_value::<Identifier<DocumentId>>(serde_json::json!({
                "uuid":DocumentId::random(),"thread_id":thread,"frontiers":"AA=="
            }))
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn frontiers_are_canonical_and_have_no_thread_prefix() -> Result<()> {
        assert_eq!(encode_frontiers(&Frontiers::new()), "AA==");
        assert_eq!(encode_frontiers(&decode_frontiers("AQEA")?), "AQEA");
        for token in ["10000000-0000-4000-8000-000000000001:AA==", "!", "AAA=", ""] {
            assert!(decode_frontiers(token).is_err(), "{token}");
        }
        Ok(())
    }

    #[test]
    fn ids_and_frontiers_retain_wire_identity() -> Result<()> {
        let id = DocumentId::random();
        let uuid = id.0;
        assert_eq!(serde_json::to_value(id)?, serde_json::to_value(uuid)?);
        assert!(
            serde_json::from_value::<DocumentId>(serde_json::json!(uuid.simple().to_string()))
                .is_err()
        );
        assert!(serde_json::from_value::<ThreadId>(serde_json::json!(Uuid::nil())).is_err());
        let doc = LoroDoc::new();
        doc.get_text("test").insert(0, "ok")?;
        let workspace = WorkspaceId::random();
        let primary = workspace.primary_thread_id();
        let fork = ThreadId::random();
        let pin = Identifier {
            uuid: id,
            version: Version::new(primary, doc.state_frontiers()),
        };
        let other = Identifier {
            version: Version::new(fork, doc.state_frontiers()),
            ..pin.clone()
        };
        assert_eq!(pin.version.frontiers, other.version.frontiers);
        assert_ne!(pin, other);
        Ok(())
    }
}
