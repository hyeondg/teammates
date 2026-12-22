use anyhow::{Result, ensure};
use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{ActorId, Grants, Permission, RandomId, ToolPermissionMode};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActorKind {
    System,
    Origin,
    Human,
    Agent {
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_id: Option<ActorId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Actor {
    #[serde(flatten)]
    pub kind: ActorKind,
    pub id: ActorId,
    pub name: String,
    /// Effective permissions for this observation. Only owner-resolved actors authorize work.
    pub grants: Grants,
}

static SYSTEM_ID: std::sync::LazyLock<ActorId> =
    std::sync::LazyLock::new(|| ActorId::derive("teammates:actor:internal", "system"));
static ORIGIN_ID: std::sync::LazyLock<ActorId> =
    std::sync::LazyLock::new(|| ActorId::derive("teammates:actor:internal", "origin"));

/// Registry routing only. A UUID-shaped key never authenticates its holder.
#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ProfileKey(String);

impl TryFrom<String> for ProfileKey {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        ensure!(
            (1..=64).contains(&value.len())
                && value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)),
            "invalid agent profile key"
        );
        Ok(Self(value))
    }
}

impl std::borrow::Borrow<str> for ProfileKey {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for ProfileKey {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ProfileKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Private execution namespace. Delegated runs must never select a registry profile by label.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum ExecutionLabel {
    Profile(ProfileKey),
    Delegated(ActorId),
}

impl TryFrom<String> for ExecutionLabel {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        match value.strip_prefix("subagent:") {
            Some(id) => Ok(Self::Delegated(ActorId::parse(id, "delegated actor")?)),
            None => Ok(Self::Profile(value.try_into()?)),
        }
    }
}

impl std::fmt::Display for ExecutionLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Profile(key) => f.write_str(key),
            Self::Delegated(id) => write!(f, "subagent:{id}"),
        }
    }
}

impl From<ExecutionLabel> for String {
    fn from(label: ExecutionLabel) -> Self {
        label.to_string()
    }
}

impl Actor {
    /// Internal service attribution. This identity never grants an ACP capability.
    pub fn system() -> Self {
        Self {
            kind: ActorKind::System,
            id: *SYSTEM_ID,
            name: "System".into(),
            grants: Grants::default(),
        }
    }

    /// Revision zero is infrastructure-owned, even when a person requested the fork.
    pub fn origin() -> Self {
        Self {
            kind: ActorKind::Origin,
            id: *ORIGIN_ID,
            name: "Origin".into(),
            grants: Grants::default(),
        }
    }

    pub fn is_internal(&self) -> bool {
        matches!(self.kind, ActorKind::System | ActorKind::Origin)
    }

    /// Applies the owner-selected profile after delegation and run-specific restrictions.
    pub fn with_grants(mut self, grants: Grants) -> Self {
        self.grants = match self.kind {
            ActorKind::System | ActorKind::Origin => Grants::default(),
            ActorKind::Human => Grants::HUMAN,
            ActorKind::Agent { parent_id: None } => grants.effective(),
            ActorKind::Agent { parent_id: Some(_) } => grants.intersect(self.grants),
        };
        self
    }

    /// Checks a tool operation independently of transport and resource scope.
    pub fn decision(&self, permission: Permission, target: &str) -> ToolPermissionMode {
        match self.kind {
            ActorKind::System | ActorKind::Origin => ToolPermissionMode::Deny,
            ActorKind::Human => ToolPermissionMode::Allow,
            ActorKind::Agent { .. } => self.grants.decision(permission, target),
        }
    }

    /// Only disclose negotiated capabilities to the ACP endpoint.
    pub fn access_metadata(&self) -> serde_json::Value {
        match self.kind {
            ActorKind::System | ActorKind::Origin => serde_json::Value::Null,
            ActorKind::Human => serde_json::json!({"role":"human","grants":Grants::HUMAN}),
            ActorKind::Agent { .. } => {
                serde_json::json!({"role":"agent","grants":{
                    "allow_read_file":self.grants.allow_read_file,
                    "allow_read_context":self.grants.allow_read_context,
                    "allow_drafts":self.grants.enabled(Permission::ProposeEdit)
                }})
            }
        }
    }

    pub fn valid_name(name: &str) -> bool {
        !name.trim().is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
    }

    pub fn human(replica: &str, principal: &str, name: &str) -> Self {
        // GitHub IDs are global. UIDs and token names belong to one owner.
        let key = if principal.starts_with("github:") {
            principal.to_owned()
        } else {
            format!("{replica}:{principal}")
        };
        Self {
            kind: ActorKind::Human,
            grants: Grants::HUMAN,
            id: ActorId::derive("teammates:actor:human", key),
            name: name.trim().to_owned(),
        }
    }

    pub fn agent(replica: &str, agent: &str, name: Option<&str>) -> Self {
        let name = name.unwrap_or(agent);
        Self {
            grants: Grants::default(),
            kind: ActorKind::Agent { parent_id: None },
            // This namespace is an intentional identity reset. Never inherit grants by profile
            // name.
            id: ActorId::derive("teammates:actor:agent", format!("{replica}:agent:{agent}")),
            name: name.trim().to_owned(),
        }
    }

    /// A fork receives a fresh identity and a snapshot of its immediate parent's policy.
    pub fn fork(&self) -> Result<Self> {
        ensure!(
            matches!(self.kind, ActorKind::Agent { .. }),
            "only agents can fork"
        );
        Ok(Self {
            kind: ActorKind::Agent {
                parent_id: Some(self.id),
            },
            id: ActorId::random(),
            ..self.clone()
        })
    }

    pub fn delegated_agent(&self, name: &str) -> Result<Self> {
        ensure!(Self::valid_name(name), "invalid delegated agent name");
        let mut child = self.fork()?;
        child.name = name.trim().to_owned();
        Ok(child)
    }
}

impl<'de> Deserialize<'de> for Actor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_actor(deserializer, false)
    }
}

pub(crate) fn deserialize_snapshot<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Actor, D::Error> {
    deserialize_actor(deserializer, true)
}

fn deserialize_actor<'de, D: Deserializer<'de>>(
    deserializer: D,
    snapshot: bool,
) -> Result<Actor, D::Error> {
    struct ActorVisitor {
        snapshot: bool,
    }

    impl<'de> Visitor<'de> for ActorVisitor {
        type Value = Actor;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an actor")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Actor, M::Error> {
            let (mut kind, mut id, mut name, mut parent_id, mut grants) =
                (None, None, None, None, None);
            while let Some(key) = map.next_key::<String>()? {
                match key.as_str() {
                    "kind" if kind.is_none() => kind = Some(map.next_value::<String>()?),
                    "id" if id.is_none() => id = Some(map.next_value()?),
                    "name" if name.is_none() => name = Some(map.next_value::<String>()?),
                    "parent_id" if parent_id.is_none() => {
                        parent_id = Some(map.next_value::<Option<ActorId>>()?)
                    }
                    "grants" if grants.is_none() => grants = Some(map.next_value::<Grants>()?),
                    _ => {
                        return Err(M::Error::custom(format_args!(
                            "unknown or duplicate actor field {key}"
                        )));
                    }
                }
            }
            let id = id.ok_or_else(|| M::Error::missing_field("id"))?;
            let name = name.ok_or_else(|| M::Error::missing_field("name"))?;
            if !Actor::valid_name(&name) {
                return Err(M::Error::custom("invalid Actor name"));
            }
            if self.snapshot && matches!(kind.as_deref(), Some("system" | "origin")) {
                let actor = if kind.as_deref() == Some("system") {
                    Actor::system()
                } else {
                    Actor::origin()
                };
                if id != actor.id
                    || name != actor.name
                    || parent_id.is_some()
                    || grants.as_ref() != Some(&actor.grants)
                {
                    return Err(M::Error::custom("invalid internal actor snapshot"));
                }
                return Ok(actor);
            }
            let parent_id = parent_id.flatten();
            for reserved in [*SYSTEM_ID, *ORIGIN_ID] {
                if id == reserved || parent_id == Some(reserved) {
                    return Err(M::Error::custom("reserved actor identity"));
                }
            }
            if self.snapshot
                && kind.as_deref() == Some("human")
                && grants.as_ref() != Some(&Grants::HUMAN)
            {
                return Err(M::Error::custom("invalid human actor snapshot"));
            }
            let (kind, grants) = match kind.as_deref() {
                Some("human") if parent_id.is_none() => (ActorKind::Human, Grants::HUMAN),
                Some("human") => {
                    return Err(M::Error::custom("a human Actor cannot have a parent"));
                }
                Some("agent") if parent_id == Some(id) => {
                    return Err(M::Error::custom("an Actor cannot be its own parent"));
                }
                Some("agent") => (
                    ActorKind::Agent { parent_id },
                    grants
                        .ok_or_else(|| M::Error::missing_field("grants"))?
                        .effective(),
                ),
                Some(_) => return Err(M::Error::custom("invalid Actor kind")),
                None => return Err(M::Error::missing_field("kind")),
            };
            Ok(Actor {
                kind,
                id,
                name,
                grants,
            })
        }
    }

    deserializer.deserialize_map(ActorVisitor { snapshot })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn internal_actors_are_reserved_and_cannot_authorize_tools() {
        assert_ne!(Actor::origin().id, Actor::system().id);
        for actor in [Actor::system(), Actor::origin()] {
            assert!(serde_json::from_value::<Actor>(json!(actor)).is_err());
            assert_eq!(
                actor.decision(Permission::ReadFile, "file"),
                ToolPermissionMode::Deny
            );
            assert!(actor.fork().is_err());
            let mut human = json!(Actor::human("owner", "uid:1", "A"));
            human["id"] = json!(actor.id);
            assert!(serde_json::from_value::<Actor>(human).is_err());
            let mut agent = json!(Actor::agent("owner", "agent", None));
            agent["parent_id"] = json!(actor.id);
            assert!(serde_json::from_value::<Actor>(agent).is_err());
        }
    }

    #[test]
    fn only_global_principals_share_identity_across_replicas() {
        assert_eq!(
            Actor::human("a", "github:42", "first").id,
            Actor::human("b", "github:42", "renamed").id
        );
        assert_ne!(
            Actor::human("a", "uid:1", "Sam").id,
            Actor::human("b", "uid:1", "Sam").id
        );
        assert_ne!(
            Actor::agent("a", "review", None).id,
            Actor::agent("b", "review", None).id
        );
    }

    #[test]
    fn routing_and_execution_never_supply_authority() -> Result<()> {
        let parent = Actor::agent("owner", "lead", None);
        let key = ProfileKey::try_from(parent.id.to_string())?;
        assert_ne!(Actor::agent("owner", &key, None).id, parent.id);
        let delegated = parent.delegated_agent("Reviewer")?;
        let label = ExecutionLabel::Delegated(delegated.id);
        let encoded = json!(label);
        assert_eq!(encoded, format!("subagent:{}", delegated.id));
        assert_eq!(
            serde_json::from_value::<ExecutionLabel>(encoded.clone())?,
            label
        );
        assert!(serde_json::from_value::<ProfileKey>(encoded).is_err());
        for invalid in ["", "bad key", "subagent:invalid", &"a".repeat(65)] {
            assert!(ExecutionLabel::try_from(invalid.to_owned()).is_err());
        }
        Ok(())
    }

    #[test]
    fn principal_namespaces_are_stable() {
        assert_eq!(
            Actor::agent("owner", "lead", None).id.to_string(),
            "f09ce80c-2f69-89d4-bd0a-5f18a8430661"
        );
        assert_eq!(
            Actor::human("owner", "github:42", "Sam").id.to_string(),
            "63bb77a3-9a5c-8a7e-9e0b-ead434733c0c"
        );
        assert_eq!(
            Actor::agent("owner", "lead", None).id,
            Actor::agent("owner", "lead", Some("Lead")).id
        );
    }

    #[test]
    fn actor_round_trips_with_one_uuid_and_a_typed_parent() -> Result<()> {
        let parent = Actor::agent("owner", "lead", Some("Lead"));
        assert_eq!(
            json!(parent),
            json!({"kind":"agent","id":parent.id,"name":"Lead","grants":Grants::default()})
        );
        let parent_id: ActorId = parent.id;
        let child = parent.delegated_agent("Reviewer")?;
        let value = json!(child);
        assert_eq!(
            value,
            json!({"kind":"agent","id":child.id.to_string(),"name":"Reviewer","parent_id":parent_id.to_string(),"grants":Grants::default()})
        );
        let restored: Actor = serde_json::from_value(value)?;
        assert_eq!(restored.id, child.id);
        assert_eq!(restored.kind, child.kind);
        Ok(())
    }

    #[test]
    fn forks_preserve_restrictions_and_link_each_generation() -> Result<()> {
        let mut root =
            Actor::agent("owner", "lead", None).with_grants(serde_json::from_value(json!({
                "tool_permissions":{"default":"deny","tools":{"read_file":{"default":"confirm"}}}
            }))?);
        let fork = root.fork()?;
        assert_ne!(root.id, fork.id);
        assert_eq!(root.name, fork.name);
        assert_eq!(
            fork.kind,
            ActorKind::Agent {
                parent_id: Some(root.id)
            }
        );
        root.grants = Grants::HUMAN;
        let child = fork.delegated_agent("Reviewer")?.with_grants(Grants::HUMAN);
        assert_eq!(
            child.kind,
            ActorKind::Agent {
                parent_id: Some(fork.id)
            }
        );
        assert_eq!(
            child.decision(Permission::ReadFile, "file"),
            ToolPermissionMode::Confirm
        );
        assert_eq!(
            child.decision(Permission::ReadContext, "file"),
            ToolPermissionMode::Deny
        );
        assert!(Actor::human("owner", "local", "Human").fork().is_err());
        assert!(root.delegated_agent(" ").is_err());
        Ok(())
    }

    #[test]
    fn grants_round_trip_without_changing_identity_or_parentage() -> Result<()> {
        let parent = Actor::agent("owner", "lead", None);
        let child = parent
            .with_grants(Grants::HUMAN)
            .delegated_agent("writer")?;
        let mut wire = json!(child);
        let restored: Actor = serde_json::from_value(wire.clone())?;
        assert_eq!(restored.kind, child.kind);
        assert_eq!(restored.id, child.id);
        assert_eq!(
            restored.decision(Permission::ProposeEdit, "demo"),
            ToolPermissionMode::Allow
        );
        wire.as_object_mut().unwrap().remove("grants");
        assert!(serde_json::from_value::<Actor>(wire.clone()).is_err());
        wire["grants"] = json!({"allow_drafts":true});
        let restricted: Actor = serde_json::from_value(wire.clone())?;
        assert!(!restricted.grants.allow_drafts);
        wire["grants"]["control"] = true.into();
        assert!(serde_json::from_value::<Actor>(wire).is_err());
        Ok(())
    }

    #[test]
    fn duplicate_actor_fields_are_rejected_before_map_conversion() {
        let id = ActorId::random();
        for duplicate in [
            r#""kind":"agent","kind":"human""#,
            r#""kind":"agent","parent_id":null,"parent_id":null"#,
            r#""kind":"agent","grants":{},"grants":{"allow_read_file":true}"#,
        ] {
            let input = format!(r#"{{"id":"{id}","name":"Sam",{duplicate}}}"#);
            assert!(serde_json::from_str::<Actor>(&input).is_err());
        }
    }

    #[test]
    fn malformed_identity_and_unscoped_grants_are_rejected() {
        let id = ActorId::random();
        for value in [
            json!({"kind":"human","id":id,"name":"Sam","parent_id":ActorId::random()}),
            json!({"kind":"agent","id":id,"name":"Sam","parent_id":id}),
            json!({"kind":"agent","id":id,"name":"Sam","parent_id":"lead"}),
            json!({"kind":"agent","id":id,"name":"Sam","parent_id":"00000000-0000-0000-0000-000000000000"}),
            json!({"kind":"agent","id":id.to_string().replace('-', ""),"name":"Sam"}),
            json!({"kind":"agent","id":"lead","name":"Sam"}),
            json!({"kind":"agent","id":"00000000-0000-0000-0000-000000000000","name":"Sam"}),
            json!({"kind":"agent","id":id,"name":"Sam","uuid":id}),
            json!({"kind":"agent","id":id,"name":"Sam","allow_drafts":true}),
            json!({"kind":"agent","id":id}),
            json!({"kind":"admin","id":id,"name":"Sam"}),
            json!({"kind":{"human":null},"id":id,"name":"Sam"}),
        ] {
            assert!(serde_json::from_value::<Actor>(value).is_err());
        }
    }
}
