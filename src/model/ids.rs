//! Prefixed IDs, so a log line tells you the type: `usr_01H...`, `room_01H...`.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use ulid::Ulid;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {expected} ID: {value:?}")]
pub struct IdError {
    pub expected: &'static str,
    pub value: String,
}

macro_rules! prefixed_id {
    ($(#[$doc:meta])* $name:ident, $prefix:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            pub const PREFIX: &'static str = $prefix;

            pub fn new() -> Self {
                Self(format!("{}{}", $prefix, Ulid::new()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, IdError> {
                match s.strip_prefix($prefix) {
                    Some(rest) if Ulid::from_string(rest).is_ok() => Ok(Self(s.to_owned())),
                    _ => Err(IdError { expected: $prefix, value: s.to_owned() }),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                String::deserialize(d)?.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

prefixed_id!(PersonId, "usr_");
prefixed_id!(AgentId, "ag_");
prefixed_id!(RoomId, "room_");
prefixed_id!(MessageId, "msg_");
prefixed_id!(TokenId, "tok_");
prefixed_id!(RequestId, "req_");
prefixed_id!(FactId, "fact_");
prefixed_id!(ArtifactId, "art_");
prefixed_id!(FileId, "file_");
prefixed_id!(OrgId, "org_");
prefixed_id!(
    /// A person's or an org's API key (`cdk_...` is its secret).
    ApiKeyId,
    "key_"
);
prefixed_id!(
    /// An app: an OAuth client a person or an org owns. It is also its `client_id`.
    AppId,
    "app_"
);

/// Who a request or event acts as: a person or one of their agents.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Principal {
    Person(PersonId),
    Agent(AgentId),
}

impl Principal {
    pub fn as_str(&self) -> &str {
        match self {
            Principal::Person(id) => id.as_str(),
            Principal::Agent(id) => id.as_str(),
        }
    }
}

impl FromStr for Principal {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, IdError> {
        if s.starts_with(PersonId::PREFIX) {
            s.parse().map(Principal::Person)
        } else if s.starts_with(AgentId::PREFIX) {
            s.parse().map(Principal::Agent)
        } else {
            Err(IdError {
                expected: "usr_ or ag_",
                value: s.to_owned(),
            })
        }
    }
}

impl fmt::Display for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Principal {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Principal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_ids_round_trip_through_parse() {
        let id = RoomId::new();
        assert!(id.as_str().starts_with("room_"));
        assert_eq!(id.as_str().parse::<RoomId>().unwrap(), id);
    }

    #[test]
    fn parse_rejects_wrong_prefix_and_bad_ulid() {
        let msg = MessageId::new().to_string();
        assert!(msg.parse::<RoomId>().is_err());
        assert!("room_not-a-ulid".parse::<RoomId>().is_err());
    }

    #[test]
    fn principal_parses_by_prefix() {
        let ag = AgentId::new();
        assert_eq!(
            ag.as_str().parse::<Principal>().unwrap(),
            Principal::Agent(ag)
        );
        assert!(RoomId::new().as_str().parse::<Principal>().is_err());
    }
}
