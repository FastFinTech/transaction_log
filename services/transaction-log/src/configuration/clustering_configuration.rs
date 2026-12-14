use getset::{CopyGetters, Getters};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use super::ClusteringOptions;

/// The deployment mode recorded in established clustering settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusteringMode {
    /// Standalone deployment with a single node.
    Single,
    /// Fixed three-node deployment with this node's slot and the shared domain.
    Cluster(ClusterMembership),
}

impl TryFrom<&ClusteringOptions> for ClusteringMode {
    type Error = ClusteringModeError;

    fn try_from(options: &ClusteringOptions) -> Result<Self, Self::Error> {
        match (options.mode().trim(), options.cluster()) {
            ("single", None) => Ok(Self::Single),
            ("single", Some(_)) => Err(ClusteringModeError::UnexpectedClusterOptions),
            ("cluster", None) => Err(ClusteringModeError::MissingClusterOptions),
            ("cluster", Some(cluster)) => {
                let node = NodeName::parse(cluster.my_node_name().clone())?;
                let domain = Hostname::parse(cluster.cluster_domain().clone())?;
                Ok(Self::Cluster(ClusterMembership::new(node, domain)))
            }
            _ => Err(ClusteringModeError::InvalidMode(options.mode().clone())),
        }
    }
}

/// Failure to validate clustering options for the current invocation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClusteringModeError {
    /// Mode must be `single` or `cluster` after trimming.
    #[error("invalid clustering mode {0:?}. Expected single or cluster")]
    InvalidMode(String),
    /// Single-node mode forbids cluster-specific settings.
    #[error("single mode must not specify a cluster node name or domain")]
    UnexpectedClusterOptions,
    /// Cluster mode requires a local node slot and shared domain.
    #[error("cluster mode requires a cluster node name and domain")]
    MissingClusterOptions,
    /// The supplied node name does not identify a fixed slot.
    #[error(transparent)]
    NodeName(#[from] NodeNameError),
    /// The supplied domain is not a valid hostname.
    #[error(transparent)]
    Hostname(#[from] HostnameError),
}

/// Established deployment settings for the persisted configuration record.
#[derive(Debug, Clone, PartialEq, Eq, Getters, Serialize, Deserialize)]
#[getset(get = "pub")]
#[serde(deny_unknown_fields)]
pub struct ClusteringConfiguration {
    /// Permanent deployment UUID supplied by establishment in either mode.
    cluster_id: Uuid,
    /// Permanent deployment mode and the corresponding membership, if clustered.
    #[serde(rename = "clustering_configuration")]
    mode: ClusteringMode,
}

impl ClusteringConfiguration {
    /// Builds the record from an externally supplied UUID and validated mode.
    pub fn new(cluster_id: Uuid, mode: ClusteringMode) -> Self {
        Self { cluster_id, mode }
    }
}

/// This process's fixed node slot and the validated shared cluster domain.
#[derive(Debug, Clone, PartialEq, Eq, Getters, Serialize, Deserialize)]
#[getset(get = "pub")]
#[serde(deny_unknown_fields)]
pub struct ClusterMembership {
    /// This node's permanent slot, which must not change after storage initialization.
    my_node_name: NodeName,
    /// Shared domain validated by the hostname type.
    cluster_domain: Hostname,
}

impl ClusterMembership {
    /// Combines a fixed node slot and parsed domain without further validation.
    pub fn new(my_node_name: NodeName, cluster_domain: Hostname) -> Self {
        Self {
            my_node_name,
            cluster_domain,
        }
    }

    /// Whether this slot is the permanent master.
    pub fn is_master(&self) -> bool {
        self.my_node_name == NodeName::Master
    }

    /// Formats an owned hostname for a fixed slot when a connection needs it.
    ///
    /// Formats without checking the resulting hostname length. Preserves
    /// a trailing root dot; does not resolve DNS or revalidate the stored domain.
    pub fn hostname(&self, node: NodeName) -> String {
        format!("{}.{}", node.name(), self.cluster_domain.name())
    }
}

/// One permanent slot in the fixed three-node cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum NodeName {
    /// The permanent master; no election or promotion is supported.
    Master,
    /// The first required replica.
    Replica1,
    /// The second required replica.
    Replica2,
}

impl TryFrom<String> for NodeName {
    type Error = NodeNameError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<NodeName> for String {
    fn from(node: NodeName) -> Self {
        node.name().into()
    }
}

impl NodeName {
    /// Parses a trimmed, case-sensitive `master`, `replica-1` or `replica-2`.
    pub fn parse(value: String) -> Result<Self, NodeNameError> {
        match value.trim() {
            "master" => Ok(Self::Master),
            "replica-1" => Ok(Self::Replica1),
            "replica-2" => Ok(Self::Replica2),
            _ => Err(NodeNameError { value }),
        }
    }

    /// The fixed DNS label and handshake name for this slot.
    pub fn name(self) -> &'static str {
        match self {
            Self::Master => "master",
            Self::Replica1 => "replica-1",
            Self::Replica2 => "replica-2",
        }
    }
}

/// A configured node name that does not identify a fixed cluster slot.
#[derive(Debug, Clone, PartialEq, Eq, Error, Getters)]
#[error("invalid node name: {value:?}; expected master, replica-1 or replica-2")]
pub struct NodeNameError {
    /// The original input, including any surrounding whitespace and casing.
    #[getset(get = "pub")]
    value: String,
}

/// A validated configured DNS hostname, independent of member identity or port.
///
/// Stored in lowercase with surrounding whitespace removed. A final root dot
/// is preserved, so relative and explicitly absolute names remain distinct.
/// Valid syntax does not establish DNS existence, reachability or peer identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Getters, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Hostname {
    /// The trimmed, lowercase hostname, including a final root dot if supplied.
    #[getset(get = "pub")]
    name: String,
}

impl TryFrom<String> for Hostname {
    type Error = HostnameError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::parse(name)
    }
}

impl From<Hostname> for String {
    fn from(hostname: Hostname) -> Self {
        hostname.name
    }
}

impl Hostname {
    /// Maximum length excluding an optional final root dot, in ASCII bytes.
    pub const MAX_NAME_LENGTH: usize = 253;

    /// Maximum length of an individual label, in ASCII bytes.
    pub const MAX_LABEL_LENGTH: usize = 63;

    /// Parses an owned hostname without resolving it or opening a connection.
    ///
    /// Trims using [`str::trim`], validates ASCII letters, digits and hyphens in
    /// nonempty dot-separated labels, then stores lowercase. Each label must
    /// start and end with a letter or digit. Single-label names are allowed;
    /// underscores, Unicode/IDNA conversion, URLs, ports and IP literals are not.
    /// One optional final dot is allowed and retained for resolver semantics.
    ///
    /// # Errors
    ///
    /// Checks empty input, overall length, IP literal, then each label in order:
    /// empty label, label length, characters and boundaries. Returns the first
    /// failure, retaining the original untrimmed input. Label indexes are
    /// zero-based; invalid-character byte offsets are relative to the trimmed
    /// input before lowercasing.
    pub fn parse(name: String) -> Result<Self, HostnameError> {
        use HostnameErrorKind::*;
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(HostnameError::new(name, Empty));
        }
        let labels = trimmed.strip_suffix('.').unwrap_or(trimmed);
        if labels.len() > Self::MAX_NAME_LENGTH {
            return Err(HostnameError::new(name, TooLong));
        }
        if labels.parse::<std::net::IpAddr>().is_ok() {
            return Err(HostnameError::new(name, IpLiteral));
        }
        let mut label_start = 0;
        for (label_index, label) in labels.split('.').enumerate() {
            if label.is_empty() {
                return Err(HostnameError::new(name, EmptyLabel { label_index }));
            }
            if label.len() > Self::MAX_LABEL_LENGTH {
                return Err(HostnameError::new(name, LabelTooLong { label_index }));
            }
            if let Some(offset) = label
                .bytes()
                .position(|byte| !byte.is_ascii_alphanumeric() && byte != b'-')
            {
                return Err(HostnameError::new(
                    name,
                    InvalidCharacter {
                        byte_index: label_start + offset,
                    },
                ));
            }
            let bytes = label.as_bytes();
            // Nonempty ASCII label established above; both indexes are in bounds.
            if !bytes[0].is_ascii_alphanumeric() || !bytes[bytes.len() - 1].is_ascii_alphanumeric()
            {
                return Err(HostnameError::new(name, InvalidBoundary { label_index }));
            }
            label_start += label.len() + 1;
        }
        let mut name = if trimmed.len() == name.len() {
            name
        } else {
            trimmed.to_owned()
        };
        name.make_ascii_lowercase();
        Ok(Self { name })
    }
}

/// A rejected configured hostname and its first validation failure.
#[derive(Debug, Clone, PartialEq, Eq, Error, Getters, CopyGetters)]
#[error("invalid hostname {name:?}: {kind}")]
pub struct HostnameError {
    /// The original input, including surrounding whitespace and case.
    #[getset(get = "pub")]
    name: String,
    /// The first failed validation rule.
    #[getset(get_copy = "pub")]
    kind: HostnameErrorKind,
}

impl HostnameError {
    fn new(name: String, kind: HostnameErrorKind) -> Self {
        Self { name, kind }
    }
}

/// A configured-hostname validation failure, independent of its original input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum HostnameErrorKind {
    /// No characters remain after trimming.
    #[error("hostname must not be empty")]
    Empty,
    /// The name exceeds the limit excluding its optional final dot.
    #[error(
        "hostname exceeds {} bytes excluding the final root dot",
        Hostname::MAX_NAME_LENGTH
    )]
    TooLong,
    /// An IP address was supplied instead of a DNS hostname.
    #[error("IP literals are not configured hostnames")]
    IpLiteral,
    /// A dot-separated label is empty.
    #[error("label {label_index} is empty")]
    EmptyLabel {
        /// Zero-based index of the empty label, excluding an optional root dot.
        label_index: usize,
    },
    /// One label exceeds its byte limit.
    #[error("label {label_index} exceeds {} bytes", Hostname::MAX_LABEL_LENGTH)]
    LabelTooLong {
        /// Zero-based index of the overlength label.
        label_index: usize,
    },
    /// A character is outside ASCII letters, digits, hyphens and label separators.
    #[error("invalid character at byte {byte_index}")]
    InvalidCharacter {
        /// Zero-based byte offset in the trimmed input before lowercasing.
        byte_index: usize,
    },
    /// A label starts or ends with a hyphen.
    #[error("label {label_index} must start and end with an ASCII letter or digit")]
    InvalidBoundary {
        /// Zero-based index of the label with an invalid boundary.
        label_index: usize,
    },
}

#[cfg(test)]
mod tests {
    use conf::Conf;
    use serde_json::json;

    use super::*;
    use crate::configuration::Options;
    use HostnameErrorKind::*;

    const UUID: &str = "12345678-9abc-def0-1234-56789abcdef0";

    fn mode_from_options(
        mode: &str,
        membership: Option<(&str, &str)>,
    ) -> Result<ClusteringMode, ClusteringModeError> {
        let mut args = vec!["test", "--cluster-mode", mode];
        if let Some((node, domain)) = membership {
            args.extend(["--cluster-my-node-name", node, "--cluster-domain", domain]);
        }
        let options = Options::try_parse_from(args, [] as [(&str, &str); 0]).unwrap();
        ClusteringMode::try_from(options.clustering())
    }

    #[test]
    fn converts_single_and_normalizes_cluster_options() {
        assert_eq!(
            mode_from_options(" single ", None),
            Ok(ClusteringMode::Single)
        );
        let ClusteringMode::Cluster(membership) =
            mode_from_options(" cluster ", Some((" replica-2 ", " CLUSTER.EXAMPLE. "))).unwrap()
        else {
            panic!("expected cluster membership");
        };

        assert_eq!(membership.my_node_name(), &NodeName::Replica2);
        assert_eq!(membership.cluster_domain().name(), "cluster.example.");
    }

    #[test]
    fn rejects_invalid_modes_and_inconsistent_cluster_options() {
        assert_eq!(
            mode_from_options(" Single ", None),
            Err(ClusteringModeError::InvalidMode(" Single ".into())),
        );
        assert_eq!(
            mode_from_options("cluster", None),
            Err(ClusteringModeError::MissingClusterOptions),
        );
        assert_eq!(
            mode_from_options("single", Some(("master", "cluster.example"))),
            Err(ClusteringModeError::UnexpectedClusterOptions),
        );
    }

    #[test]
    fn preserves_cluster_node_name_and_hostname_errors() {
        let Err(ClusteringModeError::NodeName(error)) =
            mode_from_options("cluster", Some((" replica-3 ", "cluster.example")))
        else {
            panic!("expected a node name error");
        };
        assert_eq!(error.value(), " replica-3 ");

        let Err(ClusteringModeError::Hostname(error)) =
            mode_from_options("cluster", Some(("master", " bad_name ")))
        else {
            panic!("expected a hostname error");
        };
        assert_eq!(error.name(), " bad_name ");
        assert_eq!(error.kind(), InvalidCharacter { byte_index: 3 });
    }

    #[test]
    fn matches_persisted_fixtures_in_both_modes() {
        let id = Uuid::parse_str(UUID).unwrap();
        let membership = ClusterMembership::new(
            NodeName::Replica2,
            Hostname::parse("cluster.example.".into()).unwrap(),
        );

        for (mode, fixture) in [
            (
                ClusteringMode::Single,
                json!({
                    "cluster_id": UUID,
                    "clustering_configuration": "single",
                }),
            ),
            (
                ClusteringMode::Cluster(membership),
                json!({
                    "cluster_id": UUID,
                    "clustering_configuration": {"cluster": {
                        "my_node_name": "replica-2",
                        "cluster_domain": "cluster.example.",
                    }},
                }),
            ),
        ] {
            let configuration = ClusteringConfiguration::new(id, mode);
            assert_eq!(serde_json::to_value(&configuration).unwrap(), fixture);
            assert_eq!(
                serde_json::from_value::<ClusteringConfiguration>(fixture).unwrap(),
                configuration,
            );
        }
    }

    #[test]
    fn rejects_missing_identity_and_invalid_membership() {
        for fixture in [
            json!({"clustering_configuration": "single"}),
            json!({"cluster_id": "invalid", "clustering_configuration": "single"}),
            json!({"cluster_id": UUID, "clustering_configuration": "single", "extra": true}),
            json!({"cluster_id": UUID, "clustering_configuration": {"cluster": {
                "my_node_name": "replica-3",
                "cluster_domain": "cluster.example",
            }}}),
            json!({"cluster_id": UUID, "clustering_configuration": {"cluster": {
                "my_node_name": "master",
                "cluster_domain": "cluster..example",
            }}}),
        ] {
            assert!(serde_json::from_value::<ClusteringConfiguration>(fixture).is_err());
        }
    }

    #[test]
    fn serde_validates_membership_boundaries_and_object_fields() {
        let domain = format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61)
        );
        for suffix in ["", "."] {
            let value = serde_json::json!({"my_node_name": "master", "cluster_domain": format!("{domain}{suffix}")});
            let membership: ClusterMembership = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(membership).unwrap(), value);
            let too_long = serde_json::json!({"my_node_name": "master", "cluster_domain": format!("{domain}d{suffix}")});
            assert!(serde_json::from_value::<ClusterMembership>(too_long).is_err());
        }
        for fixture in [
            r#"{}"#,
            r#"{"my_node_name":"master"}"#,
            r#"{"my_node_name":"replica-3","cluster_domain":"example"}"#,
            r#"{"my_node_name":"master","cluster_domain":"example.."}"#,
            r#"{"my_node_name":"master","cluster_domain":"127.0.0.1"}"#,
            r#"{"my_node_name":"master","cluster_domain":"example","extra":true}"#,
            r#"{"my_node_name":"master","my_node_name":"replica-1","cluster_domain":"example"}"#,
            r#"{"my_node_name":"master","cluster_domain":"example","cluster_domain":"other"}"#,
        ] {
            assert!(
                serde_json::from_str::<ClusterMembership>(fixture).is_err(),
                "{fixture}"
            );
        }
    }

    #[test]
    fn all_roles_share_domain_and_derive_fixed_hostnames() {
        let domain = Hostname::parse(" DEV-CLUSTER.TEST. ".into()).unwrap();
        for node in [NodeName::Master, NodeName::Replica1, NodeName::Replica2] {
            let membership = ClusterMembership::new(node, domain.clone());
            assert_eq!(*membership.my_node_name(), node);
            assert_eq!(membership.cluster_domain(), &domain);
            assert_eq!(membership.is_master(), node == NodeName::Master);
            for (peer, expected) in [
                (NodeName::Master, "master.dev-cluster.test."),
                (NodeName::Replica1, "replica-1.dev-cluster.test."),
                (NodeName::Replica2, "replica-2.dev-cluster.test."),
            ] {
                assert_eq!(membership.hostname(peer), expected);
            }
        }
    }

    #[test]
    fn domain_agreement_normalizes_but_preserves_root_dot() {
        let make = |node, domain: &str| {
            ClusterMembership::new(node, Hostname::parse(domain.into()).unwrap())
        };
        let master = make(NodeName::Master, " PAYMENTS.EXAMPLE.COM ");
        let replica = make(NodeName::Replica1, "payments.example.com");
        assert_eq!(master.cluster_domain(), replica.cluster_domain());
        assert_ne!(master, replica);
        assert_ne!(
            master.cluster_domain(),
            make(NodeName::Replica1, "payments.example.com.").cluster_domain()
        );
        assert_ne!(
            master.cluster_domain(),
            make(NodeName::Replica1, "other.example.com").cluster_domain()
        );
    }

    #[test]
    fn accepts_only_fixed_slots_and_preserves_rejected_input() {
        for node in [NodeName::Master, NodeName::Replica1, NodeName::Replica2] {
            assert_eq!(NodeName::parse(format!("  {}  ", node.name())), Ok(node));
        }
        for value in [
            "",
            " ",
            "Master",
            " Master ",
            "replica-0",
            "replica-3",
            "replica-10",
            "replica-01",
            "réplica-1",
        ] {
            let error = NodeName::parse(value.into()).unwrap_err();
            assert_eq!(error.value(), value);
        }
    }

    fn rejects(input: &str, kind: HostnameErrorKind) {
        let error = Hostname::parse(input.into()).unwrap_err();
        assert_eq!(error.name(), input);
        assert_eq!(error.kind(), kind);
    }

    #[test]
    fn accepts_names_and_normalizes_case_and_whitespace() {
        for name in [
            "a",
            "0",
            "localhost",
            "9master",
            "master-0.db.svc.cluster.local",
            "xn--bcher-kva.example",
            "a--b.example.",
        ] {
            assert_eq!(Hostname::parse(name.into()).unwrap().name(), name);
        }
        assert_eq!(
            Hostname::parse(" \tMASTER.DB\n\u{2003}".into())
                .unwrap()
                .name(),
            "master.db"
        );
        assert_eq!(
            Hostname::parse("MASTER.db".into()),
            Hostname::parse("master.DB".into())
        );
        assert_ne!(
            Hostname::parse("master.db".into()),
            Hostname::parse("master.db.".into())
        );
    }

    #[test]
    fn validates_label_and_total_length_boundaries() {
        assert!(Hostname::parse("a".repeat(63)).is_ok());
        rejects(&"a".repeat(64), LabelTooLong { label_index: 0 });
        let maximum = format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61)
        );
        assert_eq!(maximum.len(), 253);
        assert!(Hostname::parse(maximum.clone()).is_ok());
        assert!(Hostname::parse(format!("  {maximum}.  ")).is_ok());
        rejects(&format!("{maximum}d"), TooLong);
        rejects(&format!("{maximum}d."), TooLong);
        rejects(
            &format!("ok.{}", "a".repeat(64)),
            LabelTooLong { label_index: 1 },
        );
    }

    #[test]
    fn rejects_empty_names_labels_and_invalid_boundaries() {
        for input in ["", " \t\u{2003}"] {
            rejects(input, Empty);
        }
        for (input, label_index) in [(".", 0), (".master", 0), ("master..db", 1), ("master..", 1)] {
            rejects(input, EmptyLabel { label_index });
        }
        for (input, label_index) in [("-a", 0), ("a-", 0), ("db.-master", 1), ("db.master-.", 1)] {
            rejects(input, InvalidBoundary { label_index });
        }
    }

    #[test]
    fn rejects_disallowed_ascii_and_unicode_with_trimmed_offsets() {
        for byte in 0u8..=127 {
            if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.' {
                continue;
            }
            rejects(
                &format!("a{}b", char::from(byte)),
                InvalidCharacter { byte_index: 1 },
            );
        }
        for (input, byte_index) in [
            ("  db.ab_c  ", 5),
            ("db.東京", 3),
            ("db.maѕter", 5),
            ("https://db", 5),
            ("db:1234", 2),
            ("db/path", 2),
            ("*.db", 0),
            ("[::1]", 0),
        ] {
            rejects(input, InvalidCharacter { byte_index });
        }
    }

    #[test]
    fn rejects_ip_literals_and_reports_first_failure() {
        for input in ["127.0.0.1", " 127.0.0.1. ", "::1", "2001:db8::1"] {
            rejects(input, IpLiteral);
        }
        rejects(
            &format!("{}.bad_", "a".repeat(64)),
            LabelTooLong { label_index: 0 },
        );
        rejects("bad_.-host", InvalidCharacter { byte_index: 3 });
    }
}
