//! Remote Frontend client used by cluster redirection (Go:
//! `resource.GetRemoteFrontendClient(cluster)` + the autoforwarding header).
//!
//! Transport follows `clusterGroup[x].rpcTransport` like Go's
//! `NewCrossDCOutbounds`: `tchannel` uses TChannel/Thrift with the WorkflowService
//! codecs the Frontend serves; `grpc` uses the proto WorkflowAPI with the
//! cluster's `tls` block. Anything else is an error.
#![allow(clippy::result_large_err)]

use std::time::Duration;

use cadence_api::errors::{CadenceError, InternalServiceError};

use crate::tchannel_json_client::{call_thrift, JsonCallError};
use crate::workflow_api::{decode_client_response, encode_client_request};

/// Go `common.AutoforwardingClusterHeaderName`.
pub const AUTOFORWARDING_CLUSTER_HEADER: &str = "cadence-forwarding-cluster";
pub const DEFAULT_REMOTE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Default)]
pub struct RemoteFrontendClient {
    pub cluster: String,
    pub address: String,
    pub service: String,
    pub transport: String,
    pub caller: String,
    pub forwarding_cluster: String,
    /// Go `ClusterInformation.TLS` for the gRPC transport.
    pub tls: Option<crate::config::TlsConfig>,
    /// Go `ClusterInformation.AuthorizationProvider` (outbound JWT middleware).
    authorization: Option<crate::outbound_auth::AdminJwtProvider>,
    channel: std::sync::Arc<tokio::sync::OnceCell<tonic::transport::Channel>>,
    /// Go `HeaderForwardingMiddleware` rules (outbound middleware on every dispatcher).
    header_rules: std::sync::Arc<Vec<crate::header_forwarding::HeaderRule>>,
}

impl RemoteFrontendClient {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cluster: String,
        address: String,
        service: String,
        transport: String,
        caller: String,
        forwarding_cluster: String,
        tls: Option<crate::config::TlsConfig>,
    ) -> Self {
        Self {
            cluster,
            address,
            service,
            transport,
            caller,
            forwarding_cluster,
            tls,
            authorization: None,
            channel: Default::default(),
            header_rules: Default::default(),
        }
    }

    #[must_use]
    pub fn with_header_rules(
        mut self,
        rules: std::sync::Arc<Vec<crate::header_forwarding::HeaderRule>>,
    ) -> Self {
        self.header_rules = rules;
        self
    }

    /// Inbound headers to forward on this call (existing outbound names win).
    fn forwarded(&self, existing: &[(String, String)]) -> Vec<(String, String)> {
        let extra =
            crate::header_forwarding::forward_for_current_call(&self.header_rules, existing);
        let inbound = crate::header_forwarding::INBOUND_HEADERS
            .try_with(Clone::clone)
            .unwrap_or_default();
        apply_forwarded_isolation(extra, &inbound)
    }

    /// Go `NewCrossDCOutbounds` with `authorizationProvider.enable`: every call
    /// carries an admin JWT signed with the private key file.
    #[must_use]
    pub fn with_authorization_provider(
        mut self,
        provider: Result<crate::outbound_auth::AdminJwtProvider, String>,
    ) -> Self {
        self.authorization = Some(match provider {
            Ok(provider) => provider,
            Err(error) => crate::outbound_auth::AdminJwtProvider::invalid(error),
        });
        self
    }

    /// Applies the cluster's `authorizationProvider` block (no-op unless enabled).
    #[must_use]
    pub fn with_authorization_provider_if(self, enable: bool, private_key: &str) -> Self {
        if !enable {
            return self;
        }
        self.with_authorization_provider(
            crate::outbound_auth::AdminJwtProvider::from_private_key_file(private_key),
        )
    }

    /// Go `authOutboundMiddleware.Call`: fetch a token per request.
    fn authorization_token(&self) -> Result<Option<String>, CadenceError> {
        match &self.authorization {
            None => Ok(None),
            Some(provider) => provider.token().map(Some).map_err(|e| {
                CadenceError::Internal(InternalServiceError::new(format!(
                    "remote Frontend {} authorization: {e}",
                    self.cluster
                )))
            }),
        }
    }

    async fn grpc_call(
        &self,
        operation: &str,
        request: serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value, CadenceError> {
        let internal = |m: String| CadenceError::Internal(InternalServiceError::new(m));
        let channel = self
            .channel
            .get_or_try_init(|| async {
                let tls = match &self.tls {
                    Some(tls) => crate::grpc_tls::client_tls(tls).map_err(|e| {
                        internal(format!("remote Frontend {} TLS config: {e}", self.cluster))
                    })?,
                    None => None,
                };
                crate::grpc_tls::endpoint_channel(&self.address, tls.as_ref()).map_err(|e| {
                    internal(format!("remote Frontend {} unavailable: {e}", self.cluster))
                })
            })
            .await?
            .clone();
        let token = self.authorization_token()?;
        let mut existing: Vec<(String, String)> = [
            "rpc-service",
            "rpc-caller",
            "rpc-encoding",
            AUTOFORWARDING_CLUSTER_HEADER,
        ]
        .iter()
        .map(|k| ((*k).to_owned(), String::new()))
        .collect();
        if token.is_some() {
            existing.push((
                crate::outbound_auth::AUTHORIZATION_HEADER.to_owned(),
                String::new(),
            ));
        }
        let extra = self.forwarded(&existing);
        crate::frontend_remote_grpc::call(
            channel,
            &self.service,
            &self.caller,
            &self.forwarding_cluster,
            token.as_deref(),
            &extra,
            operation,
            request,
            timeout,
        )
        .await
    }

    pub async fn call(
        &self,
        operation: &str,
        request: serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value, CadenceError> {
        if self.transport.eq_ignore_ascii_case("grpc") {
            return self.grpc_call(operation, request, timeout).await;
        }
        if !self.transport.eq_ignore_ascii_case("tchannel") {
            return Err(CadenceError::Internal(InternalServiceError::new(format!(
                "remote Frontend transport {:?} for cluster {} is not supported",
                self.transport, self.cluster
            ))));
        }
        let body = encode_client_request(operation, request)
            .map_err(|e| CadenceError::Internal(InternalServiceError::new(e)))?;
        let procedure = format!("WorkflowService::{operation}");
        let mut headers = vec![(
            AUTOFORWARDING_CLUSTER_HEADER.to_owned(),
            self.forwarding_cluster.clone(),
        )];
        if let Some(token) = self.authorization_token()? {
            headers.push((crate::outbound_auth::AUTHORIZATION_HEADER.to_owned(), token));
        }
        let extra = self.forwarded(&headers);
        headers.extend(extra);
        let response = call_thrift(
            &self.address,
            &self.service,
            &procedure,
            &self.caller,
            &headers,
            &body,
            timeout,
        )
        .await
        .map_err(|error| match error {
            JsonCallError::Application(v) => {
                CadenceError::Internal(InternalServiceError::new(v.to_string()))
            }
            JsonCallError::Transport(e) => CadenceError::Internal(InternalServiceError::new(
                format!("remote Frontend {} unavailable: {e}", self.cluster),
            )),
        })?;
        decode_client_response(operation, response.application_error, &response.body)
    }
}

const PARTITION_CONFIG_HEADER: &str = "cadence-workflow-partition-config";
const WORKER_ISOLATION_GROUP_HEADER: &str = "cadence-worker-isolation-group";
const CLIENT_ISOLATION_GROUP_HEADER: &str = "cadence-client-isolation-group";
const ISOLATION_GROUP_KEY: &str = "isolation-group";

/// Go `ForwardPartitionConfigMiddleware.Call`: the two forwarded isolation
/// headers always come from the resolved request context (client isolation
/// header, or the forwarded headers of an already-forwarded request), never
/// from generic header rules. They are written when set and removed otherwise.
fn apply_forwarded_isolation(
    mut extra: Vec<(String, String)>,
    inbound: &std::collections::HashMap<String, String>,
) -> Vec<(String, String)> {
    let get = |name: &str| inbound.get(name).map(String::as_str).unwrap_or_default();
    let mut group = String::new();
    let mut config: std::collections::HashMap<String, String> = Default::default();
    let zone = get(CLIENT_ISOLATION_GROUP_HEADER);
    if !zone.is_empty() {
        group = zone.to_owned();
        config.insert(ISOLATION_GROUP_KEY.to_owned(), zone.to_owned());
    }
    if inbound.contains_key(AUTOFORWARDING_CLUSTER_HEADER) {
        let blob = get(PARTITION_CONFIG_HEADER);
        config = if blob.is_empty() {
            Default::default()
        } else {
            serde_json::from_str::<Option<std::collections::HashMap<String, String>>>(blob)
                .ok()
                .flatten()
                .unwrap_or_default()
        };
        group = get(WORKER_ISOLATION_GROUP_HEADER).to_owned();
    }
    extra.retain(|(k, _)| {
        !k.eq_ignore_ascii_case(PARTITION_CONFIG_HEADER)
            && !k.eq_ignore_ascii_case(WORKER_ISOLATION_GROUP_HEADER)
    });
    if !config.is_empty() {
        if let Ok(blob) = serde_json::to_string(&config) {
            extra.push((PARTITION_CONFIG_HEADER.to_owned(), blob));
        }
    }
    if !group.is_empty() {
        extra.push((WORKER_ISOLATION_GROUP_HEADER.to_owned(), group));
    }
    extra
}

#[cfg(test)]
mod isolation_forward_tests {
    use super::*;
    use std::collections::HashMap;

    fn map(items: &[(&str, &str)]) -> HashMap<String, String> {
        items
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect()
    }

    #[test]
    fn client_isolation_header_is_carried_as_group_and_config() {
        let out =
            apply_forwarded_isolation(vec![], &map(&[(CLIENT_ISOLATION_GROUP_HEADER, "blue")]));
        assert!(out.contains(&(WORKER_ISOLATION_GROUP_HEADER.into(), "blue".into())));
        assert!(out.contains(&(
            PARTITION_CONFIG_HEADER.into(),
            r#"{"isolation-group":"blue"}"#.into()
        )));
    }

    #[test]
    fn forwarded_request_keeps_forwarded_values_and_clears_when_empty() {
        let out = apply_forwarded_isolation(
            vec![(PARTITION_CONFIG_HEADER.into(), "stale".into())],
            &map(&[
                (AUTOFORWARDING_CLUSTER_HEADER, "a"),
                (CLIENT_ISOLATION_GROUP_HEADER, "ignored"),
                (WORKER_ISOLATION_GROUP_HEADER, "green"),
            ]),
        );
        assert_eq!(
            out,
            vec![(WORKER_ISOLATION_GROUP_HEADER.into(), "green".into())]
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unreadable_authorization_key_fails_calls_before_dialing() {
        for transport in ["tchannel", "grpc"] {
            let client = RemoteFrontendClient::new(
                "b".into(),
                "127.0.0.1:1".into(),
                "cadence-frontend".into(),
                transport.into(),
                "cadence-frontend".into(),
                "a".into(),
                None,
            )
            .with_authorization_provider_if(true, "/nonexistent/key.pem");
            let err = client
                .call(
                    "SignalWorkflowExecution",
                    serde_json::json!({}),
                    Duration::from_secs(1),
                )
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("invalid private key path /nonexistent/key.pem"),
                "{transport}: {err}"
            );
        }
    }

    #[test]
    fn authorization_disabled_adds_no_token_and_enabled_signs_one() {
        let base = || {
            RemoteFrontendClient::new(
                "b".into(),
                "x".into(),
                "s".into(),
                "tchannel".into(),
                "c".into(),
                "a".into(),
                None,
            )
        };
        assert_eq!(
            base()
                .with_authorization_provider_if(false, "")
                .authorization_token()
                .unwrap(),
            None
        );
        let pem = include_str!("../../cadence-frontend/testdata/test_private.pem");
        let token = base()
            .with_authorization_provider(Ok(crate::outbound_auth::AdminJwtProvider::from_pem(
                pem.as_bytes().to_vec(),
            )))
            .authorization_token()
            .unwrap()
            .unwrap();
        assert_eq!(token.matches('.').count(), 2);
    }

    #[tokio::test]
    async fn unknown_transport_is_rejected_explicitly() {
        let client = RemoteFrontendClient::new(
            "b".into(),
            "127.0.0.1:1".into(),
            "cadence-frontend".into(),
            "http".into(),
            "cadence-frontend".into(),
            "a".into(),
            None,
        );
        let err = client
            .call(
                "SignalWorkflowExecution",
                serde_json::json!({}),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not supported"));
    }

    #[tokio::test]
    async fn grpc_transport_rejects_operations_absent_from_grpc_api() {
        let client = RemoteFrontendClient::new(
            "b".into(),
            "127.0.0.1:1".into(),
            "cadence-frontend".into(),
            "grpc".into(),
            "cadence-frontend".into(),
            "a".into(),
            None,
        );
        let err = client
            .call(
                "GetTaskListsByDomain",
                serde_json::json!({}),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("gRPC remote Frontend"));
    }

    #[tokio::test]
    async fn grpc_transport_reports_unreachable_remote() {
        let client = RemoteFrontendClient::new(
            "b".into(),
            "127.0.0.1:1".into(),
            "cadence-frontend".into(),
            "grpc".into(),
            "cadence-frontend".into(),
            "a".into(),
            None,
        );
        let err = client
            .call(
                "SignalWorkflowExecution",
                serde_json::json!({}),
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CadenceError::Internal(_)), "{err:?}");
    }

    #[test]
    fn domain_not_active_exception_round_trips() {
        use cadence_thrift::value::ToThrift;
        let error = cadence_api::errors::DomainNotActiveError {
            message: "m".into(),
            domain_name: "d".into(),
            current_cluster: "a".into(),
            active_cluster: "b".into(),
            ..Default::default()
        };
        let decoded =
            crate::workflow_api::exception_from_thrift("DomainNotActiveError", &error.to_thrift());
        match decoded {
            CadenceError::DomainNotActive(e) => {
                assert_eq!(
                    (e.active_cluster.as_str(), e.domain_name.as_str()),
                    ("b", "d")
                )
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[tokio::test]
    async fn forwards_inbound_headers_per_rules_without_overwriting() {
        use crate::header_forwarding::{default_dynamic_rules, INBOUND_HEADERS};
        let c = RemoteFrontendClient::new(
            "b".into(),
            "x".into(),
            "s".into(),
            "tchannel".into(),
            "c".into(),
            "a".into(),
            None,
        )
        .with_header_rules(std::sync::Arc::new(default_dynamic_rules()));
        let inbound: std::collections::HashMap<String, String> = [
            ("x-trace", "1"),
            ("grpc-timeout", "5"),
            (AUTOFORWARDING_CLUSTER_HEADER, "zzz"),
        ]
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
        let existing = vec![(AUTOFORWARDING_CLUSTER_HEADER.to_owned(), "a".to_owned())];
        let got = INBOUND_HEADERS
            .scope(inbound, async { c.forwarded(&existing) })
            .await;
        assert_eq!(got, vec![("x-trace".to_owned(), "1".to_owned())]);
        assert!(c.forwarded(&existing).is_empty());
    }
}
