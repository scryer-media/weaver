// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Provider metadata (OpenID Connect Discovery 1.0).

use url::Url;

use crate::client::{AuthorizationServer, ClientAuthMethod};
use crate::error::{DiscoveryFeature, DiscoveryField, OidcError};
use crate::http::parse_provider_url;
use crate::keys::SigningAlgorithm;
use crate::pkce;

// The largest discovery document accepted.
pub const DISCOVERY_LIMIT: usize = 256 * 1024;

type Object = serde_json::Map<String, serde_json::Value>;

// The validated parts of a provider's discovery document that this client
// uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderMetadata {
    // The issuer as the provider reports it. Tokens and the `iss` response
    // parameter must carry exactly this value.
    pub issuer: String,
    pub authorization_endpoint: Url,
    pub token_endpoint: Url,
    pub jwks_uri: Url,
    pub userinfo_endpoint: Option<Url>,
    // `None` when the provider does not list its scopes.
    pub scopes_supported: Option<Vec<String>>,
    // The provider's ID token algorithms that are also allowed here, in the
    // provider's order. Never empty.
    pub signing_algorithms: Vec<SigningAlgorithm>,
    // The client authentication chosen for the token endpoint.
    pub token_endpoint_auth_method: ClientAuthMethod,
    // RFC 9207: every authorization response carries `iss`.
    pub authorization_response_iss_parameter_supported: bool,
}

impl ProviderMetadata {
    pub fn authorization_server(&self) -> AuthorizationServer {
        AuthorizationServer {
            issuer: Some(self.issuer.clone()),
            iss_parameter_required: self.authorization_response_iss_parameter_supported,
            authorization_endpoint: self.authorization_endpoint.clone(),
            token_endpoint: self.token_endpoint.clone(),
            auth_method: self.token_endpoint_auth_method,
        }
    }

    pub fn supports_scope(&self, scope: &str) -> bool {
        self.scopes_supported
            .as_ref()
            .is_some_and(|scopes| scopes.iter().any(|s| s == scope))
    }
}

// Validates a configured issuer: `https` (plain `http` for loopback hosts
// only), no credentials, query or fragment.
pub fn parse_issuer(raw: &str) -> Result<Url, OidcError> {
    let url = parse_provider_url(raw, OidcError::IssuerInvalid)?;
    if url.query().is_some() {
        return Err(OidcError::IssuerInvalid);
    }
    Ok(url)
}

// Where the discovery document of `issuer` lives (Discovery 1.0 section 4).
pub fn discovery_url(issuer: &str) -> Result<Url, OidcError> {
    let base = issuer.strip_suffix('/').unwrap_or(issuer);
    Url::parse(&format!("{base}/.well-known/openid-configuration"))
        .map_err(|_| OidcError::IssuerInvalid)
}

// The configured and reported issuers are the same: identical, or
// differing by one trailing slash only.
pub fn issuers_match(configured: &str, reported: &str) -> bool {
    configured == reported
        || configured.strip_suffix('/') == Some(reported)
        || reported.strip_suffix('/') == Some(configured)
}

pub(crate) fn parse_metadata(
    configured_issuer: &str,
    body: &Object,
) -> Result<ProviderMetadata, OidcError> {
    let issuer = required_string(body, DiscoveryField::Issuer)?;
    if !issuers_match(configured_issuer, issuer) {
        return Err(OidcError::DiscoveryIssuerMismatch);
    }

    let authorization_endpoint = required_url(body, DiscoveryField::AuthorizationEndpoint)?;
    let token_endpoint = required_url(body, DiscoveryField::TokenEndpoint)?;
    let jwks_uri = required_url(body, DiscoveryField::JwksUri)?;
    let userinfo_endpoint = optional_url(body, DiscoveryField::UserinfoEndpoint)?;

    let response_types = string_list(body, DiscoveryField::ResponseTypesSupported)?.ok_or(
        OidcError::DiscoveryInvalid {
            field: DiscoveryField::ResponseTypesSupported,
        },
    )?;
    if !response_types.iter().any(|value| value == "code") {
        return Err(OidcError::DiscoveryUnsupported {
            feature: DiscoveryFeature::CodeResponseType,
        });
    }
    if let Some(modes) = string_list(body, DiscoveryField::ResponseModesSupported)?
        && !modes.iter().any(|mode| mode == "query")
    {
        return Err(OidcError::DiscoveryUnsupported {
            feature: DiscoveryFeature::QueryResponseMode,
        });
    }
    if let Some(grants) = string_list(body, DiscoveryField::GrantTypesSupported)?
        && !grants.iter().any(|grant| grant == "authorization_code")
    {
        return Err(OidcError::DiscoveryUnsupported {
            feature: DiscoveryFeature::AuthorizationCodeGrant,
        });
    }
    // PKCE is always sent. A provider that lists its methods must list S256.
    if let Some(methods) = string_list(body, DiscoveryField::CodeChallengeMethodsSupported)?
        && !methods.iter().any(|method| method == pkce::S256)
    {
        return Err(OidcError::DiscoveryUnsupported {
            feature: DiscoveryFeature::PkceS256,
        });
    }

    let algorithms = string_list(body, DiscoveryField::IdTokenSigningAlgValuesSupported)?.ok_or(
        OidcError::DiscoveryInvalid {
            field: DiscoveryField::IdTokenSigningAlgValuesSupported,
        },
    )?;
    let mut signing_algorithms = Vec::new();
    for alg in algorithms
        .iter()
        .filter_map(|alg| SigningAlgorithm::from_protocol(alg))
    {
        if !signing_algorithms.contains(&alg) {
            signing_algorithms.push(alg);
        }
    }
    if signing_algorithms.is_empty() {
        return Err(OidcError::DiscoveryUnsupported {
            feature: DiscoveryFeature::SigningAlgorithm,
        });
    }

    // Discovery 1.0: the default when the list is absent is
    // client_secret_basic.
    let token_endpoint_auth_method =
        match string_list(body, DiscoveryField::TokenEndpointAuthMethodsSupported)? {
            None => ClientAuthMethod::ClientSecretBasic,
            Some(methods) => {
                if methods.iter().any(|m| m == "client_secret_basic") {
                    ClientAuthMethod::ClientSecretBasic
                } else if methods.iter().any(|m| m == "client_secret_post") {
                    ClientAuthMethod::ClientSecretPost
                } else {
                    return Err(OidcError::DiscoveryUnsupported {
                        feature: DiscoveryFeature::ClientAuthentication,
                    });
                }
            }
        };

    Ok(ProviderMetadata {
        issuer: issuer.to_string(),
        authorization_endpoint,
        token_endpoint,
        jwks_uri,
        userinfo_endpoint,
        scopes_supported: string_list(body, DiscoveryField::ScopesSupported)?,
        signing_algorithms,
        token_endpoint_auth_method,
        authorization_response_iss_parameter_supported: flag(
            body,
            DiscoveryField::AuthorizationResponseIssParameterSupported,
        )?,
    })
}

fn required_string<'a>(body: &'a Object, field: DiscoveryField) -> Result<&'a str, OidcError> {
    body.get(field.as_str())
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or(OidcError::DiscoveryInvalid { field })
}

fn required_url(body: &Object, field: DiscoveryField) -> Result<Url, OidcError> {
    parse_provider_url(
        required_string(body, field)?,
        OidcError::DiscoveryInvalid { field },
    )
}

fn optional_url(body: &Object, field: DiscoveryField) -> Result<Option<Url>, OidcError> {
    match body.get(field.as_str()) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(_) => required_url(body, field).map(Some),
    }
}

fn string_list(body: &Object, field: DiscoveryField) -> Result<Option<Vec<String>>, OidcError> {
    match body.get(field.as_str()) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| item.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()
            .map(Some)
            .ok_or(OidcError::DiscoveryInvalid { field }),
        Some(_) => Err(OidcError::DiscoveryInvalid { field }),
    }
}

fn flag(body: &Object, field: DiscoveryField) -> Result<bool, OidcError> {
    match body.get(field.as_str()) {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(serde_json::Value::Bool(value)) => Ok(*value),
        Some(_) => Err(OidcError::DiscoveryInvalid { field }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document() -> Object {
        serde_json::json!({
            "issuer": "https://idp.example.com/app/",
            "authorization_endpoint": "https://idp.example.com/authorize",
            "token_endpoint": "https://tokens.example.net/token",
            "jwks_uri": "https://keys.example.org/jwks",
            "userinfo_endpoint": "https://idp.example.com/userinfo",
            "response_types_supported": ["code", "id_token"],
            "id_token_signing_alg_values_supported": ["HS256", "RS256", "ES256"],
            "scopes_supported": ["openid", "groups"],
        })
        .as_object()
        .cloned()
        .unwrap()
    }

    #[test]
    fn a_complete_document_parses_with_defaults() {
        let metadata = parse_metadata("https://idp.example.com/app", &document()).unwrap();
        assert_eq!(metadata.issuer, "https://idp.example.com/app/");
        assert_eq!(
            metadata.token_endpoint.host_str(),
            Some("tokens.example.net")
        );
        assert_eq!(
            metadata.signing_algorithms,
            vec![SigningAlgorithm::RS256, SigningAlgorithm::ES256]
        );
        assert_eq!(
            metadata.token_endpoint_auth_method,
            ClientAuthMethod::ClientSecretBasic
        );
        assert!(metadata.supports_scope("groups"));
        assert!(!metadata.authorization_response_iss_parameter_supported);
    }

    #[test]
    fn issuer_comparison_allows_one_trailing_slash_only() {
        assert!(issuers_match("https://a.example/x", "https://a.example/x"));
        assert!(issuers_match("https://a.example/x/", "https://a.example/x"));
        assert!(issuers_match("https://a.example/x", "https://a.example/x/"));
        assert!(!issuers_match(
            "https://a.example/x",
            "https://a.example/x//"
        ));
        assert!(!issuers_match("https://a.example/x", "https://A.example/x"));
        assert!(!issuers_match("https://a.example/x", "https://a.example/y"));
        assert_eq!(
            parse_metadata("https://idp.example.com/other", &document()).unwrap_err(),
            OidcError::DiscoveryIssuerMismatch
        );
    }

    #[test]
    fn discovery_url_and_issuer_rules() {
        assert_eq!(
            discovery_url("https://a.example/app/").unwrap().as_str(),
            "https://a.example/app/.well-known/openid-configuration"
        );
        assert_eq!(
            discovery_url("https://a.example").unwrap().as_str(),
            "https://a.example/.well-known/openid-configuration"
        );
        parse_issuer("https://a.example/app/").unwrap();
        parse_issuer("http://127.0.0.1:9000").unwrap();
        for bad in [
            "http://a.example",
            "https://a.example/?x=1",
            "https://a.example/#f",
            "a.example",
        ] {
            assert_eq!(
                parse_issuer(bad).unwrap_err(),
                OidcError::IssuerInvalid,
                "{bad}"
            );
        }
    }

    #[test]
    fn refusals_name_the_failing_field_or_feature() {
        let check = |edit: &dyn Fn(&mut Object), expected: OidcError| {
            let mut doc = document();
            edit(&mut doc);
            assert_eq!(
                parse_metadata("https://idp.example.com/app/", &doc).unwrap_err(),
                expected
            );
        };
        check(
            &|d| {
                d.remove("token_endpoint");
            },
            OidcError::DiscoveryInvalid {
                field: DiscoveryField::TokenEndpoint,
            },
        );
        check(
            &|d| {
                d.insert("jwks_uri".into(), "http://keys.example.org/jwks".into());
            },
            OidcError::DiscoveryInvalid {
                field: DiscoveryField::JwksUri,
            },
        );
        check(
            &|d| {
                d.insert(
                    "response_types_supported".into(),
                    serde_json::json!(["id_token"]),
                );
            },
            OidcError::DiscoveryUnsupported {
                feature: DiscoveryFeature::CodeResponseType,
            },
        );
        check(
            &|d| {
                d.insert(
                    "code_challenge_methods_supported".into(),
                    serde_json::json!(["plain"]),
                );
            },
            OidcError::DiscoveryUnsupported {
                feature: DiscoveryFeature::PkceS256,
            },
        );
        check(
            &|d| {
                d.insert(
                    "id_token_signing_alg_values_supported".into(),
                    serde_json::json!(["none", "HS256"]),
                );
            },
            OidcError::DiscoveryUnsupported {
                feature: DiscoveryFeature::SigningAlgorithm,
            },
        );
        check(
            &|d| {
                d.insert(
                    "token_endpoint_auth_methods_supported".into(),
                    serde_json::json!(["private_key_jwt"]),
                );
            },
            OidcError::DiscoveryUnsupported {
                feature: DiscoveryFeature::ClientAuthentication,
            },
        );
        check(
            &|d| {
                d.insert(
                    "authorization_response_iss_parameter_supported".into(),
                    "yes".into(),
                );
            },
            OidcError::DiscoveryInvalid {
                field: DiscoveryField::AuthorizationResponseIssParameterSupported,
            },
        );
    }

    #[test]
    fn client_secret_post_is_chosen_when_basic_is_not_offered() {
        let mut doc = document();
        doc.insert(
            "token_endpoint_auth_methods_supported".into(),
            serde_json::json!(["private_key_jwt", "client_secret_post"]),
        );
        assert_eq!(
            parse_metadata("https://idp.example.com/app/", &doc)
                .unwrap()
                .token_endpoint_auth_method,
            ClientAuthMethod::ClientSecretPost
        );
    }
}
