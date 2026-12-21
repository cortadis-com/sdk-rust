//! The owner's client: agents, their tokens and connected apps, API keys and apps.

use crate::client::{Client, NO_BODY};
use crate::error::Result;
use crate::types::*;
use cortadis_core::{AgentId, ApiKeyId, AppId};
use reqwest::Method;
use std::ops::Deref;

/// Manages agents, their tokens and connected apps, API keys and apps: the client for
/// automation and deploy scripts. A running agent uses [`crate::Agent`] (or
/// [`Client`]) with its own `cta_` token instead.
///
/// With an API key (`cdk_...`) it reaches agents (`agents:read`, `agents:write`), agent
/// tokens (`tokens:mint`) and an agent's connected apps (`agents:read`). Keys and apps
/// themselves need a person's session token: an API key can't manage keys or apps.
///
/// It derefs to a [`Client`], so the token helpers ([`Client::issue_token`],
/// [`Client::rotate_token`], ...) are there too.
///
/// ```no_run
/// # async fn demo() -> cortadis::Result<()> {
/// use cortadis::{CreateAgent, IssueToken, OwnerClient, RotateToken};
///
/// let owner = OwnerClient::new(std::env::var("CORTADIS_API_KEY").unwrap())?;
/// let agent = owner.create_agent(&CreateAgent::new("triage")).await?;
/// let issued = owner.issue_token(&agent.id, &IssueToken::default()).await?;
/// let grace = RotateToken { grace_seconds: Some(3600), ..Default::default() };
/// let rotated = owner.rotate_token(&agent.id, &issued.id, &grace).await?;
/// # let _ = rotated; Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct OwnerClient {
    client: Client,
}

impl Deref for OwnerClient {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

impl From<Client> for OwnerClient {
    fn from(client: Client) -> Self {
        Self { client }
    }
}

impl OwnerClient {
    /// An owner client on production for an API key (`cdk_...`) or a session token. Use
    /// [`Client::builder`] and `OwnerClient::from` for other settings.
    pub fn new(token: impl Into<String>) -> Result<Self> {
        Ok(Client::new(token)?.into())
    }

    /// `GET /v1/agents`: your agents.
    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>> {
        let list: AgentList = self
            .json(Method::GET, &["agents"], &[], NO_BODY, None)
            .await?;
        Ok(list.agents)
    }

    /// `GET /v1/agents/{id}`.
    pub async fn agent(&self, id: &AgentId) -> Result<AgentInfo> {
        self.json(Method::GET, &["agents", id.as_str()], &[], NO_BODY, None)
            .await
    }

    /// `POST /v1/agents`: a new agent, `@<you>/<name>`. Mint it a token with
    /// [`Client::issue_token`].
    pub async fn create_agent(&self, body: &CreateAgent) -> Result<AgentInfo> {
        self.json(Method::POST, &["agents"], &[], Some(body), None)
            .await
    }

    /// `GET /v1/agents/{id}/apps`: the apps people have connected to an agent.
    pub async fn agent_apps(&self, id: &AgentId) -> Result<Vec<AgentApp>> {
        let list: AgentAppList = self
            .json(
                Method::GET,
                &["agents", id.as_str(), "apps"],
                &[],
                NO_BODY,
                None,
            )
            .await?;
        Ok(list.apps)
    }

    /// `DELETE /v1/agents/{id}/apps/{app_id}`: its tokens stop working at once.
    pub async fn disconnect_app(&self, id: &AgentId, app: &AppId) -> Result<()> {
        self.empty(
            Method::DELETE,
            &["agents", id.as_str(), "apps", app.as_str()],
            &[],
            NO_BODY,
            None,
        )
        .await
    }

    /// `GET /v1/keys`: yours and your orgs', revoked ones included. Never the secrets.
    /// Needs a session token.
    pub async fn list_keys(&self) -> Result<Vec<ApiKey>> {
        let list: KeyList = self
            .json(Method::GET, &["keys"], &[], NO_BODY, None)
            .await?;
        Ok(list.keys)
    }

    /// `POST /v1/keys`: its secret is shown once. Needs a session token.
    pub async fn create_key(&self, body: &CreateKey) -> Result<CreatedKey> {
        self.json(Method::POST, &["keys"], &[], Some(body), None)
            .await
    }

    /// `DELETE /v1/keys/{id}`: stops a key at once. Needs a session token.
    pub async fn revoke_key(&self, id: &ApiKeyId) -> Result<()> {
        self.empty(Method::DELETE, &["keys", id.as_str()], &[], NO_BODY, None)
            .await
    }

    /// `GET /v1/apps`: yours and your orgs'. Needs a session token.
    pub async fn list_apps(&self) -> Result<Vec<App>> {
        let list: AppList = self
            .json(Method::GET, &["apps"], &[], NO_BODY, None)
            .await?;
        Ok(list.apps)
    }

    /// `GET /v1/apps/{id}`. Needs a session token.
    pub async fn app(&self, id: &AppId) -> Result<App> {
        self.json(Method::GET, &["apps", id.as_str()], &[], NO_BODY, None)
            .await
    }

    /// `POST /v1/apps`: a confidential one comes with its secret, shown once. Needs a
    /// session token.
    pub async fn create_app(&self, body: &CreateApp) -> Result<AppCreated> {
        self.json(Method::POST, &["apps"], &[], Some(body), None)
            .await
    }

    /// `PATCH /v1/apps/{id}`: what is set replaces what is there. Needs a session token.
    pub async fn update_app(&self, id: &AppId, body: &UpdateApp) -> Result<App> {
        self.json(Method::PATCH, &["apps", id.as_str()], &[], Some(body), None)
            .await
    }

    /// `DELETE /v1/apps/{id}`: every connection ends and its tokens stop working. Needs a
    /// session token.
    pub async fn delete_app(&self, id: &AppId) -> Result<()> {
        self.empty(Method::DELETE, &["apps", id.as_str()], &[], NO_BODY, None)
            .await
    }

    /// `POST /v1/apps/{id}/secret`: a new secret for a confidential app; the old one
    /// stops at once. Needs a session token.
    pub async fn rotate_app_secret(&self, id: &AppId) -> Result<AppCreated> {
        self.json(
            Method::POST,
            &["apps", id.as_str(), "secret"],
            &[],
            NO_BODY,
            None,
        )
        .await
    }
}
