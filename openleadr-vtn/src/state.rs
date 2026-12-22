#[cfg(feature = "internal-oauth")]
use crate::api::auth;
use crate::{
    VtnConfig,
    data_source::{ResourceGroupCrud, SubscriptionCrud},
    jwt::User,
};
#[cfg(feature = "internal-oauth")]
use crate::{api::user, data_source::AuthSource};
#[cfg(feature = "internal-oauth")]
use axum::routing::{delete, post};
use paho_mqtt::QoS;
use validator::Validate;

use crate::{
    api::{event, healthcheck, program, report, resource, resource_group, subscription, ven},
    data_source::{
        DataSource, EventCrud, ProgramCrud, ReportCrud, ResourceCrud, VenCrud, VenObjectPrivacy,
    },
    error::AppError,
    jwt::JwtManager,
};
use axum::{
    Json,
    extract::{FromRef, Request, State},
    middleware::{self, Next},
    response::IntoResponse,
    routing::{MethodRouter, get},
};
use base64::{
    Engine, alphabet,
    engine::{GeneralPurpose, general_purpose::PAD},
};
#[cfg(feature = "internal-oauth")]
use jsonwebtoken::EncodingKey;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use openleadr_wire::{
    ClientId,
    oauth::AuthServerInfo,
    report::MqttUploadRequest,
    subscription::{NotifierOperationsTopics, NotifierTopicsResponse},
};
use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use std::{
    cmp::PartialEq,
    convert::Infallible,
    env::{self, VarError},
    io::{BufReader, Read},
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tower_http::trace::TraceLayer;
use tracing::{debug, info, warn};

/// Publicly known secret for the tests. Matches the key in `advanced.config` of the test MQTT broker.
/// Only accepted in tests and when built with the `live-db-test` feature.
const DEFAULT_OAUTH_SECRET: &[u8; 32] = b"aeufntzoalHQSrs3Ml7wARBfiNehrPAp";

pub(crate) struct MqttConfig {
    pub(crate) url: String,
    /// URL advertised to clients in `GET /notifiers`. Defaults to `url`.
    pub(crate) advertise_url: String,
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) topic_prefix: String,
    pub(crate) ca_path: Option<String>,
    pub(crate) ingest_reports: bool,
}

#[derive(Clone)]
pub(crate) struct MqttState {
    pub(crate) advertise_url: String,
    pub(crate) client: paho_mqtt::AsyncClient,
    pub(crate) topic_prefix: String,
    pub(crate) ingest_reports: bool,
}

impl MqttState {
    const MQTT_BUFFER_SIZE: usize = 256;

    async fn new(config: MqttConfig) -> Result<Self, AppError> {
        let mqtt_client = paho_mqtt::AsyncClient::new(paho_mqtt::CreateOptions::new())?;
        let mut connect_options = paho_mqtt::ConnectOptionsBuilder::new();
        connect_options
            .server_uris(&[&config.url])
            .user_name(config.username)
            .password(config.password)
            .automatic_reconnect(Duration::from_secs(1), Duration::from_secs(16));

        let mut ssl_options = paho_mqtt::SslOptionsBuilder::new();
        if let Some(ca_path) = &config.ca_path {
            ssl_options.trust_store(ca_path)?;
        }
        connect_options.ssl_options(ssl_options.finalize());

        mqtt_client.connect(connect_options.finalize()).await?;

        Ok(MqttState {
            advertise_url: config.advertise_url,
            client: mqtt_client,
            topic_prefix: config.topic_prefix,
            ingest_reports: config.ingest_reports,
        })
    }

    async fn startup_mqtt_handler(
        &mut self,
        storage: Arc<dyn DataSource>,
        notifier_state: Arc<subscription::NotifierState>,
    ) -> Result<(), AppError> {
        self.client
            .subscribe(
                format!("{}mqtt/upload/+", self.topic_prefix),
                QoS::ExactlyOnce,
            )
            .await?;

        let topic_start = format!("{}mqtt/upload/", self.topic_prefix);
        let receiver = self.client.get_stream(Some(Self::MQTT_BUFFER_SIZE));

        tokio::spawn(async move {
            while let Ok(message) = receiver.recv().await {
                let Some(message) = message else {
                    continue;
                };

                let Some(client_id) = message.topic().strip_prefix(&topic_start) else {
                    continue;
                };

                let Ok(client_id) = ClientId::from_str(client_id) else {
                    continue;
                };

                let Ok(message) = serde_json::from_slice::<MqttUploadRequest>(message.payload())
                else {
                    continue;
                };

                if message.validate().is_err() {
                    continue;
                }

                match (message.object_type, message.operation) {
                    (
                        openleadr_wire::ObjectType::Report,
                        openleadr_wire::report::UploadOperation::Post,
                    ) => {
                        let _ = report::mqtt_add(
                            storage.vens(),
                            storage.events(),
                            storage.ven_object_privacy(),
                            storage.reports(),
                            notifier_state.clone(),
                            client_id,
                            message.object,
                        )
                        .await;
                    }
                    _ => {
                        debug!(?message.object_type, ?message.operation, "mqtt upload operation/object combination not supported");
                    }
                }
            }
        });

        Ok(())
    }
}

#[derive(Clone, FromRef)]
pub struct AppState {
    pub storage: Arc<dyn DataSource>,
    pub jwt_manager: Arc<JwtManager>,
    pub(crate) notifier: Arc<subscription::NotifierState>,
    mqtt_state: Arc<Option<MqttState>>,
}

#[derive(Debug, Default, Copy, Clone)]
pub(crate) enum OAuthType {
    #[default]
    Internal,
    External,
}

impl FromStr for OAuthType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "internal" => Ok(Self::Internal),
            "external" => Ok(Self::External),
            _ => Err(()),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum OAuthKeyType {
    Hmac,
    Rsa,
    Ec,
    #[serde(rename = "OKP")]
    Ed,
}

impl FromStr for OAuthKeyType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "hmac" => Ok(Self::Hmac),
            "rsa" => Ok(Self::Rsa),
            "ec" => Ok(Self::Ec),
            "ed" => Ok(Self::Ed),
            _ => Err(()),
        }
    }
}

fn audiences_from_env() -> Option<Vec<String>> {
    let audience_str = env::var("OAUTH_VALID_AUDIENCES").ok()?;
    // Split the string by commas and collect into a vector
    Some(audience_str.split(',').map(|s| s.to_string()).collect())
}

fn hmac_from_env() -> Result<Vec<u8>, VarError> {
    env::var("OAUTH_BASE64_SECRET").map(|base64_secret| {
        let secret = GeneralPurpose::new(&alphabet::STANDARD, PAD)
            .decode(base64_secret)
            .expect("OAUTH_BASE64_SECRET contains invalid base64 string");
        if secret.len() < 32 {
            // https://datatracker.ietf.org/doc/html/rfc7518#section-3.2
            panic!("OAUTH_BASE64_SECRET must have at least 32 bytes");
        }

        #[cfg(not(any(test, feature = "live-db-test")))]
        {
            if secret == DEFAULT_OAUTH_SECRET {
                let msg = "Running with test credentials configured. Aborting as these \
                provide no security and should NEVER be used in production. To configure a real \
                credential, change the OAUTH_BASE64_SECRET environment variable. A secret can be \
                generated with `openssl rand -hex 32`";
                tracing::error!("{msg}");
                panic!("{msg}")
            }
        }

        secret
    })
}

#[cfg(feature = "internal-oauth")]
fn keyid_from_env() -> Option<String> {
    env::var("OAUTH_KEY_ID").ok()
}

fn signing_algorithms_from_key_type(key_type: &OAuthKeyType) -> Vec<Algorithm> {
    match key_type {
        OAuthKeyType::Hmac => {
            vec![Algorithm::HS256, Algorithm::HS384, Algorithm::HS512]
        }
        OAuthKeyType::Rsa => {
            vec![
                Algorithm::RS256,
                Algorithm::RS384,
                Algorithm::RS512,
                Algorithm::PS256,
                Algorithm::PS384,
                Algorithm::PS512,
            ]
        }
        OAuthKeyType::Ec => {
            vec![Algorithm::ES256, Algorithm::ES384]
        }
        OAuthKeyType::Ed => {
            vec![Algorithm::EdDSA]
        }
    }
}

fn validation_from_key_type_and_env(key_type: &OAuthKeyType) -> Validation {
    let mut validation = Validation::default();
    validation.validate_nbf = true;
    validation.algorithms = signing_algorithms_from_key_type(key_type);
    if let Some(audiences) = audiences_from_env() {
        validation.set_required_spec_claims(&["exp", "aud"]);
        validation.set_audience(&audiences);
    }
    validation
}

#[cfg(feature = "internal-oauth")]
fn internal_oauth_from_env(key_type: Option<OAuthKeyType>) -> JwtManager {
    if let Some(k_type) = key_type
        && k_type != OAuthKeyType::Hmac
    {
        panic!("Internal OAuth provider only supports HMAC JWT keys");
    }

    let secret = hmac_from_env().unwrap_or_else(|_| {
        // The tests need the secret of the test MQTT broker, without configuring it in `.env`
        if cfg!(any(test, feature = "live-db-test")) {
            warn!(
                "Using the publicly known test secret as OAUTH_BASE64_SECRET env var was not found. \
                This provides no security and should NEVER be used in production."
            );
            DEFAULT_OAUTH_SECRET.to_vec()
        } else {
            warn!("Generating random secret as OAUTH_BASE64_SECRET env var was not found");
            let secret: [u8; 32] = rand::random();
            secret.to_vec()
        }
    });

    let key_type: OAuthKeyType = key_type.unwrap_or(OAuthKeyType::Hmac);

    let validation = validation_from_key_type_and_env(&key_type);

    let token_url: Url = env::var("OAUTH_TOKEN_URL")
        .expect("OAUTH_TOKEN_URL environment variable must be set. As you are using the internal OAuth provider, you must set this to the URL of your OpenLEADR server. For example, if your OpenLEADR server is running on localhost:3000, then set this to http://localhost:3000/auth/token")
        .parse()
        .expect("OAUTH_TOKEN_URL environment variable must be a valid URL");

    let key_id = keyid_from_env();

    JwtManager::new_internal_auth(
        EncodingKey::from_secret(&secret),
        DecodingKey::from_secret(&secret),
        key_type,
        key_id,
        validation,
        token_url,
    )
}

async fn external_oauth_from_env(key_type: Option<OAuthKeyType>) -> JwtManager {
    let key_type = key_type.expect("Must specify key type for external OAuth provider. Use OAUTH_KEY_TYPE environment variable");

    let validation = validation_from_key_type_and_env(&key_type);

    let oauth_jwks_location = env::var("OAUTH_JWKS_LOCATION");
    let oauth_keyfile = env::var("OAUTH_PEM");

    // Try to load decoding key from environment;
    //
    // for HMAC by loading OAUTH_BASE64_SECRET
    // for other key types, by looking at OAUTH_PEM
    let key = match key_type {
        OAuthKeyType::Hmac => {
            let secret = hmac_from_env().expect("OAUTH_BASE64_SECRET environment variable must be set for external OAuth provider with key type HMAC");
            Some(DecodingKey::from_secret(&secret))
        }

        OAuthKeyType::Rsa => match oauth_keyfile {
            Ok(rsa_file) => {
                let pem_bytes = BufReader::new(
                    std::fs::File::open(rsa_file)
                        .expect("File specified in OAUTH_PEM environment variable does not exist"),
                )
                .bytes()
                .collect::<Result<Vec<u8>, _>>()
                .expect("Cannot read RSA key");

                Some(DecodingKey::from_rsa_pem(&pem_bytes).expect("Cannot read RSA key"))
            }
            Err(_) => None,
        },

        OAuthKeyType::Ec => match oauth_keyfile {
            Ok(ec_file) => {
                let pem_bytes = BufReader::new(
                    std::fs::File::open(ec_file)
                        .expect("File specified in OAUTH_PEM environment variable does not exist"),
                )
                .bytes()
                .collect::<Result<Vec<u8>, _>>()
                .expect("Cannot read RSA key");

                Some(DecodingKey::from_ec_pem(&pem_bytes).expect("Cannot read EC key"))
            }
            Err(_) => None,
        },

        OAuthKeyType::Ed => match oauth_keyfile {
            Ok(ed_file) => {
                let pem_bytes = BufReader::new(
                    std::fs::File::open(ed_file)
                        .expect("File specified in OAUTH_PEM environment variable does not exist"),
                )
                .bytes()
                .collect::<Result<Vec<u8>, _>>()
                .expect("Cannot read RSA key");

                Some(DecodingKey::from_ed_pem(&pem_bytes).expect("Cannot read Ed key"))
            }
            Err(_) => None,
        },
    };

    // If no decoding key was found, then OAUTH_JWKS_LOCATION must be used
    if key.is_none() && oauth_jwks_location.is_err() {
        panic!(
            "OAUTH_PEM or OAUTH_JWKS_LOCATION environment variable must be set for external OAuth provider with the given key type"
        );
    }

    let token_url: Url = env::var("OAUTH_TOKEN_URL")
        .expect("OAUTH_TOKEN_URL environment variable must be set for external OAuth provider")
        .parse()
        .expect("OAUTH_TOKEN_URL environment variable must be a valid URL");

    JwtManager::new(
        key,
        oauth_jwks_location.ok(),
        key_type,
        validation,
        token_url,
    )
}

fn mqtt_upload_route() -> MethodRouter<AppState, Infallible> {
    axum::routing::get(
        move |State(mqtt_state): State<Arc<Option<MqttState>>>, User(user): User| async move {
            // We deliberately do not do access control here since these topic
            // paths are completely predictable anyway. Therefore, doing access
            // control can only create the false impression that hiding the
            // names of these topics provides a level of security which is not
            // real.
            match mqtt_state.as_ref() {
                Some(mqtt_state) if mqtt_state.ingest_reports => {
                    if user.has_scope(crate::jwt::Scope::WriteReportsVen) {
                        let prefix = &mqtt_state.topic_prefix;
                        let client_id = user.client_id()?;
                        Ok(Json(NotifierTopicsResponse {
                            topics: NotifierOperationsTopics {
                                create: Some(format!("{prefix}mqtt/upload/{client_id}")),
                                update: format!("{prefix}mqtt/upload/{client_id}"),
                                delete: format!("{prefix}mqtt/upload/{client_id}"),
                                all: None,
                            },
                        }))
                    } else {
                        Err(AppError::Forbidden(
                            "Only VEN clients with the 'WriteReports' or 'WriteReportsVen' scope are allowed to write reports.",
                        ))
                    }
                }
                _ => Err(AppError::NotFound),
            }
        },
    )
}

impl AppState {
    pub async fn new<S: DataSource>(storage: S, config: &VtnConfig) -> Self {
        let oauth_type: OAuthType = env::var("OAUTH_TYPE")
            .inspect_err(|_|{
            info!("Did not find OAUTH_TYPE environment variable, using internal OAuth provider.")}
            )
            .map(|env| env.parse()
                .expect("Invalid value for OAUTH_TYPE environment variable. Allowed are INTERNAL and EXTERNAL."))
            .unwrap_or_default();

        let key_type: Option<OAuthKeyType> = env::var("OAUTH_KEY_TYPE").ok().map(|k| k.parse().expect("Invalid value for OAUTH_KEY_TYPE environment variable. Allowed are HMAC, RSA, EC, and ED."));

        let jwt_manager = match oauth_type {
            #[cfg(feature = "internal-oauth")]
            OAuthType::Internal => internal_oauth_from_env(key_type),
            #[cfg(not(feature = "internal-oauth"))]
            OAuthType::Internal => {
                panic!(
                    "Can't use internal OAuth provider as the 'internal-oauth' feature is disabled. \
            Please recompile with the 'internal-oauth' feature enabled if you want to use it or set \
            OAUTH_TYPE to EXTERNAL if you want to use an external OAuth provider."
                );
            }
            OAuthType::External => external_oauth_from_env(key_type).await,
        };

        let mqtt_config = match (
            &config.mqtt_url,
            &config.mqtt_username,
            &config.mqtt_password,
        ) {
            (Some(url), Some(username), Some(password)) => Some(MqttConfig {
                url: url.clone(),
                advertise_url: config.mqtt_advertise_url.clone().unwrap_or(url.clone()),
                username: username.clone(),
                password: password.clone(),
                topic_prefix: config.mqtt_topic_prefix.clone(),
                ca_path: config.mqtt_ca_path.clone(),
                ingest_reports: config.mqtt_ingest_reports,
            }),
            (None, None, None) => None,
            _ => panic!(
                "Incomplete MQTT configuration. Expect all of the MQTT_URL, MQTT_USERNAME and MQTT_PASSWORD environment variables to be set when one of them is present."
            ),
        };

        if let Some(mqtt_config) = &mqtt_config
            && mqtt_config.ca_path.is_some()
            && !paho_mqtt::is_secure_uri(&mqtt_config.url)
        {
            warn!(
                "MQTT_CA_PATH is set but MQTT_URL ('{}') is not a secure URL. The CA certificate will not be used!",
                mqtt_config.url
            );
        }

        let mut mqtt_state = if let Some(mqtt_config) = mqtt_config {
            Some(
                MqttState::new(mqtt_config)
                    .await
                    .expect("unable to connect to mqtt server"),
            )
        } else {
            None
        };

        let notifier = Arc::new(
            subscription::NotifierState::load_from_storage(
                &*storage.subscriptions(),
                mqtt_state.clone(),
            )
            .await
            .expect("failed to retrieve subscriptions from database"),
        );

        let storage = Arc::new(storage);

        if let Some(mqtt_state) = &mut mqtt_state
            && config.mqtt_ingest_reports
        {
            mqtt_state
                .startup_mqtt_handler(storage.clone(), notifier.clone())
                .await
                .expect("failed to start mqtt handler");
        } else if config.mqtt_ingest_reports {
            warn!(
                "MQTT_INGEST_REPORTS is set but MQTT is not configured. Sending reports via MQTT will not be possible!"
            );
        }

        Self {
            storage,
            jwt_manager: Arc::new(jwt_manager),
            notifier,
            mqtt_state: Arc::new(mqtt_state),
        }
    }

    fn router_without_state() -> axum::Router<Self> {
        #[allow(unused_mut)]
        let mut router = axum::Router::new()
            .route("/health", get(healthcheck))
            .route("/programs", get(program::get_all).post(program::add))
            .route(
                "/programs/{id}",
                get(program::get).put(program::edit).delete(program::delete),
            )
            .route("/reports", get(report::get_all).post(report::add))
            .route(
                "/reports/{id}",
                get(report::get).put(report::edit).delete(report::delete),
            )
            .route("/events", get(event::get_all).post(event::add))
            .route(
                "/events/{id}",
                get(event::get).put(event::edit).delete(event::delete),
            )
            .route("/vens", get(ven::get_all).post(ven::add))
            .route(
                "/vens/{id}",
                get(ven::get).put(ven::edit).delete(ven::delete),
            )
            .route(
                "/resource_groups",
                get(resource_group::get_all).post(resource_group::add),
            )
            .route(
                "/resource_groups/{id}",
                get(resource_group::get)
                    .put(resource_group::edit)
                    .delete(resource_group::delete),
            )
            .route("/resources", get(resource::get_all).post(resource::add))
            .route(
                "/resources/{id}",
                get(resource::get)
                    .put(resource::edit)
                    .delete(resource::delete),
            )
            .route(
                "/subscriptions",
                get(subscription::get_all).post(subscription::add),
            )
            .route(
                "/subscriptions/{id}",
                get(subscription::get)
                    .put(subscription::edit)
                    .delete(subscription::delete),
            )
            .route("/auth/server", get(auth_server_handler))
            .route("/notifiers", get(subscription::notifier_get));
        #[cfg(feature = "websockets")]
        {
            router = router.route("/notifiers/ws", get(subscription::notifier_websocket_get));
        }
        let mut mqtt_notifier_router = subscription::mqtt_notifier();
        mqtt_notifier_router =
            mqtt_notifier_router.route("/topics/upload/report", mqtt_upload_route());
        router = router
            .nest("/notifiers/mqtt", mqtt_notifier_router)
            .nest("/notifiers/push-mqtt", subscription::push_mqtt_notifier());
        #[cfg(feature = "internal-oauth")]
        {
            router = router
                .route("/auth/token", post(auth::token))
                .route("/users", get(user::get_all).post(user::add_user))
                .route(
                    "/users/{id}",
                    get(user::get)
                        .put(user::edit)
                        .delete(user::delete_user)
                        .post(user::add_credential),
                )
                .route(
                    "/users/{user_id}/{client_id}",
                    delete(user::delete_credential),
                );
        }
        router
            .fallback(handler_404)
            .layer(middleware::from_fn(method_not_allowed))
            .layer(TraceLayer::new_for_http())
    }

    pub fn into_router(self) -> axum::Router {
        Self::router_without_state().with_state(self)
    }
}

async fn method_not_allowed(req: Request, next: Next) -> impl IntoResponse {
    let resp = next.run(req).await;
    let status = resp.status();
    match status {
        StatusCode::METHOD_NOT_ALLOWED => Err(AppError::MethodNotAllowed),
        _ => Ok(resp),
    }
}

async fn handler_404() -> AppError {
    AppError::NotFound
}

/// Handles the request to the `/auth/server` endpoint by replying with the correct `/auth/token` endpoint.
async fn auth_server_handler(State(state): State<AppState>) -> Json<AuthServerInfo> {
    Json(AuthServerInfo {
        token_url: state.jwt_manager.token_url().clone(),
    })
}

#[cfg(feature = "internal-oauth")]
impl FromRef<AppState> for Arc<dyn AuthSource> {
    fn from_ref(state: &AppState) -> Arc<dyn AuthSource> {
        state.storage.auth()
    }
}

impl FromRef<AppState> for Arc<dyn ProgramCrud> {
    fn from_ref(state: &AppState) -> Arc<dyn ProgramCrud> {
        state.storage.programs()
    }
}

impl FromRef<AppState> for Arc<dyn EventCrud> {
    fn from_ref(state: &AppState) -> Arc<dyn EventCrud> {
        state.storage.events()
    }
}

impl FromRef<AppState> for Arc<dyn ReportCrud> {
    fn from_ref(state: &AppState) -> Arc<dyn ReportCrud> {
        state.storage.reports()
    }
}

impl FromRef<AppState> for Arc<dyn VenCrud> {
    fn from_ref(state: &AppState) -> Arc<dyn VenCrud> {
        state.storage.vens()
    }
}

impl FromRef<AppState> for Arc<dyn VenObjectPrivacy> {
    fn from_ref(state: &AppState) -> Arc<dyn VenObjectPrivacy> {
        state.storage.ven_object_privacy()
    }
}

impl FromRef<AppState> for Arc<dyn ResourceCrud> {
    fn from_ref(state: &AppState) -> Arc<dyn ResourceCrud> {
        state.storage.resources()
    }
}

impl FromRef<AppState> for Arc<dyn ResourceGroupCrud> {
    fn from_ref(state: &AppState) -> Self {
        state.storage.resource_groups()
    }
}

impl FromRef<AppState> for Arc<dyn SubscriptionCrud> {
    fn from_ref(state: &AppState) -> Self {
        state.storage.subscriptions()
    }
}

#[cfg(test)]
mod test {
    use openleadr_wire::{
        ClientId,
        subscription::{Subscription, SubscriptionId, SubscriptionRequest},
    };

    use crate::data_source::Crud;

    use super::*;

    struct MockDataSource {}
    impl DataSource for MockDataSource {
        fn programs(&self) -> Arc<dyn ProgramCrud> {
            unimplemented!()
        }

        fn reports(&self) -> Arc<dyn ReportCrud> {
            unimplemented!()
        }

        fn events(&self) -> Arc<dyn EventCrud> {
            unimplemented!()
        }

        fn vens(&self) -> Arc<dyn VenCrud> {
            unimplemented!()
        }

        fn ven_object_privacy(&self) -> Arc<dyn VenObjectPrivacy> {
            unimplemented!()
        }

        fn resources(&self) -> Arc<dyn ResourceCrud> {
            unimplemented!()
        }

        fn resource_groups(&self) -> Arc<dyn ResourceGroupCrud> {
            unimplemented!()
        }

        fn subscriptions(&self) -> Arc<dyn SubscriptionCrud> {
            Arc::new(MockSubscriptionSource)
        }

        #[cfg(feature = "internal-oauth")]
        fn auth(&self) -> Arc<dyn AuthSource> {
            unimplemented!()
        }

        fn connection_active(&self) -> bool {
            unimplemented!()
        }
    }

    struct MockSubscriptionSource;

    #[async_trait::async_trait]
    impl Crud for MockSubscriptionSource {
        type Type = Subscription;
        type Id = SubscriptionId;
        type NewType = SubscriptionRequest;
        type Error = AppError;
        type Filter = subscription::QueryParams;
        type PermissionFilter = Option<ClientId>;

        async fn create(
            &self,
            _new: Self::NewType,
            _client_id: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }

        async fn retrieve(
            &self,
            _id: &Self::Id,
            _client_id: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }

        async fn retrieve_all(
            &self,
            _filter: &Self::Filter,
            _client_id: &Self::PermissionFilter,
        ) -> Result<Vec<Self::Type>, Self::Error> {
            Ok(vec![])
        }

        async fn update(
            &self,
            _id: &Self::Id,
            _new: Self::NewType,
            _client_id: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }

        async fn delete(
            &self,
            _id: &Self::Id,
            _client_id: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
    }

    impl SubscriptionCrud for MockSubscriptionSource {}

    // It is critical for the safety assumption of set_env_var and remove_env_var that the tests in
    // this module do not run in parallel.
    #[serial_test::serial]
    mod state_from_env_var {
        use super::*;

        fn set_env_var(key: &str, value: &str) {
            // SAFETY: env::set_var is used only in this module with `[serial_test::serial]`
            unsafe {
                env::set_var(key, value);
            }
        }

        fn remove_env_var(key: &str) {
            // SAFETY: env::remove_var is used only in this module with `[serial_test::serial]`
            unsafe {
                env::remove_var(key);
            }
        }

        fn clean_env() {
            remove_env_var("OAUTH_BASE64_SECRET");
            remove_env_var("OAUTH_TYPE");
            remove_env_var("OAUTH_KEY_TYPE");
            remove_env_var("OAUTH_PEM");
            remove_env_var("OAUTH_JWKS_LOCATION");
            remove_env_var("OAUTH_VALID_AUDIENCES");
        }

        #[tokio::test]
        #[should_panic(expected = "OAUTH_BASE64_SECRET must have at least 32 bytes")]
        async fn internal_oauth_short_secret() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var("OAUTH_BASE64_SECRET", "1234");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(expected = "OAUTH_BASE64_SECRET contains invalid base64 string")]
        async fn internal_oauth_invalid_base64_secret() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var("OAUTH_BASE64_SECRET", "&");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        async fn implicit_internal_oauth() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var(
                "OAUTH_BASE64_SECRET",
                "60QL3fluRYn/21n0zNoPe1np5aB6P9C75b0Nbkwu4FM=",
            );
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        async fn explicit_internal_oauth() {
            clean_env();
            set_env_var("OAUTH_TYPE", "INTERNAL");
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var(
                "OAUTH_BASE64_SECRET",
                "60QL3fluRYn/21n0zNoPe1np5aB6P9C75b0Nbkwu4FM=",
            );
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        async fn explicit_internal_explicit_key_type_oauth() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var("OAUTH_TYPE", "INTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "HMAC");
            set_env_var(
                "OAUTH_BASE64_SECRET",
                "60QL3fluRYn/21n0zNoPe1np5aB6P9C75b0Nbkwu4FM=",
            );
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(expected = "Internal OAuth provider only supports HMAC JWT keys")]
        async fn explicit_internal_explicit_wrong_key_type_oauth() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://localhost:3000/auth/token");
            set_env_var("OAUTH_TYPE", "INTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "RSA");
            set_env_var(
                "OAUTH_BASE64_SECRET",
                "60QL3fluRYn/21n0zNoPe1np5aB6P9C75b0Nbkwu4FM=",
            );
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(
            expected = "Must specify key type for external OAuth provider. Use OAUTH_KEY_TYPE environment variable"
        )]
        async fn external_missing_key_type_oauth() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_VALID_AUDIENCES", "http://localhost:3000,");
            set_env_var("OAUTH_PEM", "./tests/assets/public-rsa.pem");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(
            expected = "OAUTH_PEM or OAUTH_JWKS_LOCATION environment variable must be set for external OAuth provider with the given key type"
        )]
        async fn external_missing_jwks_location_oauth_and_oauth_pem() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_VALID_AUDIENCES", "http://localhost:3000,");
            set_env_var("OAUTH_KEY_TYPE", "RSA");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        async fn external_missing_valid_audiences_oauth() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "RSA");
            set_env_var("OAUTH_JWKS_LOCATION", "http://localhost:3000/jwks");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        async fn external_rsa() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "RSA");
            set_env_var("OAUTH_JWKS_LOCATION", "http://localhost:3000/jwks");
            set_env_var("OAUTH_VALID_AUDIENCES", "http://localhost:3000,");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(expected = "Cannot read EC key: Error(InvalidKeyFormat)")]
        async fn external_provide_rsa_key_instead_of_ec() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "EC");
            set_env_var("OAUTH_VALID_AUDIENCES", "http://localhost:3000,");
            set_env_var("OAUTH_PEM", "./tests/assets/public-rsa.pem");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }

        #[tokio::test]
        #[should_panic(expected = "Cannot read Ed key: Error(InvalidKeyFormat)")]
        async fn external_provide_rsa_key_instead_of_ed() {
            clean_env();
            set_env_var("OAUTH_TOKEN_URL", "http://sometwhere/auth/token");
            set_env_var("OAUTH_TYPE", "EXTERNAL");
            set_env_var("OAUTH_KEY_TYPE", "ED");
            set_env_var("OAUTH_VALID_AUDIENCES", "http://localhost:3000,");
            set_env_var("OAUTH_PEM", "./tests/assets/public-rsa.pem");
            AppState::new(MockDataSource {}, &VtnConfig::from_env()).await;
        }
    }
}
