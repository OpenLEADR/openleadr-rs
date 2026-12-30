#![deny(rustdoc::broken_intra_doc_links)]
#![deny(rustdoc::private_intra_doc_links)]

mod api;
pub mod data_source;
mod error;
pub mod jwt;
#[cfg(feature = "mdns")]
pub mod mdns;
pub mod state;

#[cfg(feature = "postgres")]
use crate::data_source::PostgresStorage;
use crate::{data_source::Migrate, state::AppState};

use tokio::net::TcpListener;
use tracing::{info, warn};

#[derive(Clone, Debug)]
pub struct VtnConfig {
    pub port: u16,
    pub mdns_ip_address: String,
    pub mdns_host_name: String,
    pub mdns_service_type: String,
    pub mdns_server_name: String,
    pub mdns_base_path: String,
    /// Comma-separated `programName`s for local VENs, advertised as the `program_names` TXT record
    pub mdns_program_names: Option<String>,
    /// URL of the VTN's OpenAPI specification, advertised as the `openapi_url` TXT record
    pub mdns_openapi_url: Option<String>,
    pub mqtt_url: Option<String>,
    pub mqtt_advertise_url: Option<String>,
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<String>,
    pub mqtt_topic_prefix: String,
    pub mqtt_ca_path: Option<String>,
    pub mqtt_ingest_reports: bool,
}

impl VtnConfig {
    /// Load configuration from environment variables
    pub fn from_env() -> Self {
        Self {
            port: std::env::var("PORT")
                .ok()
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(3000),
            mdns_ip_address: std::env::var("MDNS_IP_ADDRESS")
                .unwrap_or_else(|_| "127.0.0.1".to_string()),
            mdns_host_name: std::env::var("MDNS_HOST_NAME")
                .unwrap_or_else(|_| "vtn.local.".to_string()),
            mdns_service_type: std::env::var("MDNS_SERVICE_TYPE")
                .unwrap_or_else(|_| "_openadr3._tcp.local.".to_string()),
            mdns_server_name: std::env::var("MDNS_SERVER_NAME")
                .unwrap_or_else(|_| "openleadr-vtn".to_string()),
            mdns_base_path: std::env::var("MDNS_BASE_PATH").unwrap_or_else(|_| "".to_string()),
            mdns_program_names: std::env::var("MDNS_PROGRAM_NAMES").ok(),
            mdns_openapi_url: std::env::var("MDNS_OPENAPI_URL").ok(),
            mqtt_url: std::env::var("MQTT_URL").ok(),
            mqtt_advertise_url: std::env::var("MQTT_ADVERTISE_URL").ok(),
            mqtt_username: std::env::var("MQTT_USERNAME").ok(),
            mqtt_password: std::env::var("MQTT_PASSWORD").ok(),
            mqtt_topic_prefix: std::env::var("MQTT_TOPIC_PREFIX").unwrap_or_default(),
            mqtt_ca_path: std::env::var("MQTT_CA_PATH").ok(),
            mqtt_ingest_reports: std::env::var("MQTT_INGEST_REPORTS")
                .ok()
                .and_then(|s| s.parse::<bool>().ok())
                .unwrap_or_default(),
        }
    }

    /// Like [`VtnConfig::from_env`], but when MQTT is not configured in the environment, use the
    /// test MQTT broker of `docker-compose.yml`.
    #[cfg(any(test, feature = "live-db-test"))]
    pub fn from_env_with_test_defaults() -> Self {
        let mut config = Self::from_env();
        if config.mqtt_url.is_none()
            && config.mqtt_username.is_none()
            && config.mqtt_password.is_none()
        {
            let port = std::env::var("MQTT_PORT").unwrap_or_else(|_| "1883".to_string());
            config.mqtt_url = Some(format!("mqtt://localhost:{port}"));
            config.mqtt_username = Some("user".to_string());
            config.mqtt_password = Some("password".to_string());
            config.mqtt_ingest_reports = true;
        }
        config
    }
}

pub struct VtnServer {
    #[cfg(feature = "mdns")]
    pub mdns_handle: mdns_sd::ServiceDaemon,
    pub router: axum::Router,
    pub listener: TcpListener,
    pub config: VtnConfig,
}

impl VtnServer {
    pub async fn new(config: VtnConfig) -> Result<Self, Box<dyn std::error::Error>> {
        let addr = format!("0.0.0.0:{}", config.port);
        let listener = TcpListener::bind(addr).await.unwrap();
        info!("listening on http://{}", listener.local_addr().unwrap());

        #[cfg(feature = "postgres")]
        let storage = PostgresStorage::from_env().await?;

        #[cfg(not(feature = "postgres"))]
        compile_error!(
            "No storage backend selected. Please enable the `postgres` feature flag during compilation"
        );

        if let Err(e) = storage.migrate().await {
            warn!("Database migration failed: {}", e);
        }

        let state = AppState::new(storage, &config).await;
        let router = state.into_router();

        #[cfg(any(
            feature = "compression-br",
            feature = "compression-deflate",
            feature = "compression-gzip",
            feature = "compression-zstd"
        ))]
        let router = router.layer(tower_http::compression::CompressionLayer::new());

        #[cfg(feature = "mdns")]
        let mdns_handle = crate::mdns::register_mdns_vtn_service(&config).await;

        Ok(VtnServer {
            #[cfg(feature = "mdns")]
            mdns_handle,
            router,
            listener,
            config,
        })
    }

    /// Wait for mDNS service to become discoverable
    #[cfg(feature = "mdns")]
    pub async fn wait_for_mdns_ready(
        &self,
        timeout: tokio::time::Duration,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let receiver = self
            .mdns_handle
            .browse(&self.config.mdns_service_type)
            .map_err(|e| format!("Failed to browse: {}", e))?;

        loop {
            tokio::select! {
                event = async { receiver.recv_async().await } => {
                    match event {
                        Ok(mdns_sd::ServiceEvent::ServiceResolved(info)) => {
                            if info.get_fullname().contains(&self.config.mdns_server_name) {
                                return Ok(true);
                            }
                        },
                        Ok(_) => continue,
                        Err(e) => tracing::error!("Error receiving event: {:?}", e),
                    }
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::now() + timeout) => { return Ok(false) }
            }
        }
    }

    #[cfg(feature = "mdns")]
    pub async fn shutdown(self) {
        self.mdns_handle.shutdown().ok();
    }
}
