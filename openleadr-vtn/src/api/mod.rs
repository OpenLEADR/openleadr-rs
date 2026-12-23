use crate::{error::AppError, state::AppState};
use axum::{
    Json,
    extract::{FromRequest, FromRequestParts, Request, State, rejection::JsonRejection},
    response::IntoResponse,
};
use axum_extra::extract::{Query, QueryRejection};
use openleadr_wire::target::Target;
use reqwest::StatusCode;
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeOwned, Error as _},
};
use std::{fmt::Debug, num::ParseIntError};
use validator::Validate;

pub(crate) mod auth;
pub(crate) mod event;
pub(crate) mod program;
pub(crate) mod report;
pub(crate) mod resource;
pub(crate) mod resource_group;
pub(crate) mod subscription;
#[cfg(feature = "internal-oauth")]
pub(crate) mod user;
pub(crate) mod ven;

pub(crate) type AppResponse<T> = Result<Json<T>, AppError>;

#[cfg(feature = "internal-oauth")]
#[derive(Debug, Clone)]
pub(crate) struct ValidatedForm<T>(T);

#[derive(Debug, Clone)]
pub(crate) struct ValidatedQuery<T>(pub T);

#[derive(Debug, Clone)]
pub(crate) struct ValidatedJson<T>(pub T);

#[derive(Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(PartialEq, Eq))]
#[serde(transparent)]
pub(crate) struct TargetQueryParams(pub Option<Vec<Target>>);

impl TargetQueryParams {
    pub fn as_deref(&self) -> &[Target] {
        self.0.as_deref().unwrap_or_default()
    }
}

/// Maximum page size for list requests. The specification requires at least 50.
const MAX_PAGE_SIZE: i64 = 50;

/// Page size when the client does not provide a `limit`
fn default_limit() -> i64 {
    50
}

/// Deserializes the `limit` query parameter, capping it to `MAX`.
fn capped_limit<'de, const MAX: i64, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let limit: Result<i64, ParseIntError> = String::deserialize(deserializer)?.parse();
    match limit {
        Ok(limit) => Ok(limit.min(MAX)),
        Err(e) => Err(D::Error::custom(e)),
    }
}

impl<T, S> FromRequest<S> for ValidatedJson<T>
where
    T: DeserializeOwned + Validate,
    S: Send + Sync,
    Json<T>: FromRequest<S, Rejection = JsonRejection>,
{
    type Rejection = AppError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let Json(value) = Json::<T>::from_request(req, state).await?;
        value.validate()?;
        Ok(ValidatedJson(value))
    }
}

impl<T, S> FromRequestParts<S> for ValidatedQuery<T>
where
    T: DeserializeOwned + Validate + Debug,
    S: Send + Sync,
    Query<T>: FromRequestParts<S, Rejection = QueryRejection>,
{
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let Query(value) = Query::<T>::from_request_parts(parts, state).await?;
        value.validate()?;
        Ok(ValidatedQuery(value))
    }
}

#[cfg(feature = "internal-oauth")]
impl<T, S> FromRequest<S> for ValidatedForm<T>
where
    T: DeserializeOwned + Validate,
    S: Send + Sync,
    axum::extract::Form<T>: FromRequest<S, Rejection = axum::extract::rejection::FormRejection>,
{
    type Rejection = AppError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let axum::extract::Form(value) = axum::extract::Form::<T>::from_request(req, state).await?;
        value.validate()?;
        Ok(ValidatedForm(value))
    }
}

pub async fn healthcheck(State(app_state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    if !app_state.storage.connection_active() {
        return Err(AppError::StorageConnectionError);
    }

    Ok((StatusCode::OK, "OK"))
}

#[cfg(test)]
pub mod test {
    use crate::{VtnConfig, data_source::PostgresStorage, jwt::Scope, state::AppState};
    use axum::{
        Router,
        body::Body,
        http::{self, Request, StatusCode, header},
    };
    use http_body_util::BodyExt;
    use openleadr_wire::problem::Problem;
    use reqwest::Method;
    use serde::de::DeserializeOwned;
    use sqlx::PgPool;
    use std::{
        fmt::Display,
        future::IntoFuture,
        net::{Ipv4Addr, SocketAddr},
    };
    use tokio::{net::TcpListener, task::JoinHandle};
    use tower::ServiceExt;

    pub(crate) struct ApiTest {
        vtn_config: VtnConfig,
        router: Router,
        token: String,
    }

    impl ApiTest {
        pub(crate) async fn new(db: PgPool, client_id: impl Display, scope: Vec<Scope>) -> Self {
            let store = PostgresStorage::new(db).unwrap();
            let mut vtn_config = VtnConfig::from_env();
            vtn_config.mqtt_topic_prefix = uuid::Uuid::new_v4().to_string() + "/";
            vtn_config.mqtt_ingest_reports = true;
            let app_state = AppState::new(store, &vtn_config).await;

            let token = app_state
                .jwt_manager
                .create(
                    std::time::Duration::from_secs(60),
                    client_id.to_string(),
                    scope,
                )
                .unwrap();

            let router = app_state.into_router();

            Self {
                vtn_config,
                router,
                token,
            }
        }

        #[cfg(feature = "websockets")]
        pub(crate) async fn run(
            &self,
        ) -> (String, SocketAddr, JoinHandle<Result<(), std::io::Error>>) {
            let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
                .await
                .unwrap();
            let listen_addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(axum::serve(listener, self.router.clone()).into_future());
            (self.token.clone(), listen_addr, handle)
        }

        pub(crate) async fn request<T: DeserializeOwned>(
            &self,
            method: Method,
            path: &str,
            body: Body,
        ) -> (StatusCode, T) {
            let response = self
                .router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header(
                            http::header::AUTHORIZATION,
                            format!("Bearer {}", self.token),
                        )
                        .header(http::header::CONTENT_TYPE, mime::APPLICATION_JSON.as_ref())
                        .body(body)
                        .unwrap(),
                )
                .await
                .unwrap();

            let status = response.status();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            if status.is_server_error() {
                panic!("{status}: {}", String::from_utf8_lossy(&body));
            }
            let json_body = serde_json::from_slice(&body)
                .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&body)));

            (status, json_body)
        }

        pub(crate) async fn empty_request(&self, method: Method, path: &str) -> StatusCode {
            let response = self
                .router
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header(
                            http::header::AUTHORIZATION,
                            format!("Bearer {}", self.token),
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();

            response.status()
        }

        pub(crate) fn vtn_config(&self) -> &VtnConfig {
            &self.vtn_config
        }
    }

    #[cfg(feature = "internal-oauth")]
    pub(crate) fn jwt_test_token(
        state: &AppState,
        client_id: impl Display,
        scope: Vec<Scope>,
    ) -> String {
        state
            .jwt_manager
            .create(
                std::time::Duration::from_secs(60),
                client_id.to_string(),
                scope,
            )
            .unwrap()
    }

    pub(crate) async fn state(db: PgPool) -> AppState {
        let store = PostgresStorage::new(db).unwrap();
        AppState::new(store, &VtnConfig::from_env()).await
    }

    #[sqlx::test]
    async fn unsupported_media_type(db: PgPool) {
        let mut test = ApiTest::new(
            db.clone(),
            "test-client",
            vec![Scope::ReadAll, Scope::WritePrograms],
        )
        .await;

        let response = (&mut test.router)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/programs")
                    .header(
                        http::header::AUTHORIZATION,
                        format!("Bearer {}", test.token),
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let status = response.status();
        let body = String::from_utf8(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        println!("Response body: {}", body);
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);

        let (status, _) = test
            .request::<Problem>(Method::POST, "/auth/token", Body::empty())
            .await;

        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[sqlx::test]
    async fn method_not_allowed(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![]).await;

        let (status, _) = test
            .request::<Problem>(Method::DELETE, "/programs", Body::empty())
            .await;

        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    #[sqlx::test]
    async fn not_found(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![Scope::WriteVensVen]).await;

        let (status, _) = test
            .request::<Problem>(Method::GET, "/not-existent", Body::empty())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test]
    async fn missing_token_is_401_with_www_authenticate(db: PgPool) {
        let mut test = state(db).await.into_router();

        let response = (&mut test)
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/programs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let status = response.status();
        let headers = response.headers();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(headers[header::WWW_AUTHENTICATE], r#"Bearer realm="VTN""#);
    }

    #[sqlx::test]
    async fn invalid_token_is_401_with_www_authenticate(db: PgPool) {
        let mut test = ApiTest::new(db.clone(), "test-client", vec![]).await;

        let response = (&mut test.router)
            .oneshot(
                Request::builder()
                    .header(header::AUTHORIZATION, "Bearer invalid")
                    .method(Method::GET)
                    .uri("/programs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let status = response.status();
        let headers = response.headers();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            headers[header::WWW_AUTHENTICATE],
            r#"Bearer realm="VTN", error="invalid_token""#
        );
    }

    #[sqlx::test]
    async fn all_lists_accept_large_limit_but_reject_invalid(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        for endpoint in [
            "programs",
            "events",
            "reports",
            "subscriptions",
            "vens",
            "resources",
            "resource_groups",
        ] {
            for (limit, expected) in [
                ("501", StatusCode::OK),
                ("99999999999999999999", StatusCode::BAD_REQUEST),
                ("0", StatusCode::BAD_REQUEST),
                ("-1", StatusCode::BAD_REQUEST),
                ("abc", StatusCode::BAD_REQUEST),
            ] {
                let path = format!("/{endpoint}?limit={limit}");
                let status = test.empty_request(Method::GET, &path).await;
                assert_eq!(status, expected, "{path}");
            }
        }
    }

    #[sqlx::test]
    async fn healthcheck(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![]).await;

        let status = test.empty_request(Method::GET, "/health").await;
        assert_eq!(status, StatusCode::OK);
    }
}
