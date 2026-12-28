use crate::{error::AppError, state::AppState};
use axum::{
    Json,
    extract::{FromRequest, FromRequestParts, Request, State, rejection::JsonRejection},
    http::{Uri, header},
    response::{IntoResponse, Response},
};
use axum_extra::extract::{Query, QueryRejection};
use openleadr_wire::target::Target;
use reqwest::StatusCode;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, Error as _},
};
use std::{fmt::Debug, num::ParseIntError};
use url::form_urlencoded;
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

/// One page of a collection.
///
/// The response has a `Link` header (RFC 8288) with relation type `next` if objects remain after
/// this page.
pub(crate) struct Page<T> {
    items: Vec<T>,
    next_link: Option<String>,
}

impl<T> Page<T> {
    /// Creates the page that starts at `skip` and has at most `limit` items.
    ///
    /// To detect whether there is a next page, `items` must be retrieved with a limit of `limit + 1`.
    fn new(mut items: Vec<T>, uri: &Uri, skip: i64, limit: i64) -> Self {
        let has_next = items.len() as i64 > limit;
        items.truncate(limit as usize);

        let next_link = has_next.then(|| {
            let query = uri.query().unwrap_or_default().as_bytes();
            let next_query = form_urlencoded::Serializer::new(String::new())
                .extend_pairs(form_urlencoded::parse(query).filter(|(key, _)| key != "skip"))
                .append_pair("skip", &(skip + limit).to_string())
                .finish();
            format!(r#"<?{next_query}>; rel="next""#)
        });

        Self { items, next_link }
    }

    fn len(&self) -> usize {
        self.items.len()
    }
}

impl<T: Serialize> IntoResponse for Page<T> {
    fn into_response(self) -> Response {
        match self.next_link {
            Some(link) => ([(header::LINK, link)], Json(self.items)).into_response(),
            None => Json(self.items).into_response(),
        }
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
    use super::Page;
    use crate::{VtnConfig, data_source::PostgresStorage, jwt::Scope, state::AppState};
    use axum::{
        Router,
        body::Body,
        http::{self, Request, StatusCode, Uri, header},
    };
    use http_body_util::BodyExt;
    use openleadr_wire::problem::Problem;
    use reqwest::Method;
    use serde::de::DeserializeOwned;
    use sqlx::PgPool;
    use std::{
        collections::HashSet,
        fmt::Display,
        future::IntoFuture,
        net::{Ipv4Addr, SocketAddr},
    };
    use tokio::{net::TcpListener, task::JoinHandle};
    use tower::ServiceExt;
    use url::Url;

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

    #[test]
    fn next_link_keeps_other_query_parameters() {
        let next_link = |uri: &'static str, skip| {
            Page::new(vec![1, 2, 3], &Uri::from_static(uri), skip, 2).next_link
        };

        assert_eq!(next_link("/events", 0).unwrap(), r#"<?skip=2>; rel="next""#);
        assert_eq!(
            next_link(
                "/events?targets=group-1&skip=4&targets=a%26b%3E&limit=2&programID=p",
                4
            )
            .unwrap(),
            r#"<?targets=group-1&targets=a%26b%3E&limit=2&programID=p&skip=6>; rel="next""#
        );

        let last_page = Page::new(vec![1, 2], &Uri::from_static("/events"), 0, 2);
        assert_eq!(last_page.next_link, None);
        assert_eq!(last_page.items, vec![1, 2]);
    }

    /// Requests `path` and follows the links to the next page until there are none.
    /// Returns the ids of the objects on each page.
    async fn follow_links(test: &ApiTest, path: &str) -> Vec<Vec<String>> {
        let base = Url::parse("http://localhost").unwrap();
        let mut next = Some(base.join(path).unwrap());
        let mut pages = vec![];

        while let Some(url) = next {
            let request = Request::builder()
                .uri(&url[url::Position::BeforePath..])
                .header(header::AUTHORIZATION, format!("Bearer {}", test.token))
                .body(Body::empty())
                .unwrap();
            let response = test.router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{url}");

            next = response.headers().get(header::LINK).map(|link| {
                let target = link
                    .to_str()
                    .unwrap()
                    .strip_prefix('<')
                    .and_then(|link| link.strip_suffix(r#">; rel="next""#))
                    .unwrap();
                url.join(target).unwrap()
            });

            let body = response.into_body().collect().await.unwrap().to_bytes();
            let objects: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
            pages.push(
                objects
                    .iter()
                    .map(|object| object["id"].as_str().unwrap().to_string())
                    .collect(),
            );
        }

        pages
    }

    #[sqlx::test(fixtures(
        "users",
        "vens",
        "resources",
        "resource_groups",
        "programs",
        "events",
        "reports",
        "subscriptions"
    ))]
    async fn following_links_returns_each_object_once(db: PgPool) {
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
            let all = follow_links(&test, &format!("/{endpoint}")).await;
            assert_eq!(all.len(), 1, "{endpoint} should fit on one page");
            assert!(all[0].len() > 1, "{endpoint} needs multiple objects");

            let pages = follow_links(&test, &format!("/{endpoint}?limit=1")).await;
            assert!(pages.iter().all(|page| page.len() == 1), "{endpoint}");
            assert_eq!(pages.concat(), all[0], "{endpoint}");
        }
    }

    #[sqlx::test]
    async fn links_with_equal_timestamps_and_default_limit(db: PgPool) {
        // All rows of a single statement have the same `now()`
        sqlx::query(
            "INSERT INTO program (id, created_date_time, modification_date_time, program_name, targets)
             SELECT 'program-' || i, now(), now(), 'program-' || i,
                    CASE WHEN i <= 100 THEN ARRAY['group-1'] ELSE ARRAY['group-2'] END
             FROM generate_series(1, 120) i",
        )
        .execute(&db)
        .await
        .unwrap();

        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        for (path, page_sizes) in [
            ("/programs", vec![50, 50, 20]),
            // the limit is capped
            ("/programs?limit=100", vec![50, 50, 20]),
            // no link when the last page is full
            ("/programs?targets=group-1", vec![50, 50]),
            ("/programs?skip=110", vec![10]),
            ("/programs?skip=1000", vec![0]),
        ] {
            let pages = follow_links(&test, path).await;
            let sizes: Vec<_> = pages.iter().map(Vec::len).collect();
            assert_eq!(sizes, page_sizes, "{path}");

            let unique: HashSet<_> = pages.iter().flatten().collect();
            assert_eq!(unique.len(), sizes.iter().sum::<usize>(), "{path}");
        }
    }

    #[sqlx::test]
    async fn healthcheck(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![]).await;

        let status = test.empty_request(Method::GET, "/health").await;
        assert_eq!(status, StatusCode::OK);
    }
}
