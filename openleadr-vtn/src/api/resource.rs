use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State},
};
use reqwest::StatusCode;
use serde::Deserialize;
use tracing::{info, trace};
use validator::Validate;

use openleadr_wire::{
    resource::{Resource, ResourceId, ResourceRequest},
    subscription::{AnyObject, Operation},
    values_map::ValuesMap,
    ven::VenId,
};

use crate::{
    api::{
        AppResponse, TargetQueryParams, ValidatedJson, ValidatedQuery, subscription,
        subscription::NotifierState,
    },
    data_source::{EventCrud, ResourceCrud, VenCrud, VenObjectPrivacy},
    error::AppError,
    jwt::{Scope, User},
};

pub async fn get_all(
    State(resource_source): State<Arc<dyn ResourceCrud>>,
    ValidatedQuery(query_params): ValidatedQuery<QueryParams>,
    User(user): User,
) -> AppResponse<Vec<Resource>> {
    trace!(?query_params);

    let resources = if user.has_scope(Scope::ReadAll) {
        resource_source.retrieve_all(&query_params, &None).await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        resource_source
            .retrieve_all(&query_params, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'read_all' or 'read_ven_objects' scope",
        ));
    };

    trace!(
        client_id = user.sub,
        "retrieved {} resources",
        resources.len()
    );

    Ok(Json(resources))
}

pub async fn get(
    State(resource_source): State<Arc<dyn ResourceCrud>>,
    Path(id): Path<ResourceId>,
    User(user): User,
) -> AppResponse<Resource> {
    let resource = if user.has_scope(Scope::ReadAll) {
        resource_source.retrieve(&id, &None).await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        resource_source
            .retrieve(&id, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'read_all' or 'read_ven_objects' scope",
        ));
    };

    trace!(
        %resource.id,
        resource.resource_name=resource.content.resource_name,
        client_id = user.sub,
        "resource retrieved"
    );

    Ok(Json(resource))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Handler which uses many aspects of the state"
)]
pub async fn add(
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(event_source): State<Arc<dyn EventCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(resource_source): State<Arc<dyn ResourceCrud>>,
    State(notifier_state): State<Arc<NotifierState>>,
    State(object_privacy): State<Arc<dyn VenObjectPrivacy>>,
    User(user): User,
    ValidatedJson(new_resource): ValidatedJson<ResourceRequest>,
) -> Result<(StatusCode, Json<Resource>), AppError> {
    let resource = if user.has_scope(Scope::WriteVensBl) {
        resource_source.create(new_resource, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        let VenClientResourceRequest {
            resource_name,
            attributes,
        } = new_resource.try_into()?;
        let Some(ven_id) = object_privacy
            .ven_id_by_client_id(&user.client_id()?)
            .await?
        else {
            return Err(AppError::BadRequest(
                "No VEN object associated with this clientID",
            ));
        };
        let new_resource = ResourceRequest {
            resource_name,
            targets: vec![],
            ven_id: Some(ven_id),
            // The storage returns the clientID of the VEN
            client_id: None,
            attributes,
        };
        resource_source
            .create(new_resource, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_ven' scope",
        ));
    };

    info!(
        %resource.id,
        resource.resource_name=resource.content.resource_name,
        client_id = user.sub,
        "resource added"
    );

    subscription::notify(
        &*ven_source,
        &*event_source,
        &*privacy,
        &notifier_state,
        Operation::Create,
        AnyObject::Resource(resource.clone()),
        None,
    )
    .await;

    Ok((StatusCode::CREATED, Json(resource)))
}

#[expect(
    clippy::too_many_arguments,
    reason = "This is a handler which needs a lot of the state."
)]
pub async fn edit(
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(event_source): State<Arc<dyn EventCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(resource_source): State<Arc<dyn ResourceCrud>>,
    State(notifier_state): State<Arc<NotifierState>>,
    Path(id): Path<ResourceId>,
    User(user): User,
    ValidatedJson(update): ValidatedJson<ResourceRequest>,
) -> AppResponse<Resource> {
    let resource = if user.has_scope(Scope::WriteVensBl) {
        resource_source.update(&id, update, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        let VenClientResourceRequest {
            resource_name,
            attributes,
        } = update.try_into()?;

        // Only finds resources of the VEN object that belongs to this client
        let orig_resource = resource_source
            .retrieve(&id, &Some(user.client_id()?))
            .await?;

        let new_resource = ResourceRequest {
            resource_name,
            // Keep the targets the BL assigned
            targets: orig_resource.content.targets,
            ven_id: orig_resource.content.ven_id,
            client_id: orig_resource.content.client_id,
            attributes,
        };
        resource_source
            .update(&id, new_resource, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_ven' scope",
        ));
    };

    info!(
        %resource.id,
        resource.resource_name=resource.content.resource_name,
        client_id = user.sub,
        "resource updated"
    );

    subscription::notify(
        &*ven_source,
        &*event_source,
        &*privacy,
        &notifier_state,
        Operation::Update,
        AnyObject::Resource(resource.clone()),
        None,
    )
    .await;

    Ok(Json(resource))
}

pub async fn delete(
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(event_source): State<Arc<dyn EventCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(resource_source): State<Arc<dyn ResourceCrud>>,
    State(notifier_state): State<Arc<NotifierState>>,
    Path(id): Path<ResourceId>,
    User(user): User,
) -> AppResponse<Resource> {
    let resource = if user.has_scope(Scope::WriteVensBl) {
        resource_source.delete(&id, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        resource_source
            .delete(&id, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_vens' scope",
        ));
    };

    info!(%id, client_id = user.sub, "deleted resource");

    subscription::notify(
        &*ven_source,
        &*event_source,
        &*privacy,
        &notifier_state,
        Operation::Delete,
        AnyObject::Resource(resource.clone()),
        None,
    )
    .await;

    Ok(Json(resource))
}

/// The fields of a [`ResourceRequest`] that a VEN client may provide,
/// see the OpenADR 3 Definition, section "VEN Created Object Privacy".
pub(crate) struct VenClientResourceRequest {
    pub(crate) resource_name: String,
    pub(crate) attributes: Vec<ValuesMap>,
}

impl TryFrom<ResourceRequest> for VenClientResourceRequest {
    type Error = AppError;

    /// Fails with 403 Forbidden if the request contains a field only a BL may provide.
    /// Empty `targets` pass, as they may result from deserializing `null`.
    fn try_from(request: ResourceRequest) -> Result<Self, Self::Error> {
        // Exhaustive on purpose: a new field in `ResourceRequest` must be handled here
        let ResourceRequest {
            resource_name,
            targets,
            ven_id,
            client_id,
            attributes,
        } = request;

        if client_id.is_some() {
            return Err(AppError::Forbidden(
                "A VEN client must not provide a clientID",
            ));
        }
        if ven_id.is_some() {
            return Err(AppError::Forbidden("A VEN client must not provide a venID"));
        }
        if !targets.is_empty() {
            return Err(AppError::Forbidden("A VEN client must not provide targets"));
        }

        Ok(Self {
            resource_name,
            attributes,
        })
    }
}

#[derive(Deserialize, Validate, Debug)]
#[serde(rename_all = "camelCase")]
pub struct QueryParams {
    #[validate(length(min = 1, max = 128))]
    pub(crate) resource_name: Option<String>,
    #[serde(rename = "venID")]
    pub(crate) ven_id: Option<VenId>,
    pub(crate) targets: TargetQueryParams,
    #[serde(default)]
    #[validate(range(min = 0))]
    pub(crate) skip: i64,
    #[validate(range(min = 1))]
    #[serde(
        default = "super::default_limit",
        deserialize_with = "super::capped_limit::<{ super::MAX_PAGE_SIZE }, _>"
    )]
    pub(crate) limit: i64,
}

#[cfg(test)]
#[cfg(feature = "live-db-test")]
mod test {
    use crate::{api::test::ApiTest, jwt::Scope};
    use axum::body::Body;
    use openleadr_wire::{
        problem::Problem,
        resource::{Resource, ResourceRequest},
    };
    use reqwest::{Method, StatusCode};
    use sqlx::PgPool;

    mod permissions {
        use super::*;

        #[sqlx::test(fixtures("vens", "resources"))]
        async fn cannot_read_resources_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db,
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| *s != Scope::ReadAll && *s != Scope::ReadVenObjects)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::GET, "/resources", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens", "resources"))]
        async fn cannot_read_resource_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db,
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| *s != Scope::ReadAll && *s != Scope::ReadVenObjects)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::GET, "/resources/resource-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens", "resources"))]
        async fn cannot_add_resource_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db,
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| !(*s == Scope::WriteVensBl || *s == Scope::WriteVensVen))
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(
                    Method::POST,
                    "/resources",
                    Body::from(r#"{"resourceName":"new-resource", "venID": "ven-1"}"#),
                )
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens", "resources"))]
        async fn cannot_edit_resource_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db,
                "ven-1-client-id",
                Scope::all()
                    .into_iter()
                    .filter(|s| !(*s == Scope::WriteVensBl || *s == Scope::WriteVensVen))
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(
                    Method::PUT,
                    "/resources/resource-1",
                    Body::from(r#"{"resourceName":"new-resource", "venID": "ven-1"}"#),
                )
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens", "resources"))]
        async fn cannot_delete_resource_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db,
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| !(*s == Scope::WriteVensBl || *s == Scope::WriteVensVen))
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::DELETE, "/resources/resource-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn test_get_all(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![Scope::ReadAll]).await;

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 5);

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?venID=ven-1", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?venID=ven-2", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 3);

        // test with ven user
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadVenObjects]).await;

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?venID=ven-1", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);

        // VEN client cannot access resources of other VENs
        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?venID=ven-2", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(resources.is_empty());
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn bl_get_all_filtered(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?skip=1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 4);

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?limit=1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 1);

        // Limit must be at least 1
        let (status, _) = test
            .request::<Problem>(Method::GET, "/resources?limit=0", Body::empty())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?targets=group-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);

        let (status, resources) = test
            .request::<Vec<Resource>>(
                Method::GET,
                "/resources?targets=group-1&targets=somewhere-in-the-nowhere",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);

        let (status, resources) = test
            .request::<Vec<Resource>>(
                Method::GET,
                "/resources?targets=group-1&targets=group-2",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 3);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_get_all_filtered(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadVenObjects]).await;

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);

        let (status, resources) = test
            .request::<Vec<Resource>>(Method::GET, "/resources?targets=group-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 1);

        let (status, resources) = test
            .request::<Vec<Resource>>(
                Method::GET,
                "/resources?targets=group-1&targets=somewhere-in-the-nowhere",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 1);

        let (status, resources) = test
            .request::<Vec<Resource>>(
                Method::GET,
                "/resources?targets=group-1&targets=group-2",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resources.len(), 2);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn filter_by_name(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let (status, resource) = test
            .request::<Vec<Resource>>(
                Method::GET,
                "/resources?resourceName=resource-2-name",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource[0].id.as_str(), "resource-2");
        assert_eq!(resource.len(), 1);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn bl_get_single_resource(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let (status, resource) = test
            .request::<Resource>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.id.as_str(), "resource-1");
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_get_single_resource(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadVenObjects]).await;

        let (status, resource) = test
            .request::<Resource>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.id.as_str(), "resource-1");

        let (status, _) = test
            .request::<Problem>(Method::GET, "/resources/resource-2", Body::empty())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("vens"))]
    async fn bl_add_resource(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, resource) = test
            .request::<Resource>(
                Method::POST,
                "/resources",
                Body::from(
                    r#"
                  {
                    "resourceName":"new-resource",
                    "venID": "ven-1",
                    "clientID": "ven-1-client-id"
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(resource.content.resource_name, "new-resource");
        assert_eq!(resource.content.ven_id, Some("ven-1".parse().unwrap()));
        assert_eq!(
            resource.content.client_id,
            Some("ven-1-client-id".parse().unwrap())
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn bl_add_resource_without_client_id(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, resource) = test
            .request::<Resource>(
                Method::POST,
                "/resources",
                Body::from(r#"{"resourceName": "new-resource", "venID": "ven-1"}"#),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(
            resource.content.client_id,
            Some("ven-1-client-id".parse().unwrap()),
            "the VTN returns the clientID of the VEN"
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn bl_cannot_add_resource_without_ven_id(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, problem) = test
            .request::<Problem>(
                Method::POST,
                "/resources",
                Body::from(r#"{"resourceName": "new-resource"}"#),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail.as_deref(),
            Some("A resource requires a venID")
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn bl_cannot_add_resource_to_nonexistent_ven(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        for new_resource in [
            r#"{"resourceName": "new-resource", "venID": "does-not-exist"}"#,
            r#"{"resourceName": "new-resource", "venID": "does-not-exist", "clientID": "ven-1-client-id"}"#,
        ] {
            let (status, problem) = test
                .request::<Problem>(Method::POST, "/resources", Body::from(new_resource))
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{new_resource}");
            assert_eq!(
                problem.detail.as_deref(),
                Some("The venID does not refer to an existing VEN")
            );
        }
    }

    #[sqlx::test(fixtures("vens"))]
    async fn bl_cannot_add_resource_with_client_id_of_other_ven(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, problem) = test
            .request::<Problem>(
                Method::POST,
                "/resources",
                Body::from(
                    r#"
                  {
                    "resourceName":"new-resource",
                    "venID": "ven-1",
                    "clientID": "ven-2-client-id"
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail.as_deref(),
            Some("The clientID of a resource must match the clientID of the VEN it belongs to")
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn ven_cannot_add_resource_with_bl_only_fields(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        for (new_resource, detail) in [
            (
                r#"{"resourceName": "new-resource", "clientID": "ven-1-client-id"}"#,
                "A VEN client must not provide a clientID",
            ),
            (
                r#"{"resourceName": "new-resource", "venID": "ven-1"}"#,
                "A VEN client must not provide a venID",
            ),
            (
                r#"{"resourceName": "new-resource", "targets": ["group-1"]}"#,
                "A VEN client must not provide targets",
            ),
        ] {
            let (status, problem) = test
                .request::<Problem>(Method::POST, "/resources", Body::from(new_resource))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{new_resource}");
            assert_eq!(problem.detail.as_deref(), Some(detail));
        }
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn bl_update_resource(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl, Scope::ReadAll]).await;

        let (status, resource) = test
            .request::<Resource>(
                Method::PUT,
                "/resources/resource-1",
                Body::from(
                    r#"
                  {
                    "resourceName":"updated-resource",
                    "venID": "ven-1",
                    "clientID": "ven-1-client-id",
                    "targets": ["group-3"]
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.content.resource_name, "updated-resource");
        assert_eq!(resource.content.targets, vec!["group-3".parse().unwrap()]);

        let (status, resource) = test
            .request::<Resource>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.content.resource_name, "updated-resource");
        assert_eq!(resource.content.targets, vec!["group-3".parse().unwrap()]);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn bl_update_resource_without_ven_id_keeps_it(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, resource) = test
            .request::<Resource>(
                Method::PUT,
                "/resources/resource-1",
                Body::from(r#"{"resourceName": "updated-resource"}"#),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.content.ven_id, Some("ven-1".parse().unwrap()));
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_cannot_update_resource_with_bl_only_fields(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        for (update, detail) in [
            (
                r#"{"resourceName": "updated-resource", "clientID": "ven-1-client-id"}"#,
                "A VEN client must not provide a clientID",
            ),
            (
                r#"{"resourceName": "updated-resource", "venID": "ven-1"}"#,
                "A VEN client must not provide a venID",
            ),
            (
                r#"{"resourceName": "updated-resource", "targets": ["group-3"]}"#,
                "A VEN client must not provide targets",
            ),
        ] {
            let (status, problem) = test
                .request::<Problem>(Method::PUT, "/resources/resource-1", Body::from(update))
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{update}");
            assert_eq!(problem.detail.as_deref(), Some(detail));
        }
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn cannot_update_ven_id(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let (status, problem) = test
            .request::<Problem>(
                Method::PUT,
                "/resources/resource-1",
                Body::from(
                    r#"
                  {
                    "resourceName":"resource-1-name",
                    "venID": "ven-2",
                    "clientID": "ven-1-client-id"
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(problem.detail.unwrap().contains("ven_id"));
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn bl_delete_resource(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl, Scope::ReadAll]).await;
        let (status, _) = test
            .request::<Resource>(Method::DELETE, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = test
            .request::<Problem>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("vens"))]
    async fn ven_add_resource(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        let (status, resource) = test
            .request::<Resource>(
                Method::POST,
                "/resources",
                Body::from(
                    r#"
                  {
                    "resourceName":"new-resource",
                    "targets": null
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(resource.content.resource_name, "new-resource");
        assert_eq!(resource.content.ven_id, Some("ven-1".parse().unwrap()));
        assert_eq!(
            resource.content.client_id,
            Some("ven-1-client-id".parse().unwrap())
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn nonexistent_ven_cannot_add_resource(db: PgPool) {
        let test = ApiTest::new(db, "nonexistent", vec![Scope::WriteVensVen]).await;

        let (status, problem) = test
            .request::<Problem>(
                Method::POST,
                "/resources",
                Body::from(
                    r#"
                  {
                    "resourceName":"new-resource"
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail,
            Some("No VEN object associated with this clientID".to_string())
        );
    }

    #[sqlx::test(fixtures("vens"))]
    async fn ven_cannot_add_resource_to_other_ven(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        let (status, problem) = test
            .request::<Problem>(
                Method::POST,
                "/resources",
                Body::from(
                    r#"
                  {
                    "resourceName":"new-resource",
                    "venID": "ven-2"
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            problem.detail.as_deref(),
            Some("A VEN client must not provide a venID")
        );
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_update_resource(db: PgPool) {
        let test = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteVensVen, Scope::ReadVenObjects],
        )
        .await;

        let (status, resource) = test
            .request::<Resource>(
                Method::PUT,
                "/resources/resource-1",
                Body::from(
                    r#"
                  {
                    "resourceName":"updated-resource",
                    "targets": []
                  }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.content.resource_name, "updated-resource");
        assert_eq!(resource.content.ven_id, Some("ven-1".parse().unwrap()));
        // The VTN keeps the targets the BL assigned
        assert_eq!(
            resource.content.targets,
            vec![
                "group-1".parse().unwrap(),
                "somewhere-in-the-nowhere".parse().unwrap()
            ]
        );

        let (status, resource) = test
            .request::<Resource>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(resource.content.resource_name, "updated-resource");
        assert_eq!(
            resource.content.targets,
            vec![
                "group-1".parse().unwrap(),
                "somewhere-in-the-nowhere".parse().unwrap()
            ]
        );

        // VEN clients are not allowed to update resources of other VENs
        let (status, _) = test
            .request::<Problem>(
                Method::PUT,
                "/resources/resource-2",
                Body::from(r#"{"resourceName":"updated-resource"}"#),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn nonexistent_ven_cannot_update_resource(db: PgPool) {
        let test = ApiTest::new(db, "nonexistent", vec![Scope::WriteVensVen]).await;

        let (status, _) = test
            .request::<Problem>(
                Method::PUT,
                "/resources/resource-1",
                Body::from(r#"{"resourceName":"updated-resource"}"#),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_delete_resource(db: PgPool) {
        let test = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteVensVen, Scope::ReadVenObjects],
        )
        .await;
        let (status, _) = test
            .request::<Resource>(Method::DELETE, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = test
            .request::<Problem>(Method::GET, "/resources/resource-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("vens", "resources"))]
    async fn ven_cannot_delete_resource_of_other_ven(db: PgPool) {
        let test = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteVensVen, Scope::ReadVenObjects],
        )
        .await;
        let (status, _) = test
            .request::<Problem>(Method::DELETE, "/resources/resource-2", Body::empty())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn name_constraint_validation(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll, Scope::WriteVensVen]).await;

        let resources = [
            "",
            "This is more than 128 characters long and should be \
             rejected This is more than \
             128 characters long and should be rejected asdfasd",
        ]
        .map(|resource_name| ResourceRequest {
            resource_name: resource_name.to_string(),
            targets: vec![],
            ven_id: None,
            client_id: None,
            attributes: vec![],
        });

        for resource in &resources {
            let (status, error) = test
                .request::<Problem>(
                    Method::POST,
                    "/resources",
                    Body::from(serde_json::to_vec(&resource).unwrap()),
                )
                .await;

            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(
                error
                    .detail
                    .unwrap()
                    .contains("outside of allowed range 1..=128")
            )
        }
    }
}
