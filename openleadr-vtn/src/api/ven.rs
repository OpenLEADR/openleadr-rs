use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State},
    http::Uri,
};
use reqwest::StatusCode;
use serde::Deserialize;
use tracing::{info, trace};
use validator::Validate;

use openleadr_wire::{
    subscription::{AnyObject, Operation},
    values_map::ValuesMap,
    ven::{Ven, VenId, VenRequest},
};

use crate::{
    api::{
        AppResponse, Page, TargetQueryParams, ValidatedJson, ValidatedQuery,
        subscription::{self, NotifierState},
    },
    data_source::{EventCrud, VenCrud, VenObjectPrivacy},
    error::AppError,
    jwt::{Scope, User},
};

pub async fn get_all(
    State(ven_source): State<Arc<dyn VenCrud>>,
    uri: Uri,
    ValidatedQuery(mut query_params): ValidatedQuery<QueryParams>,
    User(user): User,
) -> Result<Page<Ven>, AppError> {
    trace!(?query_params);

    // One more than requested, to know whether there is a next page
    let limit = query_params.limit;
    query_params.limit += 1;

    let vens = if user.has_scope(Scope::ReadAll) {
        ven_source.retrieve_all(&query_params, &None).await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        ven_source
            .retrieve_all(&query_params, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'read_all' or 'read_ven_objects' scope",
        ));
    };

    let page = Page::new(vens, &uri, query_params.skip, limit);

    trace!(client_id = user.sub, "retrieved {} VENs", page.len());

    Ok(page)
}

pub async fn get(
    State(ven_source): State<Arc<dyn VenCrud>>,
    Path(id): Path<VenId>,
    User(user): User,
) -> AppResponse<Ven> {
    let ven = if user.has_scope(Scope::ReadAll) {
        ven_source.retrieve(&id, &None).await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        ven_source.retrieve(&id, &Some(user.client_id()?)).await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'read_all' or 'read_ven_objects' scope",
        ));
    };

    trace!(%ven.id, ven.ven_name=ven.content.ven_name, client_id = user.sub, "VEN retrieved");

    Ok(Json(ven))
}

pub async fn add(
    State(event_source): State<Arc<dyn EventCrud>>,
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(notifier_state): State<Arc<NotifierState>>,
    User(user): User,
    ValidatedJson(new_ven): ValidatedJson<VenRequest>,
) -> Result<(StatusCode, Json<Ven>), AppError> {
    let ven = if user.has_scope(Scope::WriteVensBl) {
        ven_source.create(new_ven, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        let VenClientVenRequest {
            ven_name,
            attributes,
        } = new_ven.try_into()?;
        let new_ven = VenRequest {
            ven_name,
            client_id: Some(user.client_id()?),
            // There cannot be a VEN object for this client yet, so there are no targets to keep
            targets: vec![],
            attributes,
        };
        ven_source.create(new_ven, &Some(user.client_id()?)).await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_ven' scope",
        ));
    };

    info!(%ven.id, ven.ven_name=ven.content.ven_name, client_id = user.sub, "VEN added");

    subscription::notify(
        &*ven_source,
        &*event_source,
        &*privacy,
        &notifier_state,
        Operation::Create,
        AnyObject::Ven(ven.clone()),
        None,
    )
    .await;

    Ok((StatusCode::CREATED, Json(ven)))
}

pub async fn edit(
    State(event_source): State<Arc<dyn EventCrud>>,
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(notifier_state): State<Arc<NotifierState>>,
    Path(id): Path<VenId>,
    User(user): User,
    ValidatedJson(update): ValidatedJson<VenRequest>,
) -> AppResponse<Ven> {
    let ven = if user.has_scope(Scope::WriteVensBl) {
        ven_source.update(&id, update, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        let VenClientVenRequest {
            ven_name,
            attributes,
        } = update.try_into()?;
        let update = VenRequest {
            ven_name,
            // The storage keeps the clientID, and for a VEN client also the targets the BL assigned
            client_id: None,
            targets: vec![],
            attributes,
        };
        ven_source
            .update(&id, update, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_ven' scope",
        ));
    };

    info!(%ven.id, ven.ven_name=ven.content.ven_name, client_id = user.sub, "VEN updated");

    subscription::notify(
        &*ven_source,
        &*event_source,
        &*privacy,
        &notifier_state,
        Operation::Update,
        AnyObject::Ven(ven.clone()),
        None,
    )
    .await;

    Ok(Json(ven))
}

pub async fn delete(
    State(event_source): State<Arc<dyn EventCrud>>,
    State(ven_source): State<Arc<dyn VenCrud>>,
    State(privacy): State<Arc<dyn VenObjectPrivacy>>,
    State(notifier_state): State<Arc<NotifierState>>,
    Path(id): Path<VenId>,
    User(user): User,
) -> AppResponse<Ven> {
    let deleted_ven = if user.has_scope(Scope::WriteVensBl) {
        ven_source.delete(&id, &None).await?
    } else if user.has_scope(Scope::WriteVensVen) {
        ven_source.delete(&id, &Some(user.client_id()?)).await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'write_vens_bl' or 'write_vens_ven' scope",
        ));
    };

    info!(
        %deleted_ven.ven.id,
        ven.ven_name=deleted_ven.ven.content.ven_name,
        client_id = user.sub,
        "VEN deleted"
    );

    let notify = async |object: AnyObject| {
        subscription::notify(
            &*ven_source,
            &*event_source,
            &*privacy,
            &notifier_state,
            Operation::Delete,
            object,
            None,
        )
        .await;
    };

    for resource in deleted_ven.resources {
        notify(AnyObject::Resource(resource)).await;
    }

    notify(AnyObject::Ven(deleted_ven.ven.clone())).await;

    Ok(Json(deleted_ven.ven))
}

/// The fields of a [`VenRequest`] that a VEN client may provide,
/// see the OpenADR 3 Definition, section "VEN Created Object Privacy".
pub(crate) struct VenClientVenRequest {
    pub(crate) ven_name: String,
    pub(crate) attributes: Vec<ValuesMap>,
}

impl TryFrom<VenRequest> for VenClientVenRequest {
    type Error = AppError;

    /// Fails with 403 Forbidden if the request contains a field only a BL may provide.
    /// Empty `targets` pass, as they may result from deserializing `null`.
    fn try_from(request: VenRequest) -> Result<Self, Self::Error> {
        // Exhaustive on purpose: a new field in `VenRequest` must be handled here
        let VenRequest {
            ven_name,
            client_id,
            targets,
            attributes,
        } = request;

        if client_id.is_some() {
            return Err(AppError::Forbidden(
                "A VEN client must not provide a clientID",
            ));
        }
        if !targets.is_empty() {
            return Err(AppError::Forbidden("A VEN client must not provide targets"));
        }

        Ok(Self {
            ven_name,
            attributes,
        })
    }
}

#[derive(Deserialize, Validate, Debug)]
#[serde(rename_all = "camelCase")]
pub struct QueryParams {
    #[validate(length(min = 1, max = 128))]
    pub(crate) ven_name: Option<String>,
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
mod tests {
    use crate::{api::test::ApiTest, jwt::Scope};
    use axum::{body::Body, http::StatusCode};
    use openleadr_wire::{Ven, problem::Problem, ven::VenRequest};
    use reqwest::Method;
    use sqlx::PgPool;

    mod permissions {
        use super::*;

        #[sqlx::test(fixtures("vens"))]
        async fn cannot_read_vens_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| *s != Scope::ReadAll && *s != Scope::ReadVenObjects)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::GET, "/vens", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn cannot_read_ven_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|s| *s != Scope::ReadAll && *s != Scope::ReadVenObjects)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::GET, "/vens/ven-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn cannot_add_ven_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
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
                    "/vens",
                    Body::from(
                        r#"
                        {
                          "clientID": "new-ven-client-id",
                          "venName": "new-ven-name"
                        }"#,
                    ),
                )
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn cannot_edit_ven_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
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
                    "/vens/ven-1",
                    Body::from(
                        r#"
                        {
                          "clientID": "ven-1-client-id",
                          "venName": "ven-1-name"
                        }"#,
                    ),
                )
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn cannot_delete_resource_without_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|&s| s != Scope::WriteVensBl && s != Scope::WriteVensVen)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::DELETE, "/vens/ven-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn can_delete_own_resource_with_correct_scope(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
                "ven-1-client-id",
                Scope::all()
                    .into_iter()
                    .filter(|&s| s != Scope::WriteVensBl)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Ven>(Method::DELETE, "/vens/ven-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::OK);
        }

        #[sqlx::test(fixtures("vens"))]
        async fn ven_cannot_delete_other_ven(db: PgPool) {
            let test = ApiTest::new(
                db.clone(),
                "test-client",
                Scope::all()
                    .into_iter()
                    .filter(|&s| s != Scope::WriteVensBl)
                    .collect(),
            )
            .await;

            let (status, _) = test
                .request::<Problem>(Method::DELETE, "/vens/ven-1", Body::empty())
                .await;

            assert_eq!(status, StatusCode::NOT_FOUND);
        }
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn get_all_unfiltered(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let (status, mut vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);

        assert_eq!(vens.len(), 5);
        vens.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        assert_eq!(vens[0].id.as_str(), "ven-1");
        assert_eq!(vens[1].id.as_str(), "ven-2");
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn get_all_filtered(db: PgPool) {
        let test = ApiTest::new(db.clone(), "test-client", vec![Scope::ReadAll]).await;

        let (status, vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens?skip=1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 4);

        let (status, vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens?limit=1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 1);

        let (status, vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens?targets=group-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 3);
        assert_eq!(vens[0].id.as_str(), "ven-1");
        assert_eq!(vens[1].id.as_str(), "ven-3");
        assert_eq!(vens[2].id.as_str(), "ven-4");

        let (status, vens) = test
            .request::<Vec<Ven>>(
                Method::GET,
                "/vens?targets=group-1&targets=group-2",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 4);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn get_all_ven_user(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadVenObjects]).await;

        let (status, vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 1);
        assert_eq!(vens[0].id.as_str(), "ven-1");

        let (status, vens) = test
            .request::<Vec<Ven>>(
                Method::GET,
                "/vens?targets=group-1&targets=private-value",
                Body::empty(),
            )
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(vens.len(), 1);
        assert_eq!(vens[0].id.as_str(), "ven-1");

        let (status, vens) = test
            .request::<Vec<Ven>>(Method::GET, "/vens?targets=group-2", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert!(vens.is_empty());
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn get_single_bl_client(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let (status, ven) = test
            .request::<Ven>(Method::GET, "/vens/ven-1", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.id.as_str(), "ven-1");
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn get_single_ven_client(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadVenObjects]).await;

        let (status, ven) = test
            .request::<Ven>(Method::GET, "/vens/ven-1", Body::empty())
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.id.as_str(), "ven-1");

        let (status, problem) = test
            .request::<Problem>(Method::GET, "/vens/ven-2", Body::empty())
            .await;

        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(problem.status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn ven_can_add_and_edit_ven(db: PgPool) {
        let test = ApiTest::new(
            db,
            "test-client",
            vec![Scope::WriteVensVen, Scope::ReadVenObjects],
        )
        .await;

        let new_ven = r#"{"venName":"new-ven"}"#;
        let (status, ven) = test
            .request::<Ven>(Method::POST, "/vens", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(ven.content.ven_name, "new-ven");
        assert_eq!(
            ven.content.client_id,
            Some("test-client".parse().unwrap()),
            "the VTN writes the clientID from the token"
        );

        let ven_id = ven.id.as_str();

        let (status, ven) = test
            .request::<Ven>(Method::GET, &format!("/vens/{ven_id}"), Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.id.as_str(), ven_id);

        let new_ven = r#"{"venName":"new-ven-2"}"#;
        let (status, ven) = test
            .request::<Ven>(Method::PUT, &format!("/vens/{ven_id}"), Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "new-ven-2");

        let (status, ven) = test
            .request::<Ven>(Method::GET, &format!("/vens/{ven_id}"), Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "new-ven-2");
        assert_eq!(ven.id.as_str(), ven_id);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn bl_can_add_ven(db: PgPool) {
        let test = ApiTest::new(
            db,
            "test-client",
            vec![Scope::WriteVensBl, Scope::ReadVenObjects],
        )
        .await;

        let new_ven = r#"
            {
              "venName":"new-ven",
              "clientID": "new-ven-client-id",
              "targets": ["group-1", "private-value"]
            }"#;
        let (status, ven) = test
            .request::<Ven>(Method::POST, "/vens", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(ven.content.ven_name, "new-ven");
        assert_eq!(
            ven.content.client_id,
            Some("new-ven-client-id".parse().unwrap())
        );
        assert_eq!(
            ven.content.targets,
            vec!["group-1".parse().unwrap(), "private-value".parse().unwrap()]
        );
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn ven_cannot_add_ven_with_bl_only_fields(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensVen]).await;

        for (new_ven, detail) in [
            (
                r#"{"venName": "new-ven", "clientID": "test-client"}"#,
                "A VEN client must not provide a clientID",
            ),
            (
                r#"{"venName": "new-ven", "targets": ["group-1"]}"#,
                "A VEN client must not provide targets",
            ),
        ] {
            let (status, problem) = test
                .request::<Problem>(Method::POST, "/vens", Body::from(new_ven))
                .await;

            assert_eq!(status, StatusCode::FORBIDDEN, "{new_ven}");
            assert_eq!(problem.detail.as_deref(), Some(detail));
        }
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn ven_can_add_ven_with_null_or_empty_targets(db: PgPool) {
        for (client_id, new_ven) in [
            ("client-a", r#"{"venName": "ven-a", "targets": null}"#),
            ("client-b", r#"{"venName": "ven-b", "targets": []}"#),
        ] {
            let test = ApiTest::new(db.clone(), client_id, vec![Scope::WriteVensVen]).await;
            let (status, ven) = test
                .request::<Ven>(Method::POST, "/vens", Body::from(new_ven))
                .await;

            assert_eq!(status, StatusCode::CREATED, "{new_ven}");
            assert!(ven.content.targets.is_empty());
        }
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn bl_cannot_add_ven_without_client_id(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let new_ven = r#"{"venName": "new-ven"}"#;
        let (status, problem) = test
            .request::<Problem>(Method::POST, "/vens", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail.as_deref(),
            Some("A VEN object requires a clientID")
        );
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn bl_can_edit_ven(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl, Scope::ReadAll]).await;

        let new_ven = r#"
            {
              "venName":"updated",
              "clientID": "ven-1-client-id",
              "targets": ["group-2"]
            }"#;
        let (status, ven) = test
            .request::<Ven>(Method::PUT, "/vens/ven-1", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "updated");
        assert_eq!(
            ven.content.client_id,
            Some("ven-1-client-id".parse().unwrap())
        );
        assert_eq!(ven.content.targets, vec!["group-2".parse().unwrap()]);

        let (status, ven) = test
            .request::<Ven>(Method::GET, "/vens/ven-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "updated");
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn ven_cannot_create_ven_with_conflicting_client_id(db: PgPool) {
        // This VEN should not be able to create a new VEN object, as there already exists a VEN object with the same client_id
        // See also https://github.com/oadr3-org/specification/issues/374
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        let new_ven = r#"{"venName":"new-ven"}"#;
        let (status, problem) = test
            .request::<Problem>(Method::POST, "/vens", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(problem.status, StatusCode::CONFLICT);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn bl_cannot_create_ven_with_conflicting_client_id(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensBl]).await;

        let new_ven = r#"
          {
            "venName":"new-ven",
            "clientID": "ven-1-client-id"
          }"#;
        let (status, problem) = test
            .request::<Problem>(Method::POST, "/vens", Body::from(new_ven))
            .await;

        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(problem.status, StatusCode::CONFLICT);
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn ven_cannot_update_ven_with_client_id(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        // Sending back the object as read, without removing the clientID, is forbidden too
        let updated_ven = r#"
            {
              "venName":"updated-name",
              "clientID": "ven-1-client-id"
            }"#;
        let (status, problem) = test
            .request::<Problem>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            problem.detail.as_deref(),
            Some("A VEN client must not provide a clientID")
        );
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn bl_can_edit_ven_without_client_id(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::WriteVensBl]).await;

        let updated_ven = r#"{"venName":"updated-name"}"#;
        let (status, ven) = test
            .request::<Ven>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "updated-name");
        assert_eq!(
            ven.content.client_id,
            Some("ven-1-client-id".parse().unwrap())
        );
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn ven_cannot_update_other_ven(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        let updated_ven = r#"{"venName":"updated-name"}"#;
        let (status, _) = test
            .request::<Problem>(Method::PUT, "/vens/ven-2", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn ven_cannot_edit_their_targets(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        let updated_ven = r#"
            {
              "venName":"updated-name",
              "targets": ["group-2"]
            }"#;
        let (status, problem) = test
            .request::<Problem>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            problem.detail.as_deref(),
            Some("A VEN client must not provide targets")
        );
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn ven_update_keeps_targets(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensVen]).await;

        for updated_ven in [
            r#"{"venName": "updated-name"}"#,
            r#"{"venName": "updated-name", "targets": null}"#,
            r#"{"venName": "updated-name", "targets": []}"#,
        ] {
            let (status, ven) = test
                .request::<Ven>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
                .await;

            assert_eq!(status, StatusCode::OK, "{updated_ven}");
            assert_eq!(ven.content.ven_name, "updated-name");
            assert_eq!(
                ven.content.targets,
                vec!["group-1".parse().unwrap(), "private-value".parse().unwrap()],
                "{updated_ven}"
            );
        }
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn bl_can_edit_ven_targets(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensBl]).await;

        let updated_ven = r#"
            {
              "venName":"updated-name",
              "targets": ["group-2"],
              "clientID": "ven-1-client-id"
            }"#;
        let (status, ven) = test
            .request::<Ven>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(ven.content.ven_name, "updated-name");
        assert_eq!(ven.content.targets, vec!["group-2".parse().unwrap()]);
    }

    #[sqlx::test(fixtures("users", "vens"))]
    async fn cannot_update_client_id(db: PgPool) {
        let test = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteVensBl]).await;

        // Updating the client_id should fail
        let updated_ven = r#"
            {
              "venName":"updated-name",
              "targets": [],
              "clientID": "ven-2-client-id"
            }"#;
        let (status, problem) = test
            .request::<Problem>(Method::PUT, "/vens/ven-1", Body::from(updated_ven))
            .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(problem.status, StatusCode::BAD_REQUEST);
    }

    #[sqlx::test]
    async fn name_constraint_validation(db: PgPool) {
        let test = ApiTest::new(db, "test-client", vec![Scope::ReadAll]).await;

        let too_long = "This is more than 128 characters long and should be rejected This is more than 128 characters long and should be rejected asdfasd";
        let vens = [
            (Some("client_id".parse().unwrap()), ""),
            (Some("client_id".parse().unwrap()), too_long),
            (None, ""),
            (None, too_long),
        ]
        .map(|(client_id, ven_name)| VenRequest {
            ven_name: ven_name.to_string(),
            client_id,
            targets: vec![],
            attributes: vec![],
        });

        for ven in &vens {
            let (status, error) = test
                .request::<Problem>(
                    Method::POST,
                    "/vens",
                    Body::from(serde_json::to_vec(&ven).unwrap()),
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
