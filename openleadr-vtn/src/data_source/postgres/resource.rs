use crate::{
    api::resource::QueryParams,
    data_source::{Crud, ResourceCrud, postgres::to_json_value},
    error::AppError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId,
    resource::{Resource, ResourceId, ResourceRequest},
    target::Target,
    ven::VenId,
};
use sqlx::{PgConnection, PgPool};
use tracing::{error, trace, warn};

impl ResourceCrud for PgResourceStorage {}

pub(crate) struct PgResourceStorage {
    db: PgPool,
}

const CLIENT_ID_MISMATCH: &str =
    "The clientID of a resource must match the clientID of the VEN it belongs to";

impl From<PgPool> for PgResourceStorage {
    fn from(db: PgPool) -> Self {
        Self { db }
    }
}

#[derive(Debug)]
pub(crate) struct PostgresResource {
    id: String,
    created_date_time: DateTime<Utc>,
    modification_date_time: DateTime<Utc>,
    resource_name: String,
    attributes: Option<serde_json::Value>,
    targets: Vec<Target>,
    ven_id: String,
    client_id: String,
}

impl TryFrom<PostgresResource> for Resource {
    type Error = AppError;

    #[tracing::instrument(name = "TryFrom<PostgresResource> for Resource")]
    fn try_from(value: PostgresResource) -> Result<Self, Self::Error> {
        let attributes = match value.attributes {
            None => vec![],
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<ValuesMap>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        Ok(Self {
            id: value.id.parse()?,
            created_date_time: value.created_date_time,
            modification_date_time: value.modification_date_time,
            content: ResourceRequest {
                resource_name: value.resource_name,
                ven_id: Some(value.ven_id.parse()?),
                client_id: Some(value.client_id.parse()?),
                attributes,
                targets: value.targets,
            },
        })
    }
}

#[async_trait]
impl Crud for PgResourceStorage {
    type Type = Resource;
    type Id = ResourceId;
    type NewType = ResourceRequest;
    type Error = AppError;
    type Filter = QueryParams;
    type PermissionFilter = Option<ClientId>;
    type DeleteType = Resource;

    async fn create(
        &self,
        new: Self::NewType,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let Some(ven_id) = &new.ven_id else {
            return Err(AppError::BadRequest("A resource requires a venID"));
        };

        let mut tx = self.db.begin().await?;

        let ven_client_id = sqlx::query_scalar!(
            r#"
            SELECT client_id FROM ven WHERE id = $1 FOR KEY SHARE
            "#,
            ven_id.as_str()
        )
        .fetch_optional(&mut *tx)
        .await?;

        let Some(ven_client_id) = ven_client_id else {
            return Err(AppError::BadRequest(
                "The venID does not refer to an existing VEN",
            ));
        };

        if new
            .client_id
            .as_ref()
            .is_some_and(|client_id| client_id.as_str() != ven_client_id)
        {
            return Err(AppError::BadRequest(CLIENT_ID_MISMATCH));
        }

        let resource: Resource = sqlx::query_as!(
            PostgresResource,
            r#"
            WITH new_resource AS (
                INSERT INTO resource (
                    id,
                    created_date_time,
                    modification_date_time,
                    resource_name,
                    ven_id,
                    attributes,
                    targets
                )
                VALUES (gen_random_uuid(), now(), now(), $1, $2, $3, $4)
                RETURNING
                    id,
                    created_date_time,
                    modification_date_time,
                    resource_name,
                    ven_id,
                    attributes,
                    targets as "targets:Vec<Target>"
            )
            SELECT new_resource.*, v.client_id
            FROM new_resource
                JOIN ven v ON v.id = new_resource.ven_id;
            "#,
            new.resource_name,
            ven_id.as_str(),
            to_json_value(Some(new.attributes))?,
            new.targets as _,
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;

        Ok(resource)
    }

    async fn retrieve(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let resource = sqlx::query_as!(
            PostgresResource,
            r#"
            SELECT
                r.id,
                r.created_date_time,
                r.modification_date_time,
                r.resource_name,
                r.ven_id,
                r.attributes,
                r.targets as "targets:Vec<Target>",
                v.client_id
            FROM resource r
                JOIN ven v on r.ven_id = v.id
            WHERE r.id = $1
              AND ($2::text IS NULL OR v.client_id = $2)
            "#,
            id.as_str(),
            client_id as _
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        Ok(resource)
    }

    async fn retrieve_all(
        &self,
        filter: &Self::Filter,
        client_id: &Self::PermissionFilter,
    ) -> Result<Vec<Self::Type>, Self::Error> {
        let res = sqlx::query_as!(
            PostgresResource,
            r#"
            SELECT
                r.id,
                r.created_date_time,
                r.modification_date_time,
                r.resource_name,
                r.ven_id,
                r.attributes,
                r.targets as "targets:Vec<Target>",
                v.client_id
            FROM resource r
                JOIN ven v on r.ven_id = v.id
            WHERE ($1::text IS NULL OR r.ven_id = $1)
                AND ($2::text IS NULL OR r.resource_name = $2)
                AND (array_length($3::text[], 1) IS NULL OR r.targets && $3)
                AND ($4::text IS NULL OR v.client_id = $4)
            ORDER BY r.created_date_time, r.id
            OFFSET $5 LIMIT $6
            "#,
            filter.ven_id as _,
            filter.resource_name,
            filter.targets.as_deref() as _,
            client_id as _,
            filter.skip,
            filter.limit,
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect::<Result<Vec<_>, _>>()?;

        trace!("retrieved {} resources", res.len());

        Ok(res)
    }

    async fn update(
        &self,
        id: &Self::Id,
        new: Self::NewType,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let mut tx = self.db.begin().await?;

        let old = sqlx::query!(
            r#"
            SELECT r.ven_id, v.client_id
            FROM resource r
                JOIN ven v ON v.id = r.ven_id
            WHERE r.id = $1
            "#,
            id.as_str()
        )
        .fetch_one(&mut *tx)
        .await?;

        if let Some(new_ven_id) = &new.ven_id
            && old.ven_id != new_ven_id.as_str()
        {
            let error = "Tried to update `ven_id` of resource. \
            This is not allowed in the current version of openLEADR as the specification is not quite \
            clear about if that should be allowed. If you disagree with that interpretation, please open \
            an issue on GitHub.";
            error!(resource_id = id.as_str(), "{}", error);
            return Err(Self::Error::BadRequest(error));
        }

        if let Some(new_client_id) = &new.client_id
            && old.client_id != new_client_id.as_str()
        {
            return Err(Self::Error::BadRequest(CLIENT_ID_MISMATCH));
        }

        // A VEN client cannot change the targets: in the same statement, so that targets a BL
        // changes concurrently are not overwritten
        let resource: Resource = sqlx::query_as!(
            PostgresResource,
            r#"
            UPDATE resource r
            SET modification_date_time = now(),
                resource_name = $2,
                attributes = $3,
                targets = CASE WHEN $5::text IS NULL THEN $4 ELSE r.targets END
            FROM ven v
            WHERE r.ven_id = v.id
              AND r.id = $1
              AND ($5::text IS NULL OR v.client_id = $5)
            RETURNING
                r.id,
                r.created_date_time,
                r.modification_date_time,
                r.resource_name,
                r.ven_id,
                r.attributes,
                r.targets as "targets:Vec<Target>",
                v.client_id
            "#,
            id.as_str(),
            new.resource_name,
            to_json_value(Some(new.attributes))?,
            new.targets as _,
            client_id as _
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;

        Ok(resource)
    }

    async fn delete(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error> {
        Ok(sqlx::query_as!(
            PostgresResource,
            r#"
            DELETE FROM resource r
                   USING ven v
            WHERE r.ven_id = v.id
              AND r.id = $1
              AND ($2::text IS NULL OR v.client_id = $2)
            RETURNING
                r.id,
                r.created_date_time,
                r.modification_date_time,
                r.resource_name,
                r.ven_id,
                r.attributes,
                r.targets as "targets:Vec<Target>",
                v.client_id
            "#,
            id.as_str(),
            client_id as _
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?)
    }
}

pub(super) async fn delete_resources_by_ven_id(
    conn: &mut PgConnection,
    ven_id: &VenId,
) -> Result<Vec<Resource>, AppError> {
    sqlx::query_as!(
        PostgresResource,
        r#"
        DELETE
        FROM resource r
            USING ven v
        WHERE r.ven_id = v.id AND r.ven_id = $1
        RETURNING
            r.id,
            r.created_date_time,
            r.modification_date_time,
            r.resource_name,
            r.ven_id,
            r.attributes,
            r.targets as "targets:Vec<Target>",
            v.client_id
        "#,
        ven_id.as_str()
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(TryInto::try_into)
    .collect()
}

#[cfg(test)]
#[cfg(feature = "live-db-test")]
mod test {
    use crate::{
        api::{TargetQueryParams, resource::QueryParams},
        data_source::{Crud, postgres::resource::PgResourceStorage},
    };
    use sqlx::PgPool;

    impl Default for QueryParams {
        fn default() -> Self {
            Self {
                resource_name: None,
                ven_id: None,
                targets: TargetQueryParams(None),
                skip: 0,
                limit: 50,
            }
        }
    }

    impl QueryParams {
        fn ven_id(ven_id: &str) -> QueryParams {
            Self {
                ven_id: Some(ven_id.parse().unwrap()),
                ..Self::default()
            }
        }
    }

    #[sqlx::test(fixtures("users", "vens", "resources"))]
    async fn retrieve_all(db: PgPool) {
        let repo = PgResourceStorage::from(db.clone());

        let resources = repo
            .retrieve_all(
                &QueryParams::ven_id("ven-1"),
                &Some("ven-1-client-id".parse().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resources.len(), 2);

        let resources = repo
            .retrieve_all(
                &QueryParams::ven_id("ven-2"),
                &Some("ven-2-client-id".parse().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resources.len(), 3);

        let filters = QueryParams {
            resource_name: Some("resource-1-name".to_string()),
            ven_id: Some("ven-1".parse().unwrap()),
            ..Default::default()
        };

        let resources = repo
            .retrieve_all(&filters, &Some("ven-1-client-id".parse().unwrap()))
            .await
            .unwrap();
        assert_eq!(resources.len(), 1);
        assert_eq!(resources[0].content.resource_name, "resource-1-name");
        assert_eq!(
            resources[0].content.client_id,
            Some("ven-1-client-id".parse().unwrap())
        );

        // Ensure a client cannot see resources of another client
        let resources = repo
            .retrieve_all(
                &QueryParams::ven_id("ven-2"),
                &Some("ven-1-client-id".parse().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(resources.len(), 0);
    }
}
