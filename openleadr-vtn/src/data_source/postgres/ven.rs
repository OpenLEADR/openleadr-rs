use crate::{
    api::ven::QueryParams,
    data_source::{
        Crud, DeletedVen, VenCrud, VenObjectPrivacy,
        postgres::{resource::delete_resources_by_ven_id, to_json_value},
    },
    error::AppError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId,
    resource_group::ResourceGroupId,
    target::Target,
    ven::{Ven, VenId, VenRequest},
};
use sqlx::PgPool;
use std::collections::HashSet;
use tracing::{error, trace, warn};

impl VenCrud for PgVenStorage {}

pub(crate) struct PgVenStorage {
    db: PgPool,
}

impl From<PgPool> for PgVenStorage {
    fn from(db: PgPool) -> Self {
        Self { db }
    }
}

#[derive(Debug)]
struct PostgresVen {
    id: String,
    created_date_time: DateTime<Utc>,
    modification_date_time: DateTime<Utc>,
    ven_name: String,
    attributes: Option<serde_json::Value>,
    targets: Vec<Target>,
    client_id: String,
}

impl TryFrom<PostgresVen> for Ven {
    type Error = AppError;

    #[tracing::instrument(name = "TryFrom<PostgresVen> for Ven")]
    fn try_from(pg: PostgresVen) -> Result<Self, Self::Error> {
        let attributes = match pg.attributes {
            None => vec![],
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<PayloadDescriptor>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        Ok(Ven {
            id: pg.id.parse()?,
            created_date_time: pg.created_date_time,
            modification_date_time: pg.modification_date_time,
            content: VenRequest {
                ven_name: pg.ven_name,
                client_id: Some(pg.client_id.parse()?),
                targets: pg.targets,
                attributes,
            },
        })
    }
}

#[async_trait]
impl Crud for PgVenStorage {
    type Type = Ven;
    type Id = VenId;
    type NewType = VenRequest;
    type Error = AppError;
    type Filter = QueryParams;
    type PermissionFilter = Option<ClientId>;
    type DeleteType = DeletedVen;

    async fn create(
        &self,
        new: Self::NewType,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let Some(client_id) = new.client_id else {
            return Err(AppError::BadRequest("A VEN object requires a clientID"));
        };

        let ven: Ven = sqlx::query_as!(
            PostgresVen,
            r#"
            INSERT INTO ven (
                id,
                created_date_time,
                modification_date_time,
                ven_name,
                attributes,
                targets,
                client_id
            )
            VALUES (gen_random_uuid(), now(), now(), $1, $2, $3, $4)
            RETURNING
                id,
                created_date_time,
                modification_date_time,
                ven_name,
                attributes,
                targets as "targets:Vec<Target>",
                client_id
            "#,
            new.ven_name,
            to_json_value(Some(new.attributes))?,
            new.targets as _,
            client_id.as_str()
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        trace!(ven_id = ven.id.as_str(), "created ven");

        Ok(ven)
    }

    async fn retrieve(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let ven: Ven = sqlx::query_as!(
            PostgresVen,
            r#"
            SELECT
                id,
                created_date_time,
                modification_date_time,
                ven_name,
                attributes,
                targets as "targets:Vec<Target>",
                client_id
            FROM ven
            WHERE id = $1
            AND ($2::text IS NULL OR client_id = $2)
            "#,
            id.as_str(),
            client_id as _,
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        trace!(ven_id = ven.id.as_str(), "retrieved ven");

        Ok(ven)
    }

    async fn retrieve_all(
        &self,
        filter: &Self::Filter,
        client_id: &Self::PermissionFilter,
    ) -> Result<Vec<Self::Type>, Self::Error> {
        let vens = sqlx::query_as!(
            PostgresVen,
            r#"
            SELECT
                v.id AS "id!",
                v.created_date_time AS "created_date_time!",
                v.modification_date_time AS "modification_date_time!",
                v.ven_name AS "ven_name!",
                v.attributes,
                v.targets as "targets:Vec<Target>",
                v.client_id
            FROM ven v
            WHERE ($1::text IS NULL OR v.ven_name = $1)
              AND (array_length($2::text[], 1) IS NULL OR v.targets && $2)
              AND ($3::text IS NULL OR v.client_id = $3)
            ORDER BY v.created_date_time DESC, v.id
            OFFSET $4 LIMIT $5
            "#,
            filter.ven_name,
            filter.targets.as_deref() as _,
            client_id as _,
            filter.skip,
            filter.limit,
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(|ven| ven.try_into())
        .collect::<Result<Vec<_>, AppError>>()?;

        trace!("retrieved {} ven(s)", vens.len());

        Ok(vens)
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
            SELECT client_id FROM ven WHERE id = $1
            "#,
            id.as_str()
        )
        .fetch_one(&mut *tx)
        .await?;

        if let Some(client_id) = client_id
            && old.client_id != client_id.as_str()
        {
            warn!(
                client_id = ?client_id,
                ven_id = id.as_str(),
                "Client tried to update VEN it does not own"
            );
            return Err(Self::Error::NotFound);
        }

        if let Some(new_client_id) = &new.client_id
            && old.client_id != new_client_id.as_str()
        {
            let error = "Tried to update `client_id` of VEN. \
                This is not allowed in the current version of openLEADR as the specification is not quite \
                clear about if that should be allowed. If you disagree with that interpretation, please open \
                an issue on GitHub.";
            error!(ven_id = id.as_str(), "{}", error);
            return Err(Self::Error::BadRequest(error));
        }

        let ven: Ven = sqlx::query_as!(
            PostgresVen,
            r#"
            UPDATE ven
            SET modification_date_time = now(),
                ven_name = $2,
                attributes = $3,
                targets = CASE WHEN $5::text IS NULL THEN $4 ELSE targets END
            WHERE id = $1
            RETURNING
                id,
                modification_date_time,
                created_date_time,
                ven_name,
                attributes,
                targets as "targets:Vec<Target>",
                client_id
            "#,
            id.as_str(),
            new.ven_name,
            to_json_value(Some(new.attributes))?,
            new.targets as _,
            client_id as _,
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;
        trace!(ven_id = id.as_str(), "updated ven");

        Ok(ven)
    }

    async fn delete(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error> {
        let mut tx = self.db.begin().await?;

        // Lock the VEN, so a resource cannot be added to it while its resources are deleted
        let owner = sqlx::query!(
            r#"
            SELECT client_id FROM ven WHERE id = $1 FOR UPDATE
            "#,
            id.as_str()
        )
        .fetch_one(&mut *tx)
        .await?;

        if let Some(client_id) = client_id
            && owner.client_id != client_id.as_str()
        {
            warn!(
                client_id = ?client_id,
                ven_id = id.as_str(),
                "Client tried to delete VEN it does not own"
            );
            return Err(Self::Error::NotFound);
        }

        let resources = delete_resources_by_ven_id(&mut tx, id).await?;

        let ven: Ven = sqlx::query_as!(
            PostgresVen,
            r#"
            DELETE FROM ven
            WHERE id = $1
            RETURNING
                id,
                created_date_time,
                modification_date_time,
                ven_name,
                attributes,
                targets as "targets:Vec<Target>",
                client_id
            "#,
            id.as_str(),
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;

        trace!(ven_id = id.as_str(), "deleted ven");

        Ok(DeletedVen { ven, resources })
    }
}

#[async_trait]
impl VenObjectPrivacy for PgVenStorage {
    async fn targets_by_client_id(&self, client_id: &ClientId) -> Result<Vec<Target>, AppError> {
        // According to the spec, a client_id MUST match at most one VEN object, see also https://github.com/oadr3-org/specification/discussions/372
        let ven_targets = sqlx::query_scalar!(
            r#"
            SELECT targets FROM ven WHERE ven.client_id = $1
            "#,
            client_id.as_str()
        )
        .fetch_one(&self.db)
        .await?;

        let resource_targets = sqlx::query_scalar!(
            r#"
            SELECT resource.targets
            FROM ven
                     JOIN resource ON ven.id = resource.ven_id
            WHERE ven.client_id = $1
            "#,
            client_id.as_str()
        )
        .fetch_all(&self.db)
        .await?;

        // If a resource owned by a ven with matching client_id is a descendant of a certain resource group,
        // also include that resource group's targets
        let resource_group_targets = sqlx::query_scalar!(
            r#"
            SELECT DISTINCT rg.targets
            FROM rg_visible AS v
            INNER JOIN resource_group AS rg ON rg.id = v.rg_id
            WHERE v.client_id = $1
            "#,
            client_id.as_str()
        )
        .fetch_all(&self.db)
        .await?;

        let unique_targets = ven_targets
            .into_iter()
            .chain(resource_targets.into_iter().flatten())
            .chain(resource_group_targets.into_iter().flatten())
            .map(|target| target.parse())
            .collect::<Result<HashSet<_>, _>>()?;

        Ok(unique_targets.into_iter().collect())
    }

    async fn resource_group_visible_for_client(
        &self,
        client_id: &ClientId,
        resource_group_id: &ResourceGroupId,
    ) -> Result<bool, AppError> {
        Ok(sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM rg_visible WHERE rg_id = $1 AND client_id = $2
            ) AS "exists!"
            "#,
            resource_group_id.as_str(),
            client_id.as_str()
        )
        .fetch_one(&self.db)
        .await?)
    }

    async fn ven_id_by_client_id(&self, client_id: &ClientId) -> Result<Option<VenId>, AppError> {
        Ok(sqlx::query_scalar!(
            r#"
            SELECT id FROM ven WHERE client_id = $1
            "#,
            client_id.as_str()
        )
        .fetch_optional(&self.db)
        .await?
        .map(|id| id.parse())
        .transpose()?)
    }
}

#[cfg(test)]
#[cfg(feature = "live-db-test")]
mod tests {
    use crate::{
        api::{TargetQueryParams, ven::QueryParams},
        data_source::{
            Crud, VenObjectPrivacy,
            postgres::{ids_in_table, ven::PgVenStorage},
        },
        error::AppError,
    };
    use openleadr_wire::{
        target::Target,
        ven::{Ven, VenRequest},
    };
    use sqlx::PgPool;
    use std::str::FromStr;

    impl Default for QueryParams {
        fn default() -> Self {
            Self {
                ven_name: None,
                targets: TargetQueryParams(None),
                skip: 0,
                limit: 50,
            }
        }
    }

    fn ven_1() -> Ven {
        Ven {
            id: "ven-1".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: VenRequest {
                client_id: Some("ven-1-client-id".parse().unwrap()),
                targets: vec![
                    Target::from_str("group-1").unwrap(),
                    Target::from_str("private-value").unwrap(),
                ],
                ven_name: "ven-1-name".to_string(),
                attributes: vec![],
            },
        }
    }

    fn ven_2() -> Ven {
        Ven {
            id: "ven-2".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: VenRequest {
                client_id: Some("ven-2-client-id".parse().unwrap()),
                targets: vec!["group-2".parse().unwrap()],
                ven_name: "ven-2-name".to_string(),
                attributes: vec![],
            },
        }
    }

    #[sqlx::test(fixtures("vens", "resources", "resource_groups"))]
    async fn resource_group_targeting(db: PgPool) {
        let repo: PgVenStorage = db.into();
        let client_id = "ven-1-client-id".parse().unwrap();
        let targets = repo.targets_by_client_id(&client_id).await.unwrap();

        assert_eq!(targets.len(), 4);
        for target in [
            "group-1",
            "group-2",
            "somewhere-in-the-nowhere",
            "private-value",
        ] {
            assert!(targets.contains(&target.parse().unwrap()))
        }

        let client_id = "ven-2-client-id".parse().unwrap();
        let targets = repo.targets_by_client_id(&client_id).await.unwrap();

        assert_eq!(targets.len(), 3);
        for target in ["group-1", "group-2", "somewhere-in-the-nowhere"] {
            assert!(targets.contains(&target.parse().unwrap()))
        }

        let client_id = "ven-3-client-id".parse().unwrap();
        let targets = repo.targets_by_client_id(&client_id).await.unwrap();

        assert_eq!(targets.as_slice(), ["group-1".parse().unwrap()]);

        let client_id = "ven-has-no-targets-client-id".parse().unwrap();
        let targets = repo.targets_by_client_id(&client_id).await.unwrap();

        assert!(targets.is_empty());
    }

    #[sqlx::test(fixtures("vens", "resources", "resource_groups"))]
    async fn resource_group_visibility(db: PgPool) {
        let repo: PgVenStorage = db.into();
        let visible = async |client: &str, rg: &str| {
            repo.resource_group_visible_for_client(&client.parse().unwrap(), &rg.parse().unwrap())
                .await
                .unwrap()
        };

        // Group 1 contains groups 2 and 3, group 2 contains group 4.
        // ven-1 resources are in groups 2 and 3, ven-2 resources only in group 3.
        for rg in ["resource-group-1", "resource-group-2", "resource-group-3"] {
            assert!(visible("ven-1-client-id", rg).await, "ven-1 sees {rg}");
        }
        for rg in ["resource-group-4", "ouroboros"] {
            assert!(
                !visible("ven-1-client-id", rg).await,
                "ven-1 can't see {rg}"
            );
        }
        assert!(visible("ven-2-client-id", "resource-group-1").await);
        assert!(!visible("ven-2-client-id", "resource-group-2").await);
        assert!(!visible("ven-3-client-id", "resource-group-1").await);
        assert!(!visible("unknown-client-id", "resource-group-1").await);
    }

    mod get_all {
        use crate::data_source::postgres::ven::PgVenStorage;

        use super::*;

        #[sqlx::test(fixtures("users", "vens"))]
        async fn default_get_all(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let mut vens = repo.retrieve_all(&Default::default(), &None).await.unwrap();
            assert_eq!(vens.len(), 5);
            vens.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            assert_eq!(vens[0], ven_1());
            assert_eq!(vens[1], ven_2());
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn limit_get_all(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        limit: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 1);
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn skip_get_all(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 4);

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 5,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 0);
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn filter_target_get_all(db: PgPool) {
            let repo: PgVenStorage = db.into();

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 3);

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["not-existent".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 0);

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        ven_name: Some("ven-2-name".to_string()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 1);
            assert_eq!(vens, vec![ven_2()]);

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        ven_name: Some("ven-not-existent".to_string()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 0);
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn filter_client_id_get_all(db: PgPool) {
            let repo: PgVenStorage = db.into();

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        ..Default::default()
                    },
                    &Some("ven-1-client-id".parse().unwrap()),
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 1);
            assert_eq!(vens, vec![ven_1()]);

            let vens = repo
                .retrieve_all(
                    &QueryParams {
                        ..Default::default()
                    },
                    &Some("ven-not-existent-client-id".parse().unwrap()),
                )
                .await
                .unwrap();
            assert_eq!(vens.len(), 0);
        }
    }

    mod get {
        use super::*;

        #[sqlx::test(fixtures("users", "vens"))]
        async fn get_existing(db: PgPool) {
            let repo: PgVenStorage = db.into();

            let ven = repo
                .retrieve(&"ven-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(ven, ven_1());
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn get_not_existent(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let ven = repo
                .retrieve(&"ven-not-existent".parse().unwrap(), &None)
                .await;

            assert!(matches!(ven, Err(AppError::NotFound)));
        }
    }

    mod add {
        use super::*;
        use chrono::{Duration, Utc};

        #[sqlx::test]
        async fn add(db: PgPool) {
            let repo: PgVenStorage = db.into();

            let ven = repo.create(ven_1().content, &None).await.unwrap();
            assert!(ven.created_date_time < Utc::now() + Duration::minutes(10));
            assert!(ven.created_date_time > Utc::now() - Duration::minutes(10));
            assert!(ven.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(ven.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn add_existing_name(db: PgPool) {
            let repo: PgVenStorage = db.into();

            let ven = repo.create(ven_1().content, &None).await;
            assert!(matches!(ven, Err(AppError::Conflict(_, _))));
        }
    }

    mod modify {
        use super::*;
        use chrono::{DateTime, Duration, Utc};

        #[sqlx::test(fixtures("users", "vens"))]
        async fn updates_modify_time(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let ven = repo
                .update(&"ven-1".parse().unwrap(), ven_1().content, &None)
                .await
                .unwrap();

            assert_eq!(ven.content, ven_1().content);
            assert_eq!(
                ven.created_date_time,
                "2024-07-25 08:31:10.776000 +00:00"
                    .parse::<DateTime<Utc>>()
                    .unwrap()
            );
            assert!(ven.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(ven.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn update(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let mut updated = ven_2().content;
            updated.client_id = ven_1().content.client_id;
            updated.ven_name = "updated_name".parse().unwrap();

            let ven = repo
                .update(&"ven-1".parse().unwrap(), updated.clone(), &None)
                .await
                .unwrap();

            assert_eq!(ven.content, updated);
            let ven = repo
                .retrieve(&"ven-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(ven.content, updated);
        }
    }

    mod delete {
        use super::*;

        #[sqlx::test(fixtures("users", "vens"))]
        async fn delete_existing(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let deleted = repo.delete(&"ven-1".parse().unwrap(), &None).await.unwrap();
            assert_eq!(deleted.ven, ven_1());
            assert!(deleted.resources.is_empty());

            let ven = repo.retrieve(&"ven-1".parse().unwrap(), &None).await;
            assert!(matches!(ven, Err(AppError::NotFound)));

            let ven = repo
                .retrieve(&"ven-2".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(ven, ven_2());
        }

        #[sqlx::test(fixtures("users", "vens"))]
        async fn delete_not_existing(db: PgPool) {
            let repo: PgVenStorage = db.into();
            let ven = repo
                .delete(&"ven-not-existing".parse().unwrap(), &None)
                .await;
            assert!(matches!(ven, Err(AppError::NotFound)));
        }

        #[sqlx::test(fixtures("users", "vens", "resources", "resource_groups"))]
        async fn delete_cascades_to_resources(db: PgPool) {
            let repo: PgVenStorage = db.clone().into();
            let deleted = repo.delete(&"ven-1".parse().unwrap(), &None).await.unwrap();
            assert_eq!(deleted.ven, ven_1());

            let mut resource_ids: Vec<_> =
                deleted.resources.iter().map(|r| r.id.as_str()).collect();
            resource_ids.sort();
            assert_eq!(resource_ids, ["resource-1", "resource-3"]);
            assert!(deleted.resources.iter().all(|r| {
                r.content
                    .client_id
                    .as_ref()
                    .is_some_and(|id| id.as_str() == "ven-1-client-id")
            }));

            // The resources of other VENs are kept
            assert_eq!(
                ids_in_table(&db, "resource").await,
                ["resource-2", "resource-4", "resource-5"]
            );

            // The database cascades the deleted resources out of their resource groups
            let memberships: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM rg_child_ven_resource
                 WHERE rg_child_ven_resource_id IN ('resource-1', 'resource-3')",
            )
            .fetch_one(&db)
            .await
            .unwrap();
            assert_eq!(memberships, 0);
        }

        #[sqlx::test(fixtures("users", "vens", "resources"))]
        async fn delete_by_other_client_keeps_ven_and_resources(db: PgPool) {
            let repo: PgVenStorage = db.clone().into();
            let ven = repo
                .delete(
                    &"ven-1".parse().unwrap(),
                    &Some("ven-2-client-id".parse().unwrap()),
                )
                .await;
            assert!(matches!(ven, Err(AppError::NotFound)));

            assert!(
                ids_in_table(&db, "ven")
                    .await
                    .contains(&"ven-1".to_string())
            );
            assert_eq!(ids_in_table(&db, "resource").await.len(), 5);
        }
    }
}
