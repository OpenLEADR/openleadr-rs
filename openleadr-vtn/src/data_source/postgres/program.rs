use crate::{
    api::program::QueryParams,
    data_source::{
        Crud, DeletedProgram, ProgramCrud,
        postgres::{
            event::delete_events_by_program_id, get_ven_targets, hide_targets, intersection,
            report::delete_reports_by_program_id, subscription::delete_subscriptions_by_program_id,
            to_json_value,
        },
    },
    error::AppError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId, Program,
    program::{ProgramId, ProgramRequest},
    target::Target,
};
use sqlx::PgPool;
use tracing::error;

impl ProgramCrud for PgProgramStorage {}

pub(crate) struct PgProgramStorage {
    db: PgPool,
}

impl From<PgPool> for PgProgramStorage {
    fn from(db: PgPool) -> Self {
        Self { db }
    }
}

#[derive(Debug)]
struct PostgresProgram {
    id: String,
    created_date_time: DateTime<Utc>,
    modification_date_time: DateTime<Utc>,
    program_name: String,
    interval_period: Option<serde_json::Value>,
    program_descriptions: Option<serde_json::Value>,
    event_payload_descriptors: Option<serde_json::Value>,
    report_payload_descriptors: Option<serde_json::Value>,
    attributes: Option<serde_json::Value>,
    targets: Vec<Target>,
    nested_targets: Option<serde_json::Value>,
}

impl TryFrom<PostgresProgram> for Program {
    type Error = AppError;

    #[tracing::instrument(name = "TryFrom<PostgresProgram> for Program")]
    fn try_from(value: PostgresProgram) -> Result<Self, Self::Error> {
        let interval_period = match value.interval_period {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `IntervalPeriod`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };
        let program_descriptions = match value.program_descriptions {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<ProgramDescription>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };
        let event_payload_descriptors = match value.event_payload_descriptors {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<EventPayloadDescriptor>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };
        let report_payload_descriptors = match value.report_payload_descriptors {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<ReportPayloadDescriptor>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        let attributes = match value.attributes {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<ValuesMap>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        let nested_targets = match value.nested_targets {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<Vec<Target>>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        Ok(Self {
            id: value.id.parse()?,
            created_date_time: value.created_date_time,
            modification_date_time: value.modification_date_time,
            content: ProgramRequest {
                program_name: value.program_name,
                interval_period,
                program_descriptions,
                event_payload_descriptors,
                report_payload_descriptors,
                attributes,
                targets: value.targets,
                nested_targets,
            },
        })
    }
}

#[async_trait]
impl Crud for PgProgramStorage {
    type Type = Program;
    type Id = ProgramId;
    type NewType = ProgramRequest;
    type Error = AppError;
    type Filter = QueryParams;
    type PermissionFilter = Option<ClientId>;
    type DeleteType = DeletedProgram;

    async fn create(
        &self,
        new: Self::NewType,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let program: Program = sqlx::query_as!(
            PostgresProgram,
            r#"
            INSERT INTO program (
                id,
                created_date_time,
                modification_date_time,
                program_name,
                interval_period,
                program_descriptions,
                event_payload_descriptors,
                report_payload_descriptors,
                targets,
                attributes,
                nested_targets)
            VALUES (
                gen_random_uuid (),
                now(),
                now(),
                $1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING id,
                created_date_time,
                modification_date_time,
                program_name,
                interval_period,
                program_descriptions,
                event_payload_descriptors,
                report_payload_descriptors,
                targets AS "targets:Vec<Target>",
                attributes,
                nested_targets
            "#,
            new.program_name,
            to_json_value(new.interval_period)?,
            to_json_value(new.program_descriptions)?,
            to_json_value(new.event_payload_descriptors)?,
            to_json_value(new.report_payload_descriptors)?,
            new.targets.as_slice() as &[Target],
            to_json_value(new.attributes)?,
            to_json_value(new.nested_targets)?
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        Ok(program)
    }

    /// The `client_id` is set if the request has [`ReadTargets`](Scope::ReadTargets) scope (VEN clients).
    /// The `client_id` is not set if the request has [`ReadAll`](Scope::ReadAll) scope (BL clients).
    async fn retrieve(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        match client_id {
            None => self.retrieve_without_client_id(id).await,
            Some(client_id) => self.retrieve_with_client_id(id, client_id).await,
        }
    }

    /// The `client_id` is set if the request has [`ReadTargets`](Scope::ReadTargets) scope (VEN clients).
    /// The `client_id` is not set if the request has [`ReadAll`](Scope::ReadAll) scope (BL clients).
    async fn retrieve_all(
        &self,
        filter: &Self::Filter,
        client_id: &Self::PermissionFilter,
    ) -> Result<Vec<Self::Type>, Self::Error> {
        match client_id {
            None => self.retrieve_all_without_client_id(filter).await,
            Some(client_id) => self.retrieve_all_with_client_id(filter, client_id).await,
        }
    }

    async fn update(
        &self,
        id: &Self::Id,
        new: Self::NewType,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let program: Program = sqlx::query_as!(
            PostgresProgram,
            r#"
            UPDATE program p
            SET modification_date_time = now(),
                program_name = $2,
                interval_period = $3,
                program_descriptions = $4,
                event_payload_descriptors = $5,
                report_payload_descriptors = $6,
                targets = $7,
                attributes = $8,
                nested_targets = $9
            WHERE id = $1
            RETURNING p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets as "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            "#,
            id.as_str(),
            new.program_name,
            to_json_value(new.interval_period)?,
            to_json_value(new.program_descriptions)?,
            to_json_value(new.event_payload_descriptors)?,
            to_json_value(new.report_payload_descriptors)?,
            new.targets.as_slice() as _,
            to_json_value(new.attributes)?,
            to_json_value(new.nested_targets)?
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        Ok(program)
    }

    async fn delete(
        &self,
        id: &Self::Id,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error> {
        let mut tx = self.db.begin().await?;

        let reports = delete_reports_by_program_id(&mut tx, id).await?;
        let events = delete_events_by_program_id(&mut tx, id).await?;
        let subscriptions = delete_subscriptions_by_program_id(&mut tx, id).await?;

        let program = sqlx::query_as!(
            PostgresProgram,
            r#"
            DELETE FROM program p
                   WHERE id = $1
            RETURNING p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets as  "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            "#,
            id.as_str(),
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;

        Ok(DeletedProgram {
            program,
            events,
            reports,
            subscriptions,
        })
    }
}

impl PgProgramStorage {
    /// The `client_id` functions as a permission filter here.
    /// It is provided if the request has [`ReadTargets`](Scope::ReadTargets) scope, which
    /// is the case for VEN clients (aka. customer logic).
    /// BL clients have a [`ReadAll`](Scope::ReadAll) scope, and therefore the API layer will
    /// call the [`retrieve_all_without_client_id`](PgProgramStorage::retrieve_all_without_client_id) function.
    async fn retrieve_all_with_client_id(
        &self,
        filter: &QueryParams,
        client_id: &ClientId,
    ) -> Result<Vec<Program>, AppError> {
        let ven_targets = get_ven_targets(self.db.clone(), client_id).await?;

        let filter_targets = intersection(&ven_targets, filter.targets.as_deref());
        if filter_targets.is_empty() != filter.targets.as_deref().is_empty() {
            return Ok(vec![]);
        }

        sqlx::query_as!(
            PostgresProgram,
            r#"
            SELECT p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets AS "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            FROM program p
            WHERE
              -- according to the spec, we MUST only test query params
              -- against the program that the VEN object (and its resources) have as targets.
              -- Therefore, $1 is the intersection of the VEN targets and the filter targets.
              -- The filter also matches if any of the nested target lists contains at least one target of $1.
              (
                  array_length($1::text[], 1) IS NULL
                  OR p.targets && $1
                  OR EXISTS (
                      SELECT 1
                      FROM jsonb_array_elements(p.nested_targets) AS g(target_list)
                      WHERE ARRAY(SELECT jsonb_array_elements_text(g.target_list)) && $1
                  )
              )
              AND (
                  -- IF the ven targets have at least one target in common with the program
                    p.targets && $2
                        -- or IF one of the (non-empty) nested target lists is a subset of the ven targets
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(p.nested_targets) AS g(target_list)
                            WHERE jsonb_array_length(g.target_list) > 0
                              AND ARRAY(SELECT jsonb_array_elements_text(g.target_list)) <@ $2
                        )
                        -- or IF both the program targets and nested targets are empty
                        OR (
                            array_length(p.targets, 1) IS NULL
                            AND COALESCE(jsonb_array_length(p.nested_targets), 0) = 0
                        )
                  )
              AND ($5::text IS NULL OR p.program_name = $5)
            ORDER BY p.created_date_time DESC, p.id
            OFFSET $3 LIMIT $4
            "#,
            filter_targets as _,
            ven_targets as _,
            filter.skip,
            filter.limit,
            filter.program_name,
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(|p| {
            let mut program = Program::try_from(p)?;
            hide_targets(
                &mut program.content.targets,
                &mut program.content.nested_targets,
                &ven_targets,
            );
            Ok(program)
        })
        .collect()
    }

    /// The `client_id` functions as a permission filter here.
    /// It is provided if the request has [`ReadTargets`](Scope::ReadTargets) scope, which
    /// is the case for VEN clients (aka. customer logic).
    /// BL clients have a [`ReadAll`](Scope::ReadAll) scope, and therefore the API layer will
    /// call the [`retrieve_without_client_id`](PgProgramStorage::retrieve_without_client_id) function.
    async fn retrieve_with_client_id(
        &self,
        id: &ProgramId,
        client_id: &ClientId,
    ) -> Result<Program, AppError> {
        let ven_targets = get_ven_targets(self.db.clone(), client_id).await?;

        let pg_program = sqlx::query_as!(
            PostgresProgram,
            r#"
            SELECT p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets AS "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            FROM program p
            WHERE p.id = $1
              AND (
              -- IF the ven targets have at least one target in common with the program
                p.targets && $2
                    -- or IF one of the (non-empty) nested target lists is a subset of the ven targets
                    OR EXISTS (
                        SELECT 1
                        FROM jsonb_array_elements(p.nested_targets) AS g(target_list)
                        WHERE jsonb_array_length(g.target_list) > 0
                          AND ARRAY(SELECT jsonb_array_elements_text(g.target_list)) <@ $2
                    )
                    -- or IF both the event targets and nested targets are empty
                    OR (
                        array_length(p.targets, 1) IS NULL
                        AND COALESCE(jsonb_array_length(p.nested_targets), 0) = 0
                    )
                  )
            "#,
            id.as_str(),
            ven_targets as _,
        )
        .fetch_one(&self.db)
        .await?;

        let mut program = Program::try_from(pg_program)?;
        hide_targets(
            &mut program.content.targets,
            &mut program.content.nested_targets,
            &ven_targets,
        );
        Ok(program)
    }

    async fn retrieve_all_without_client_id(
        &self,
        filter: &QueryParams,
    ) -> Result<Vec<Program>, AppError> {
        sqlx::query_as!(
            PostgresProgram,
            r#"
            SELECT p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets AS "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            FROM program p
            WHERE
              -- IF filter targets are empty, do not filter.
              -- IF filter targets are not empty, filter only if they are in the program targets,
              -- or if any of the nested target lists contains at least one of the filter targets.
              (
                  array_length($1::text[], 1) IS NULL
                  OR p.targets && $1
                  OR EXISTS (
                      SELECT 1
                      FROM jsonb_array_elements(p.nested_targets) AS g(target_list)
                      WHERE ARRAY(SELECT jsonb_array_elements_text(g.target_list)) && $1
                  )
              )
              AND ($4::text IS NULL OR p.program_name = $4)
            ORDER BY p.created_date_time DESC, p.id
            OFFSET $2 LIMIT $3
            "#,
            filter.targets.as_deref() as _,
            filter.skip,
            filter.limit,
            filter.program_name,
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect::<Result<_, _>>()
    }

    async fn retrieve_without_client_id(&self, id: &ProgramId) -> Result<Program, AppError> {
        sqlx::query_as!(
            PostgresProgram,
            r#"
            SELECT p.id,
                   p.created_date_time,
                   p.modification_date_time,
                   p.program_name,
                   p.interval_period,
                   p.program_descriptions,
                   p.event_payload_descriptors,
                   p.report_payload_descriptors,
                   p.targets AS "targets:Vec<Target>",
                   p.attributes,
                   p.nested_targets
            FROM program p
            WHERE p.id = $1
            "#,
            id.as_str(),
        )
        .fetch_one(&self.db)
        .await?
        .try_into()
    }
}

#[cfg(test)]
#[cfg(feature = "live-db-test")]
mod tests {
    use crate::{
        api::{TargetQueryParams, program::QueryParams},
        data_source::{
            Crud,
            postgres::{ids_in_table, program::PgProgramStorage},
        },
        error::AppError,
    };
    use openleadr_wire::{
        ClientId, Program,
        event::{EventPayloadDescriptor, EventType},
        interval::IntervalPeriod,
        program::{ProgramDescription, ProgramRequest},
        target::Target,
    };
    use sqlx::PgPool;
    use std::str::FromStr;

    impl Default for QueryParams {
        fn default() -> Self {
            Self {
                program_name: None,
                targets: TargetQueryParams(None),
                skip: 0,
                limit: 50,
            }
        }
    }

    fn program_1() -> Program {
        Program {
            id: "program-1".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: ProgramRequest {
                program_name: "program-1".to_string(),
                interval_period: Some(IntervalPeriod::new(
                    "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
                )),
                program_descriptions: Some(vec![ProgramDescription {
                    url: "https://program-description-1.com".to_string(),
                }]),
                event_payload_descriptors: Some(vec![EventPayloadDescriptor::new(
                    EventType::ExportPrice,
                )]),
                report_payload_descriptors: None,
                attributes: None,
                targets: vec![
                    Target::from_str("group-1").unwrap(),
                    Target::from_str("private-value").unwrap(),
                ],
                nested_targets: nested_targets(&[&["group-1", "private-value"], &["region-1"]]),
            },
        }
    }

    fn program_2() -> Program {
        Program {
            id: "program-2".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: ProgramRequest {
                program_name: "program-2".to_string(),
                interval_period: None,
                program_descriptions: None,
                event_payload_descriptors: None,
                report_payload_descriptors: None,
                attributes: None,
                targets: vec![
                    Target::from_str("group-1").unwrap(),
                    Target::from_str("group-2").unwrap(),
                ],
                nested_targets: nested_targets(&[&["group-1"], &["group-2", "region-1"]]),
            },
        }
    }

    fn program_3() -> Program {
        Program {
            id: "program-3".parse().unwrap(),
            content: ProgramRequest {
                program_name: "program-3".to_string(),
                targets: vec![],
                nested_targets: None,
                ..program_2().content
            },
            ..program_2()
        }
    }

    pub fn without_targets<'a>(
        program: Program,
        targets: impl IntoIterator<Item = &'a str>,
    ) -> Program {
        let targets: Vec<Target> = targets.into_iter().map(|t| t.parse().unwrap()).collect();
        Program {
            content: ProgramRequest {
                targets: program
                    .content
                    .targets
                    .into_iter()
                    .filter(|t| !targets.contains(t))
                    .collect(),
                ..program.content
            },
            ..program
        }
    }

    fn nested_targets(lists: &[&[&str]]) -> Option<Vec<Vec<Target>>> {
        Some(
            lists
                .iter()
                .map(|list| list.iter().map(|t| t.parse().unwrap()).collect())
                .collect(),
        )
    }

    /// Replaces the nested targets with the given (expected) target lists.
    fn with_nested_targets(program: Program, lists: &[&[&str]]) -> Program {
        Program {
            content: ProgramRequest {
                nested_targets: nested_targets(lists),
                ..program.content
            },
            ..program
        }
    }

    /// program-1 as seen by ven-1 (targets "group-1" and "private-value"): "region-1" list hidden
    fn program_1_for_ven_1() -> Program {
        with_nested_targets(program_1(), &[&["group-1", "private-value"]])
    }

    /// program-2 as seen by ven-1 (targets "group-1" and "private-value")
    fn program_2_for_ven_1() -> Program {
        with_nested_targets(without_targets(program_2(), ["group-2"]), &[&["group-1"]])
    }

    /// program-2 as seen by ven-2 (target "group-2"): all nested target lists hidden
    fn program_2_for_ven_2() -> Program {
        let mut program = without_targets(program_2(), ["group-1"]);
        program.content.nested_targets = None;
        program
    }

    mod get_all {
        use super::*;
        use openleadr_wire::ClientId;

        #[sqlx::test(fixtures("programs"))]
        async fn default_get_all(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let mut programs = repo.retrieve_all(&Default::default(), &None).await.unwrap();
            assert_eq!(programs.len(), 3);
            programs.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            assert_eq!(programs, vec![program_1(), program_2(), program_3()]);
        }

        #[sqlx::test(fixtures("nested_targets"))]
        // A single target of a nested target list is enough to match the filter,
        // but VEN clients still only get the programs they have access to.
        async fn filter_nested_targets(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let cases: [(Option<&str>, &str, &[&str]); 6] = [
                (None, "region-1", &["program-nested-1", "program-nested-2"]),
                (None, "region-2", &["program-nested-2", "program-nested-3"]),
                (None, "does-not-exist", &[]),
                (
                    Some("ven-nested-1-client-id"),
                    "region-1",
                    &["program-nested-1", "program-nested-2"],
                ),
                // not granted to this VEN
                (Some("ven-nested-1-client-id"), "region-2", &[]),
                // no access to program-nested-1 and program-nested-2, though they contain the target
                (
                    Some("ven-nested-4-client-id"),
                    "group-1",
                    &["program-nested-3"],
                ),
            ];

            for (client_id, target, expected) in cases {
                let filter = QueryParams {
                    targets: TargetQueryParams(Some(vec![target.parse().unwrap()])),
                    ..Default::default()
                };
                let client_id: Option<ClientId> = client_id.map(|id| id.parse().unwrap());
                let programs = repo.retrieve_all(&filter, &client_id).await.unwrap();
                let mut ids: Vec<_> = programs.iter().map(|p| p.id.as_str()).collect();
                ids.sort();
                assert_eq!(ids, expected, "filter {target} for {client_id:?}");
            }
        }

        #[sqlx::test(fixtures("nested_targets"))]
        // Listing programs must return exactly those programs a VEN can also retrieve by id.
        async fn nested_targets_visibility(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let cases: [(&str, &[&str]); 5] = [
                (
                    "ven-nested-1-client-id",
                    &[
                        "program-nested-1",
                        "program-nested-2",
                        "program-nested-3",
                        "program-nested-4",
                    ],
                ),
                (
                    "ven-nested-2-client-id",
                    &["program-nested-3", "program-nested-4"],
                ),
                (
                    "ven-nested-3-client-id",
                    &["program-nested-2", "program-nested-3", "program-nested-4"],
                ),
                (
                    "ven-nested-4-client-id",
                    &["program-nested-3", "program-nested-4"],
                ),
                ("does-not-exist", &["program-nested-4"]),
            ];

            for (client_id, expected) in cases {
                let client_id: Option<ClientId> = Some(client_id.parse().unwrap());
                let programs = repo
                    .retrieve_all(&QueryParams::default(), &client_id)
                    .await
                    .unwrap();
                let mut ids: Vec<_> = programs.iter().map(|p| p.id.as_str()).collect();
                ids.sort();
                assert_eq!(ids, expected, "programs listed for {client_id:?}");

                for id in [
                    "program-nested-1",
                    "program-nested-2",
                    "program-nested-3",
                    "program-nested-4",
                ] {
                    let by_id = repo.retrieve(&id.parse().unwrap(), &client_id).await.ok();
                    let listed = programs.iter().find(|p| p.id.as_str() == id);
                    assert_eq!(by_id.as_ref(), listed, "{id} for {client_id:?}");
                }
            }
        }

        #[sqlx::test(fixtures("programs"))]
        async fn limit_get_all(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        limit: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 1);
        }

        #[sqlx::test(fixtures("programs"))]
        async fn skip_get_all(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 3,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);
        }

        #[sqlx::test(fixtures("programs"))]
        // As this test does not use a client_id, it is mimicking the functionality
        // when a BL client does the request.
        async fn filter_target_get_all_bl_client(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["not-existent".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);
        }

        #[sqlx::test(fixtures("programs"))]
        async fn filter_program_name_get_all(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        program_name: Some("program-2".to_string()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs, vec![program_2()]);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        program_name: Some("not-existent".to_string()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);
        }

        #[sqlx::test(fixtures("programs", "vens"))]
        async fn filter_program_name_get_all_ven_client(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        program_name: Some("program-2".to_string()),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs, vec![program_2_for_ven_1()]);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        program_name: Some("not-existent".to_string()),
                        ..Default::default()
                    },
                    &Some(ven_1),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);
        }

        #[sqlx::test(fixtures("programs"))]
        async fn filter_multiple_target_values(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "group-1".parse().unwrap(),
                            "group-2".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "group-1".parse().unwrap(),
                            "group-not-existent".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-2".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 1);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);
        }

        #[sqlx::test(fixtures("programs", "vens"))]
        // As this test does use a client_id, it is mimicking the functionality
        // when a VEN client does the request.
        async fn filter_target_get_all_ven_client(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            // Has access to targets "group-2"
            let ven_2: ClientId = "ven-2-client-id".parse().unwrap();

            // ven_1 has access to targets "group-1" and "private-value"
            // which should allow access to program-1 and program-2, and program-3
            let programs = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(programs.len(), 3);
            assert_eq!(
                programs,
                vec![program_1_for_ven_1(), program_2_for_ven_1(), program_3()]
            );

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);
            assert_eq!(programs, vec![program_1_for_ven_1(), program_2_for_ven_1()]);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "group-1".parse().unwrap(),
                            "private-value".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);
            assert_eq!(programs, vec![program_1_for_ven_1(), program_2_for_ven_1()]);

            // filtering on "group-2" should not have any effect on the result
            // compared to no filtering as ven_1 does not have access to "group-2"
            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-2".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);

            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "group-1".parse().unwrap(),
                            "group-2".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);

            // ven_2 has access to target "group-2" which matches program-2.
            // Therefore, it should allow access to program-2 and program-3.
            let programs = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_2.clone()))
                .await
                .unwrap();
            assert_eq!(programs.len(), 2);
            assert_eq!(programs, vec![program_2_for_ven_2(), program_3()]);

            // filtering on "group-1" should not have any effect on the result
            // compared to no filtering as ven_2 does not have access to "group-1"
            let programs = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_2.clone()),
                )
                .await
                .unwrap();
            assert_eq!(programs.len(), 0);
        }
    }

    #[sqlx::test(fixtures("programs", "vens"))]
    // Check that a client_id that can't be found returns all and only programs that don't have targets.
    async fn filter_target_get_all_ven_not_found(db: PgPool) {
        let repo: PgProgramStorage = db.into();

        let ven: ClientId = "does-not-exist".parse().unwrap();
        let programs = repo
            .retrieve_all(&QueryParams::default(), &Some(ven.clone()))
            .await
            .unwrap();
        assert_eq!(programs.len(), 1);
        assert_eq!(programs, vec![program_3()]);
    }

    #[sqlx::test(fixtures("programs", "vens"))]
    // Check that a client_id that matches a VEN without targets returns all and only programs that don't have targets.
    async fn filter_target_get_all_ven_without_targets(db: PgPool) {
        let repo: PgProgramStorage = db.into();

        let ven: ClientId = "ven-has-no-targets-client-id".parse().unwrap();
        let programs = repo
            .retrieve_all(&QueryParams::default(), &Some(ven.clone()))
            .await
            .unwrap();
        assert_eq!(programs.len(), 1);
        assert_eq!(programs, vec![program_3()]);
    }

    mod get {
        use super::*;

        #[sqlx::test(fixtures("programs"))]
        async fn get_existing(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let program = repo
                .retrieve(&"program-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(program, program_1());
        }

        #[sqlx::test(fixtures("programs"))]
        async fn get_not_existent(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let program = repo
                .retrieve(&"program-not-existent".parse().unwrap(), &None)
                .await;

            assert!(matches!(program, Err(AppError::NotFound)));
        }

        #[sqlx::test(fixtures("programs", "vens"))]
        async fn get_as_ven_client(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            // Has access to targets "group-2"
            let ven_2: ClientId = "ven-2-client-id".parse().unwrap();

            // ven_1 has access to target "group-2" and should therefore be able to
            // access program-2 and program-3.
            let err = repo
                .retrieve(&"program-1".parse().unwrap(), &Some(ven_2.clone()))
                .await;
            assert!(matches!(err, Err(AppError::NotFound)));
            let program = repo
                .retrieve(&"program-2".parse().unwrap(), &Some(ven_2.clone()))
                .await
                .unwrap();
            assert_eq!(program, program_2_for_ven_2());
            let program = repo
                .retrieve(&"program-3".parse().unwrap(), &Some(ven_2.clone()))
                .await
                .unwrap();
            assert_eq!(program, program_3());
        }

        #[sqlx::test(fixtures("programs", "vens"))]
        async fn get_as_ven_without_targets(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            // Has access to no targets
            let ven: ClientId = "ven-has-no-targets-client-id".parse().unwrap();

            // ven has no access to any targets and therefore should be able to access program-3 only
            let err = repo
                .retrieve(&"program-2".parse().unwrap(), &Some(ven.clone()))
                .await;
            assert!(matches!(err, Err(AppError::NotFound)));
            let event = repo
                .retrieve(&"program-3".parse().unwrap(), &Some(ven.clone()))
                .await
                .unwrap();
            assert_eq!(event, program_3());
        }

        #[sqlx::test(fixtures("programs", "vens"))]
        async fn get_as_ven_not_found(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let ven: ClientId = "ven-does-not-exist".parse().unwrap();

            // VEN object does not exist and therefore should be able to access program-3 only
            let err = repo
                .retrieve(&"program-2".parse().unwrap(), &Some(ven.clone()))
                .await;
            assert!(matches!(err, Err(AppError::NotFound)));
            let event = repo
                .retrieve(&"program-3".parse().unwrap(), &Some(ven.clone()))
                .await
                .unwrap();
            assert_eq!(event, program_3());
        }
    }

    mod add {
        use super::*;
        use chrono::{Duration, Utc};

        #[sqlx::test]
        async fn add(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let program = repo.create(program_1().content, &None).await.unwrap();
            assert!(program.created_date_time < Utc::now() + Duration::minutes(10));
            assert!(program.created_date_time > Utc::now() - Duration::minutes(10));
            assert!(program.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(program.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("programs"))]
        async fn add_existing_name(db: PgPool) {
            let repo: PgProgramStorage = db.into();

            let program = repo.create(program_1().content, &None).await;
            assert!(matches!(program, Err(AppError::Conflict(_, _))));
        }
    }

    mod modify {
        use super::*;
        use chrono::{DateTime, Duration, Utc};

        #[sqlx::test(fixtures("programs"))]
        async fn updates_modify_time(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let program = repo
                .update(&"program-1".parse().unwrap(), program_1().content, &None)
                .await
                .unwrap();

            assert_eq!(program.content, program_1().content);
            assert_eq!(
                program.created_date_time,
                "2024-07-25 08:31:10.776000 +00:00"
                    .parse::<DateTime<Utc>>()
                    .unwrap()
            );
            assert!(program.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(program.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("programs"))]
        async fn update(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let mut updated = program_2().content;
            updated.program_name = "updated_name".parse().unwrap();

            let program = repo
                .update(&"program-1".parse().unwrap(), updated.clone(), &None)
                .await
                .unwrap();

            assert_eq!(program.content, updated);
            let program = repo
                .retrieve(&"program-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(program.content, updated);
        }
    }

    mod delete {
        use super::*;

        #[sqlx::test(fixtures("programs"))]
        async fn delete_existing(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let deleted = repo
                .delete(&"program-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(deleted.program, program_1());
            assert!(deleted.events.is_empty());
            assert!(deleted.reports.is_empty());

            let program = repo.retrieve(&"program-1".parse().unwrap(), &None).await;
            assert!(matches!(program, Err(AppError::NotFound)));

            let program = repo
                .retrieve(&"program-2".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(program, program_2());
        }

        #[sqlx::test(fixtures("programs"))]
        async fn delete_not_existing(db: PgPool) {
            let repo: PgProgramStorage = db.into();
            let program = repo
                .delete(&"program-not-existing".parse().unwrap(), &None)
                .await;
            assert!(matches!(program, Err(AppError::NotFound)));
        }

        #[sqlx::test(fixtures("programs", "events", "reports"))]
        async fn delete_cascades_to_events_and_reports(db: PgPool) {
            let repo: PgProgramStorage = db.clone().into();
            let deleted = repo
                .delete(&"program-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(deleted.program, program_1());

            let event_ids: Vec<_> = deleted.events.iter().map(|e| e.id.as_str()).collect();
            assert_eq!(event_ids, ["event-1"]);
            let report_ids: Vec<_> = deleted.reports.iter().map(|r| r.id.as_str()).collect();
            assert_eq!(report_ids, ["report-1"]);

            // The children of other programs are kept
            assert_eq!(
                ids_in_table(&db, "event").await,
                ["event-2", "event-3", "event-4", "event-5"]
            );
            assert_eq!(ids_in_table(&db, "report").await, ["report-2"]);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn delete_cascades_to_all_events_of_program(db: PgPool) {
            let repo: PgProgramStorage = db.clone().into();
            let deleted = repo
                .delete(&"program-3".parse().unwrap(), &None)
                .await
                .unwrap();

            let mut event_ids: Vec<_> = deleted.events.iter().map(|e| e.id.as_str()).collect();
            event_ids.sort();
            assert_eq!(event_ids, ["event-3", "event-4", "event-5"]);
            assert!(deleted.reports.is_empty());

            assert_eq!(ids_in_table(&db, "event").await, ["event-1", "event-2"]);
        }

        #[sqlx::test(fixtures("programs", "events", "reports"))]
        async fn delete_not_existing_keeps_children(db: PgPool) {
            let repo: PgProgramStorage = db.clone().into();
            let program = repo
                .delete(&"program-not-existing".parse().unwrap(), &None)
                .await;
            assert!(matches!(program, Err(AppError::NotFound)));

            assert_eq!(ids_in_table(&db, "event").await.len(), 5);
            assert_eq!(ids_in_table(&db, "report").await.len(), 2);
        }
    }
}
