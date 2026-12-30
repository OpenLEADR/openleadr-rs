use crate::{
    api::event::QueryParams,
    data_source::{
        Crud, DeletedEvent, EventCrud,
        postgres::{
            get_ven_targets, hide_targets, intersection, report::delete_reports_by_event_id,
            to_json_value,
        },
    },
    error::AppError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId, Event,
    event::{EventId, EventRequest, Priority},
    program::ProgramId,
    target::Target,
};
use sqlx::{PgConnection, PgPool, error::BoxDynError};
use std::str::FromStr;
use tracing::error;

impl EventCrud for PgEventStorage {}

pub(crate) struct PgEventStorage {
    db: PgPool,
}

impl From<PgPool> for PgEventStorage {
    fn from(db: PgPool) -> Self {
        Self { db }
    }
}

#[derive(Debug)]
struct PostgresEvent {
    id: String,
    created_date_time: DateTime<Utc>,
    modification_date_time: DateTime<Utc>,
    program_id: String,
    event_name: Option<String>,
    duration: Option<String>,
    priority: Priority,
    targets: Vec<Target>,
    report_descriptors: Option<serde_json::Value>,
    payload_descriptors: Option<serde_json::Value>,
    interval_period: Option<serde_json::Value>,
    intervals: serde_json::Value,
    nested_targets: Option<serde_json::Value>,
    attributes: Option<serde_json::Value>,
}

impl TryFrom<PostgresEvent> for Event {
    type Error = AppError;

    #[tracing::instrument(name = "TryFrom<PostgresEvent> for Event")]
    fn try_from(value: PostgresEvent) -> Result<Self, Self::Error> {
        let report_descriptors = match value.report_descriptors {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<ReportDescriptor>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };

        let payload_descriptors = match value.payload_descriptors {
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

        Ok(Self {
            id: EventId::from_str(&value.id)?,
            created_date_time: value.created_date_time,
            modification_date_time: value.modification_date_time,
            content: EventRequest {
                program_id: value.program_id.parse()?,
                event_name: value.event_name,
                duration: value
                    .duration
                    .map(|d| FromStr::from_str(&d))
                    .transpose()
                    .map_err(|err| {
                        AppError::Sql(sqlx::Error::Decode(BoxDynError::from(format!(
                            "Failed to decode ISO8601 formatted duration stored in DB: {err:?}"
                        ))))
                    })?,
                priority: value.priority,
                targets: value.targets,
                report_descriptors,
                payload_descriptors,
                interval_period,
                intervals: serde_json::from_value(value.intervals)
                    .map_err(AppError::SerdeJsonInternalServerError)?,
                nested_targets,
                attributes,
            },
        })
    }
}

#[async_trait]
impl Crud for PgEventStorage {
    type Type = Event;
    type Id = EventId;
    type NewType = EventRequest;
    type Error = AppError;
    type Filter = QueryParams;
    type PermissionFilter = Option<ClientId>;
    type DeleteType = DeletedEvent;

    async fn create(
        &self,
        new: Self::NewType,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        Ok(sqlx::query_as!(
            PostgresEvent,
            r#"
            INSERT INTO event (
                id,
                created_date_time,
                modification_date_time,
                program_id,
                event_name,
                priority,
                targets,
                report_descriptors,
                payload_descriptors,
                interval_period,
                intervals,
                duration,
                nested_targets,
                attributes)
            VALUES (
                gen_random_uuid(),
                now(),
                now(),
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            RETURNING id,
                created_date_time,
                modification_date_time,
                program_id,
                event_name,
                priority,
                targets AS "targets:Vec<Target>",
                report_descriptors,
                payload_descriptors,
                interval_period,
                intervals,
                duration,
                nested_targets,
                attributes
            "#,
            new.program_id.as_str(),
            new.event_name,
            Into::<Option<i64>>::into(new.priority),
            new.targets.as_slice() as &[Target],
            to_json_value(new.report_descriptors)?,
            to_json_value(new.payload_descriptors)?,
            to_json_value(new.interval_period)?,
            serde_json::to_value(&new.intervals).map_err(AppError::SerdeJsonBadRequest)?,
            new.duration.map(|d| d.to_string()),
            to_json_value(new.nested_targets)?,
            to_json_value(new.attributes)?,
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?)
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
        Ok(sqlx::query_as!(
            PostgresEvent,
            r#"
            UPDATE event
            SET modification_date_time = now(),
                program_id = $2,
                event_name = $3,
                priority = $4,
                targets = $5,
                report_descriptors = $6,
                payload_descriptors = $7,
                interval_period = $8,
                intervals = $9,
                duration = $10,
                nested_targets = $11,
                attributes = $12
            WHERE id = $1
            RETURNING
                id,
                created_date_time,
                modification_date_time,
                program_id,
                event_name,
                priority,
                targets as "targets:Vec<Target>",
                report_descriptors,
                payload_descriptors,
                interval_period,
                intervals,
                duration,
                nested_targets,
                attributes
            "#,
            id.as_str(),
            new.program_id.as_str(),
            new.event_name,
            Into::<Option<i64>>::into(new.priority),
            new.targets.as_slice() as &[Target],
            to_json_value(new.report_descriptors)?,
            to_json_value(new.payload_descriptors)?,
            to_json_value(new.interval_period)?,
            serde_json::to_value(&new.intervals).map_err(AppError::SerdeJsonBadRequest)?,
            new.duration.map(|d| d.to_string()),
            to_json_value(new.nested_targets)?,
            to_json_value(new.attributes)?
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?)
    }

    async fn delete(
        &self,
        id: &Self::Id,
        _client_id: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error> {
        let mut tx = self.db.begin().await?;

        let reports = delete_reports_by_event_id(&mut tx, id).await?;

        let event = sqlx::query_as!(
            PostgresEvent,
            r#"
            DELETE
            FROM event
            WHERE id = $1
            RETURNING
                id,
                created_date_time,
                modification_date_time,
                program_id,
                event_name,
                priority,
                targets as "targets:Vec<Target>",
                report_descriptors,
                payload_descriptors,
                interval_period,
                intervals,
                duration,
                nested_targets,
                attributes
            "#,
            id.as_str()
        )
        .fetch_one(&mut *tx)
        .await?
        .try_into()?;

        tx.commit().await?;

        Ok(DeletedEvent { event, reports })
    }
}

pub(super) async fn delete_events_by_program_id(
    conn: &mut PgConnection,
    program_id: &ProgramId,
) -> Result<Vec<Event>, AppError> {
    sqlx::query_as!(
        PostgresEvent,
        r#"
        DELETE
        FROM event
        WHERE program_id = $1
        RETURNING
            id,
            created_date_time,
            modification_date_time,
            program_id,
            event_name,
            priority,
            targets as "targets:Vec<Target>",
            report_descriptors,
            payload_descriptors,
            interval_period,
            intervals,
            duration,
            nested_targets,
            attributes
        "#,
        program_id.as_str()
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(TryInto::try_into)
    .collect()
}

impl PgEventStorage {
    /// The `client_id` functions as a permission filter here.
    /// It is provided if the request has [`ReadTargets`](Scope::ReadTargets) scope, which
    /// is the case for VEN clients (aka. customer logic).
    /// BL clients have a [`ReadAll`](Scope::ReadAll) scope, and therefore the API layer will
    /// call the [`retrieve_all_without_client_id`](PgEventStorage::retrieve_all_without_client_id) function.
    async fn retrieve_all_with_client_id(
        &self,
        filter: &QueryParams,
        client_id: &ClientId,
    ) -> Result<Vec<Event>, AppError> {
        let ven_targets = get_ven_targets(self.db.clone(), client_id).await?;

        let filter_targets = intersection(&ven_targets, filter.targets.as_deref());
        if filter_targets.is_empty() != filter.targets.as_deref().is_empty() {
            return Ok(vec![]);
        }

        sqlx::query_as!(
            PostgresEvent,
            r#"
            SELECT e.id,
                   e.created_date_time,
                   e.modification_date_time,
                   e.program_id,
                   e.event_name,
                   e.priority,
                   e.targets as "targets:Vec<Target>",
                   e.report_descriptors,
                   e.payload_descriptors,
                   e.interval_period,
                   e.intervals,
                   e.duration,
                   e.nested_targets,
                   e.attributes
            FROM event e
            WHERE ($1::text IS NULL OR e.program_id = $1)
              -- according to the spec, we MUST only test query params
              -- against the event that the VEN object (and its resources) have as targets.
              -- Therefore, $2 is the intersection of the VEN targets and the filter targets.
              -- The filter also matches if any of the nested target lists contains at least one target of $2.
              AND (
                  array_length($2::text[], 1) IS NULL
                  OR e.targets && $2
                  OR EXISTS (
                      SELECT 1
                      FROM jsonb_array_elements(e.nested_targets) AS g(target_list)
                      WHERE ARRAY(SELECT jsonb_array_elements_text(g.target_list)) && $2
                  )
              )
              AND (
                  -- IF the ven targets have at least one target in common with the event
                    e.targets && $3
                        -- or IF one of the (non-empty) nested target lists is a subset of the ven targets
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(e.nested_targets) AS g(target_list)
                            WHERE jsonb_array_length(g.target_list) > 0
                              AND ARRAY(SELECT jsonb_array_elements_text(g.target_list)) <@ $3
                        )
                        -- or IF both the event targets and nested targets are empty
                        OR (
                            array_length(e.targets, 1) IS NULL
                            AND COALESCE(jsonb_array_length(e.nested_targets), 0) = 0
                        )
                  )
            ORDER BY e.priority ASC, e.created_date_time DESC, e.id
            OFFSET $4 LIMIT $5
            "#,
            filter.program_id.as_ref().map(|id| id.as_str()),
            filter_targets as _,
            ven_targets as _,
            filter.skip,
            filter.limit
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(|e| {
            let mut event = Event::try_from(e)?;
            hide_targets(
                &mut event.content.targets,
                &mut event.content.nested_targets,
                &ven_targets,
            );
            Ok(event)
        })
        .collect()
    }

    /// The `client_id` functions as a permission filter here.
    /// It is provided if the request has [`ReadTargets`](Scope::ReadTargets) scope, which
    /// is the case for VEN clients (aka. customer logic).
    /// BL clients have a [`ReadAll`](Scope::ReadAll) scope, and therefore the API layer will
    /// call the [`retrieve_without_client_id`](PgEventStorage::retrieve_without_client_id) function.
    async fn retrieve_with_client_id(
        &self,
        id: &EventId,
        client_id: &ClientId,
    ) -> Result<Event, AppError> {
        let ven_targets = get_ven_targets(self.db.clone(), client_id).await?;

        let pg_event = sqlx::query_as!(
            PostgresEvent,
            r#"
            SELECT e.id,
                   e.created_date_time,
                   e.modification_date_time,
                   e.program_id,
                   e.event_name,
                   e.priority,
                   e.targets as "targets:Vec<Target>",
                   e.report_descriptors,
                   e.payload_descriptors,
                   e.interval_period,
                   e.intervals,
                   e.duration,
                   e.nested_targets,
                   e.attributes
            FROM event e
            WHERE e.id = $1
              AND (
                  -- IF the ven targets have at least one target in common with the event
                    e.targets && $2
                        -- or IF one of the (non-empty) nested target lists is a subset of the ven targets
                        OR EXISTS (
                            SELECT 1
                            FROM jsonb_array_elements(e.nested_targets) AS g(target_list)
                            WHERE jsonb_array_length(g.target_list) > 0
                              AND ARRAY(SELECT jsonb_array_elements_text(g.target_list)) <@ $2
                        )
                        -- or IF both the event targets and nested targets are empty
                        OR (
                            array_length(e.targets, 1) IS NULL
                            AND COALESCE(jsonb_array_length(e.nested_targets), 0) = 0
                        )
                  )
            "#,
            id.as_str(),
            ven_targets as _,
        )
        .fetch_one(&self.db)
        .await?;

        let mut event = Event::try_from(pg_event)?;
        hide_targets(
            &mut event.content.targets,
            &mut event.content.nested_targets,
            &ven_targets,
        );
        Ok(event)
    }

    async fn retrieve_all_without_client_id(
        &self,
        filter: &QueryParams,
    ) -> Result<Vec<Event>, AppError> {
        sqlx::query_as!(
            PostgresEvent,
            r#"
            SELECT e.id,
                   e.created_date_time,
                   e.modification_date_time,
                   e.program_id,
                   e.event_name,
                   e.priority,
                   e.targets as "targets:Vec<Target>",
                   e.report_descriptors,
                   e.payload_descriptors,
                   e.interval_period,
                   e.intervals,
                   e.duration,
                   e.nested_targets,
                   e.attributes
            FROM event e
            WHERE ($1::text IS NULL OR e.program_id = $1)
              -- IF filter targets are empty, do not filter.
              -- IF filter targets are not empty, filter only if they are in the event targets,
              -- or if any of the nested target lists contains at least one of the filter targets.
              AND (
                  array_length($2::text[], 1) IS NULL
                  OR e.targets && $2
                  OR EXISTS (
                      SELECT 1
                      FROM jsonb_array_elements(e.nested_targets) AS g(target_list)
                      WHERE ARRAY(SELECT jsonb_array_elements_text(g.target_list)) && $2
                  )
              )
            ORDER BY e.priority ASC, e.created_date_time DESC, e.id
            OFFSET $3 LIMIT $4
            "#,
            filter.program_id.as_ref().map(|id| id.as_str()),
            filter.targets.as_deref() as _,
            filter.skip,
            filter.limit
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect::<Result<_, _>>()
    }

    async fn retrieve_without_client_id(&self, id: &EventId) -> Result<Event, AppError> {
        sqlx::query_as!(
            PostgresEvent,
            r#"
            SELECT e.id,
                   e.created_date_time,
                   e.modification_date_time,
                   e.program_id,
                   e.event_name,
                   e.priority,
                   e.targets as "targets:Vec<Target>",
                   e.report_descriptors,
                   e.payload_descriptors,
                   e.interval_period,
                   e.intervals,
                   e.duration,
                   e.nested_targets,
                   e.attributes
            FROM event e
            WHERE e.id = $1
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
    use sqlx::PgPool;
    use std::str::FromStr;

    use crate::{
        api::{TargetQueryParams, event::QueryParams},
        data_source::{
            Crud,
            postgres::{event::PgEventStorage, ids_in_table},
        },
        error::AppError,
    };
    use chrono::{DateTime, Duration, Utc};
    use openleadr_wire::{
        Event,
        event::{EventInterval, EventRequest, EventType, EventValuesMap},
        interval::IntervalPeriod,
        target::Target,
        values_map::{Value, ValueType, ValuesMap},
    };

    impl Default for QueryParams {
        fn default() -> Self {
            Self {
                program_id: None,
                targets: TargetQueryParams(None),
                skip: 0,
                limit: 50,
            }
        }
    }

    fn event_1() -> Event {
        Event {
            id: "event-1".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: EventRequest {
                program_id: "program-1".parse().unwrap(),
                event_name: Some("event-1-name".to_string()),
                duration: None,
                priority: Some(4).into(),
                targets: vec![
                    Target::from_str("group-1").unwrap(),
                    Target::from_str("private-value").unwrap(),
                ],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: Some(IntervalPeriod {
                    start: Some("2023-06-15T09:30:00+00:00".parse().unwrap()),
                    duration: Some("P0Y0M0DT1H0M0S".parse().unwrap()),
                    randomize_start: Some("P0Y0M0DT1H0M0S".parse().unwrap()),
                }),
                intervals: Some(vec![EventInterval {
                    id: 3,
                    interval_period: Some(IntervalPeriod {
                        start: Some("2023-06-15T09:30:00+00:00".parse().unwrap()),
                        duration: Some("P0Y0M0DT1H0M0S".parse().unwrap()),
                        randomize_start: Some("P0Y0M0DT1H0M0S".parse().unwrap()),
                    }),
                    payloads: vec![EventValuesMap {
                        value_type: EventType::Price,
                        values: vec![Value::Number(0.17)],
                    }],
                }]),
                nested_targets: None,
                attributes: Some(vec![
                    ValuesMap {
                        value_type: ValueType("MAX_POWER_CONSUMPTION".to_string()),
                        values: vec![Value::Number(11.5)],
                    },
                    ValuesMap {
                        value_type: ValueType("DESCRIPTION".to_string()),
                        values: vec![Value::String("event-1-description".to_string())],
                    },
                ]),
            },
        }
    }

    fn event_2() -> Event {
        Event {
            id: "event-2".parse().unwrap(),
            created_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            modification_date_time: "2024-07-25 08:31:10.776000 +00:00".parse().unwrap(),
            content: EventRequest {
                program_id: "program-2".parse().unwrap(),
                event_name: Some("event-2-name".to_string()),
                duration: None,
                priority: None.into(),
                targets: vec![Target::from_str("target-1").unwrap()],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: Some(vec![EventInterval {
                    id: 3,
                    interval_period: None,
                    payloads: vec![EventValuesMap {
                        value_type: EventType::Private("SOME_PAYLOAD".to_string()),
                        values: vec![Value::String("value".to_string())],
                    }],
                }]),
                nested_targets: None,
                attributes: Some(vec![ValuesMap {
                    value_type: ValueType("PRIVATE_FLAG".to_string()),
                    values: vec![Value::Boolean(true), Value::Boolean(false)],
                }]),
            },
        }
    }

    fn event_3() -> Event {
        Event {
            id: "event-3".parse().unwrap(),
            content: EventRequest {
                program_id: "program-3".parse().unwrap(),
                event_name: Some("event-3-name".to_string()),
                targets: vec![
                    Target::from_str("target-1").unwrap(),
                    Target::from_str("somewhere-in-the-nowhere").unwrap(),
                ],
                attributes: None,
                ..event_2().content
            },
            ..event_2()
        }
    }

    fn event_4() -> Event {
        Event {
            id: "event-4".parse().unwrap(),
            content: EventRequest {
                program_id: "program-3".parse().unwrap(),
                event_name: Some("event-4-name".to_string()),
                targets: vec![
                    Target::from_str("target-1").unwrap(),
                    Target::from_str("group-1").unwrap(),
                ],
                attributes: Some(vec![ValuesMap {
                    value_type: ValueType("PRIVATE_COUNT".to_string()),
                    values: (0..3).map(Value::Integer).collect(),
                }]),
                ..event_2().content
            },
            ..event_2()
        }
    }

    fn event_5() -> Event {
        Event {
            id: "event-5".parse().unwrap(),
            content: EventRequest {
                program_id: "program-3".parse().unwrap(),
                event_name: Some("event-5-name".to_string()),
                targets: vec![],
                attributes: None,
                ..event_2().content
            },
            ..event_2()
        }
    }
    pub fn without_targets<'a>(event: Event, targets: impl IntoIterator<Item = &'a str>) -> Event {
        let targets: Vec<Target> = targets.into_iter().map(|t| t.parse().unwrap()).collect();
        Event {
            content: EventRequest {
                targets: event
                    .content
                    .targets
                    .into_iter()
                    .filter(|t| !targets.contains(t))
                    .collect(),
                ..event.content
            },
            ..event
        }
    }

    mod get_all {
        use super::*;
        use openleadr_wire::ClientId;

        #[sqlx::test(fixtures("programs", "events"))]
        async fn default_get_all(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let mut events = repo.retrieve_all(&Default::default(), &None).await.unwrap();
            assert_eq!(events.len(), 5);
            events.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            assert_eq!(
                events,
                vec![event_1(), event_2(), event_3(), event_4(), event_5()]
            );
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn limit_get_all(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        limit: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_1()]);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn skip_get_all(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 1,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 4);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        skip: 20,
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);
        }

        #[sqlx::test(fixtures("programs", "events", "vens"))]
        // Check that a client_id that can't be found returns all and only events that don't have targets.
        async fn filter_target_get_all_ven_not_found(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let ven: ClientId = "does-not-exist".parse().unwrap();
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_5()]);
        }

        #[sqlx::test(fixtures("programs", "events", "vens"))]
        // Check that a client_id that matches a VEN without targets returns all and only events that don't have targets.
        async fn filter_target_get_all_ven_without_targets(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let ven: ClientId = "ven-has-no-targets-client-id".parse().unwrap();
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_5()]);
        }

        #[sqlx::test(fixtures("nested_targets"))]
        // A single target of a nested target list is enough to match the filter,
        // but VEN clients still only get the events they have access to.
        async fn filter_nested_targets(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let cases: [(Option<&str>, &str, &[&str]); 7] = [
                (None, "region-1", &["event-nested-1"]),
                (None, "region-2", &["event-nested-1", "event-nested-2"]),
                (None, "does-not-exist", &[]),
                (
                    Some("ven-nested-1-client-id"),
                    "region-1",
                    &["event-nested-1"],
                ),
                // not granted to this VEN
                (Some("ven-nested-1-client-id"), "region-2", &[]),
                // no access to event-nested-1, though it contains the target
                (
                    Some("ven-nested-2-client-id"),
                    "region-2",
                    &["event-nested-2"],
                ),
                (
                    Some("ven-nested-3-client-id"),
                    "group-2",
                    &["event-nested-1"],
                ),
            ];

            for (client_id, target, expected) in cases {
                let filter = QueryParams {
                    targets: TargetQueryParams(Some(vec![target.parse().unwrap()])),
                    ..Default::default()
                };
                let client_id: Option<ClientId> = client_id.map(|id| id.parse().unwrap());
                let events = repo.retrieve_all(&filter, &client_id).await.unwrap();
                let mut ids: Vec<_> = events.iter().map(|e| e.id.as_str()).collect();
                ids.sort();
                assert_eq!(ids, expected, "filter {target} for {client_id:?}");
            }
        }

        #[sqlx::test(fixtures("nested_targets"))]
        // Listing events must return exactly those events a VEN can also retrieve by id.
        async fn nested_targets_visibility(db: PgPool) {
            let repo: PgEventStorage = db.into();

            // Neither targets nor nested targets, though the latter is `[]` instead of `NULL`
            let mut untargeted =
                EventRequest::new("program-nested-4".parse().unwrap()).with_intervals(vec![]);
            untargeted.nested_targets = Some(vec![]);
            let untargeted = repo.create(untargeted, &None).await.unwrap();
            let untargeted = untargeted.id.as_str();

            let cases = [
                (
                    "ven-nested-1-client-id",
                    vec!["event-nested-1", "event-nested-2", untargeted],
                ),
                ("ven-nested-2-client-id", vec!["event-nested-2", untargeted]),
                (
                    "ven-nested-3-client-id",
                    vec!["event-nested-1", "event-nested-2", untargeted],
                ),
                ("ven-nested-4-client-id", vec!["event-nested-2", untargeted]),
                ("does-not-exist", vec![untargeted]),
            ];

            for (client_id, mut expected) in cases {
                let client_id: Option<ClientId> = Some(client_id.parse().unwrap());
                let events = repo
                    .retrieve_all(&QueryParams::default(), &client_id)
                    .await
                    .unwrap();
                let mut ids: Vec<_> = events.iter().map(|e| e.id.as_str()).collect();
                ids.sort();
                expected.sort();
                assert_eq!(ids, expected, "events listed for {client_id:?}");

                for id in ["event-nested-1", "event-nested-2", untargeted] {
                    let by_id = repo.retrieve(&id.parse().unwrap(), &client_id).await.ok();
                    let listed = events.iter().find(|e| e.id.as_str() == id);
                    assert_eq!(by_id.as_ref(), listed, "{id} for {client_id:?}");
                }
            }
        }

        #[sqlx::test(fixtures("programs", "events", "vens"))]
        // As this test does use a client_id, it is mimicking the functionality
        // when a VEN client does the request.
        async fn filter_target_get_all_ven_client(db: PgPool) {
            let repo: PgEventStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            // Has access to targets "group-2"
            let ven_2: ClientId = "ven-2-client-id".parse().unwrap();

            // Has access to targets "group-1"
            let ven_3: ClientId = "ven-3-client-id".parse().unwrap();

            // Has access to targets "group-2"
            let ven_4: ClientId = "ven-4-client-id".parse().unwrap();

            // ven_1 has access to targets "group-1" and "private-value"
            // which should allow access to event-1, event-4, and event-5
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 3);
            assert_eq!(
                events,
                vec![
                    event_1(),
                    without_targets(event_4(), ["target-1"]),
                    event_5()
                ]
            );

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(
                events,
                vec![event_1(), without_targets(event_4(), ["target-1"])]
            );

            let events = repo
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
            assert_eq!(events.len(), 2);
            assert_eq!(
                events,
                vec![event_1(), without_targets(event_4(), ["target-1"])]
            );

            // filtering on "target-1" should not have any effect on the result
            // compared to no filtering as ven_1 does not have access to "target-1"
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["target-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "group-1".parse().unwrap(),
                            "target-1".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 2);

            // ven_2 has access to target "group-2" for which there is no event with that target.
            // Therefore, it should allow only access to event-5.
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_2.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_5()]);

            // filtering on "target-1" should not have any effect on the result
            // compared to no filtering as ven_2 does not have access to "target-1"
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["target-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_2.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);

            // ven_3 has access to target "group-1" which should allow access to event-1, event-4, and event-5
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_3.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 3);

            // filtering on "target-1" should not have any effect on the result
            // compared to no filtering as ven_3 does not have access to "target-1"
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["target-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_3.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_3.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 2);

            // ven_4 has access to targets "group-1" and "group-2" which should allow access to event-1, event-4, and event-5
            let events = repo
                .retrieve_all(&QueryParams::default(), &Some(ven_4.clone()))
                .await
                .unwrap();
            assert_eq!(events.len(), 3);

            // filtering on "target-1" should not have any effect on the result
            // compared to no filtering as ven_4 does not have access to "target-1"
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["target-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &Some(ven_4.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);
        }

        #[sqlx::test(fixtures("programs", "events", "vens", "resources"))]
        async fn get_all_as_ven_client_with_target_in_resource(db: PgPool) {
            let repo: PgEventStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            // and via its attached resources also to "somewhere-in-the-nowhere" and "group-2"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            // event-3 has the target "somewhere-in-the-nowhere" which should be accessible to ven_1
            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "somewhere-in-the-nowhere".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &Some(ven_1.clone()),
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![without_targets(event_3(), ["target-1"])]);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        // As this test does not use a client_id, it is mimicking the functionality
        // when a BL client does the request.
        async fn filter_target_get_all_bl_client(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let mut events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(None),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 5);
            events.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            assert_eq!(
                events,
                vec![event_1(), event_2(), event_3(), event_4(), event_5()]
            );

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["group-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events, vec![event_1(), event_4()]);

            let mut events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["target-1".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 3);
            events.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            assert_eq!(events, vec![event_2(), event_3(), event_4()]);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec!["not-existent".parse().unwrap()])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn filter_multiple_targets(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "private-value".parse().unwrap(),
                            "group-1".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 2);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        targets: TargetQueryParams(Some(vec![
                            "private-value".parse().unwrap(),
                            "target-1".parse().unwrap(),
                        ])),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 4);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn filter_program_id_get_all(db: PgPool) {
            let repo: PgEventStorage = db.into();

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        program_id: Some("program-1".parse().unwrap()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_1()]);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        program_id: Some("program-1".parse().unwrap()),
                        targets: TargetQueryParams(None),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events, vec![event_1()]);

            let events = repo
                .retrieve_all(
                    &QueryParams {
                        program_id: Some("not-existent".parse().unwrap()),
                        ..Default::default()
                    },
                    &None,
                )
                .await
                .unwrap();
            assert_eq!(events.len(), 0);
        }
    }

    mod get {
        use super::*;
        use openleadr_wire::ClientId;

        #[sqlx::test(fixtures("programs", "events"))]
        async fn get_existing(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo
                .retrieve(&"event-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(event, event_1());
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn get_not_existing(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo.retrieve(&"not-existent".parse().unwrap(), &None).await;
            assert!(matches!(event, Err(AppError::NotFound)));
        }

        #[sqlx::test(fixtures("programs", "events", "vens"))]
        async fn get_as_ven_client(db: PgPool) {
            let repo: PgEventStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            // Has access to no targets
            let ven_5: ClientId = "ven-has-no-targets-client-id".parse().unwrap();

            // ven_1 has access to targets "group-1" and should therefore be able to
            // access event-1, event-4, and event-5
            let event = repo
                .retrieve(&"event-1".parse().unwrap(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(event, event_1());
            let err = repo
                .retrieve(&"event-2".parse().unwrap(), &Some(ven_1.clone()))
                .await;
            assert!(matches!(err, Err(AppError::NotFound)));
            let event = repo
                .retrieve(&"event-4".parse().unwrap(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(event, without_targets(event_4(), ["target-1"]));
            let event = repo
                .retrieve(&"event-5".parse().unwrap(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(event, event_5());

            // ven_5 has no access to any targets and therefore should be able to access event-5 only
            let err = repo
                .retrieve(&"event-1".parse().unwrap(), &Some(ven_5.clone()))
                .await;
            assert!(matches!(err, Err(AppError::NotFound)));
            let event = repo
                .retrieve(&"event-5".parse().unwrap(), &Some(ven_5.clone()))
                .await
                .unwrap();
            assert_eq!(event, event_5());
        }

        #[sqlx::test(fixtures("programs", "events", "vens", "resources"))]
        async fn get_as_ven_client_with_target_in_resource(db: PgPool) {
            let repo: PgEventStorage = db.into();

            // Has access to targets "group-1" and "private-value"
            // and via it's attached resources also to "somewhere-in-the-nowhere" and "group-2"
            let ven_1: ClientId = "ven-1-client-id".parse().unwrap();

            // event-3 has the target "somewhere-in-the-nowhere" which should be accessible to ven_1
            let event = repo
                .retrieve(&"event-3".parse().unwrap(), &Some(ven_1.clone()))
                .await
                .unwrap();
            assert_eq!(event, without_targets(event_3(), ["target-1"]));
        }
    }

    mod add {
        use super::*;

        #[sqlx::test(fixtures("programs"))]
        async fn add(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo.create(event_1().content, &None).await.unwrap();
            assert_eq!(event.content, event_1().content);
            assert!(event.created_date_time < Utc::now() + Duration::minutes(10));
            assert!(event.created_date_time > Utc::now() - Duration::minutes(10));
            assert!(event.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(event.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn add_existing_conflict_name(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo.create(event_1().content, &None).await;
            assert!(event.is_ok());
        }
    }

    mod modify {
        use super::*;

        #[sqlx::test(fixtures("programs", "events"))]
        async fn updates_modify_time(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo
                .update(&"event-1".parse().unwrap(), event_1().content, &None)
                .await
                .unwrap();
            assert_eq!(event.content, event_1().content);
            assert_eq!(
                event.created_date_time,
                "2024-07-25 08:31:10.776000 +00:00"
                    .parse::<DateTime<Utc>>()
                    .unwrap()
            );
            assert!(event.modification_date_time < Utc::now() + Duration::minutes(10));
            assert!(event.modification_date_time > Utc::now() - Duration::minutes(10));
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn update(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let mut updated = event_2().content;
            updated.event_name = Some("updated-name".to_string());
            let event = repo
                .update(&"event-1".parse().unwrap(), updated.clone(), &None)
                .await
                .unwrap();
            assert_eq!(event.content, updated);
            let event = repo
                .retrieve(&"event-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(event.content, updated);
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn update_name_conflict(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo
                .update(&"event-1".parse().unwrap(), event_2().content, &None)
                .await;
            assert!(event.is_ok());
        }
    }

    mod delete {
        use super::*;

        #[sqlx::test(fixtures("programs", "events"))]
        async fn delete_existing(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let deleted = repo
                .delete(&"event-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(deleted.event, event_1());
            assert!(deleted.reports.is_empty());

            let event = repo.retrieve(&"event-1".parse().unwrap(), &None).await;
            assert!(matches!(event, Err(AppError::NotFound)));

            let event = repo
                .retrieve(&"event-2".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(event, event_2());
        }

        #[sqlx::test(fixtures("programs", "events"))]
        async fn delete_not_existing(db: PgPool) {
            let repo: PgEventStorage = db.into();
            let event = repo.delete(&"not-existent".parse().unwrap(), &None).await;
            assert!(matches!(event, Err(AppError::NotFound)));
        }

        #[sqlx::test(fixtures("programs", "events", "reports"))]
        async fn delete_cascades_to_reports(db: PgPool) {
            let repo: PgEventStorage = db.clone().into();
            let deleted = repo
                .delete(&"event-1".parse().unwrap(), &None)
                .await
                .unwrap();
            assert_eq!(deleted.event, event_1());

            let report_ids: Vec<_> = deleted.reports.iter().map(|r| r.id.as_str()).collect();
            assert_eq!(report_ids, ["report-1"]);

            // The reports of other events are kept
            assert_eq!(ids_in_table(&db, "report").await, ["report-2"]);
        }

        #[sqlx::test(fixtures("programs", "events", "reports"))]
        async fn delete_not_existing_keeps_reports(db: PgPool) {
            let repo: PgEventStorage = db.clone().into();
            let event = repo.delete(&"not-existent".parse().unwrap(), &None).await;
            assert!(matches!(event, Err(AppError::NotFound)));

            assert_eq!(ids_in_table(&db, "report").await, ["report-1", "report-2"]);
        }
    }
}
