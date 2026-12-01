use crate::{
    api::report::QueryParams,
    data_source::{Crud, ReportCrud, postgres::to_json_value},
    error::AppError,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId, Report,
    event::EventId,
    program::ProgramId,
    report::{ReportId, ReportRequest},
};
use sqlx::{PgConnection, PgPool};
use tracing::{error, info, trace};

impl ReportCrud for PgReportStorage {}

pub(crate) struct PgReportStorage {
    db: PgPool,
}
impl From<PgPool> for PgReportStorage {
    fn from(db: PgPool) -> Self {
        Self { db }
    }
}

#[derive(Debug)]
struct PostgresReport {
    id: String,
    created_date_time: DateTime<Utc>,
    modification_date_time: DateTime<Utc>,
    event_id: String,
    client_name: String,
    report_name: Option<String>,
    payload_descriptors: Option<serde_json::Value>,
    resources: serde_json::Value,
    client_id: String,
}

impl TryFrom<PostgresReport> for Report {
    type Error = AppError;

    #[tracing::instrument(name = "TryFrom<PostgresReport> for Report")]
    fn try_from(value: PostgresReport) -> Result<Self, Self::Error> {
        let payload_descriptors = match value.payload_descriptors {
            None => None,
            Some(t) => serde_json::from_value(t)
                .inspect_err(|err| {
                    error!(
                        ?err,
                        "Failed to deserialize JSON from DB to `Vec<PayloadDescriptor>`"
                    )
                })
                .map_err(AppError::SerdeJsonInternalServerError)?,
        };
        let resources = serde_json::from_value(value.resources)
            .inspect_err(|err| error!(?err, "Failed to deserialize JSON from DB to `TargetMap`"))
            .map_err(AppError::SerdeJsonInternalServerError)?;

        Ok(Self {
            id: value.id.parse()?,
            created_date_time: value.created_date_time,
            modification_date_time: value.modification_date_time,
            content: ReportRequest {
                event_id: value.event_id.parse()?,
                client_name: value.client_name,
                report_name: value.report_name,
                payload_descriptors,
                resources,
            },
            client_id: value.client_id.parse()?,
        })
    }
}

#[async_trait]
impl Crud for PgReportStorage {
    type Type = Report;
    type Id = ReportId;
    type NewType = ReportRequest;
    type Error = AppError;
    type Filter = QueryParams;
    type PermissionFilter = Option<ClientId>;
    type DeleteType = Report;

    async fn create(
        &self,
        new: Self::NewType,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let Some(client_id) = client_id else {
            return Err(AppError::Forbidden(
                "client_id is required to create a report",
            ));
        };

        let report: Report = sqlx::query_as!(
            PostgresReport,
            r#"
            INSERT INTO report (id, created_date_time, modification_date_time, event_id, client_name, report_name, payload_descriptors, resources, client_id)
            VALUES (gen_random_uuid(), now(), now(), $1, $2, $3, $4, $5, $6)
            RETURNING *
            "#,
            new.event_id.as_str(),
            new.client_name,
            new.report_name,
            to_json_value(new.payload_descriptors)?,
            serde_json::to_value(new.resources).map_err(AppError::SerdeJsonBadRequest)?,
            client_id as _,
        )
            .fetch_one(&self.db)
            .await?
            .try_into()?;

        info!(report_id = report.id.as_str(), "created report");

        Ok(report)
    }

    async fn retrieve(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let report: Report = sqlx::query_as!(
            PostgresReport,
            r#"
            SELECT r.*
            FROM report r
            WHERE r.id = $1
              AND ($2::text IS NULL OR r.client_id = $2)
            "#,
            id.as_str(),
            client_id as _,
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        trace!(report_id = report.id.as_str(), "retrieved report");

        Ok(report)
    }

    async fn retrieve_all(
        &self,
        filter: &Self::Filter,
        client_id: &Self::PermissionFilter,
    ) -> Result<Vec<Self::Type>, Self::Error> {
        println!("{:?}", filter.client_name);
        let reports = sqlx::query_as!(
            PostgresReport,
            r#"
            SELECT DISTINCT r.*
            FROM report r
                JOIN event e ON e.id = r.event_id
            WHERE ($1::text IS NULL OR $1 = e.program_id)
              AND ($2::text IS NULL OR $2 = r.event_id)
              AND ($3::text IS NULL OR $3 = r.client_name)
              AND ($4::text IS NULL OR $4 = r.client_id)
            ORDER BY r.created_date_time DESC
            OFFSET $5 LIMIT $6
            "#,
            filter.program_id.as_ref().map(|x| x.to_string()),
            filter.event_id.as_ref().map(|x| x.to_string()),
            filter.client_name,
            client_id as _,
            filter.skip,
            filter.limit,
        )
        .fetch_all(&self.db)
        .await?
        .into_iter()
        .map(TryInto::try_into)
        .collect::<Result<Vec<Report>, _>>()?;

        trace!("retrieved {} reports", reports.len());

        Ok(reports)
    }

    async fn update(
        &self,
        id: &Self::Id,
        new: Self::NewType,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error> {
        let report: Report = sqlx::query_as!(
            PostgresReport,
            r#"
            UPDATE report r
            SET modification_date_time = now(),
                event_id = $2,
                client_name = $3,
                report_name = $4,
                payload_descriptors = $5,
                resources = $6
            WHERE r.id = $1
              AND ($7::text IS NULL OR r.client_id = $7)
            RETURNING r.*
            "#,
            id.as_str(),
            new.event_id.as_str(),
            new.client_name,
            new.report_name,
            to_json_value(new.payload_descriptors)?,
            serde_json::to_value(new.resources).map_err(AppError::SerdeJsonBadRequest)?,
            client_id as _
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        info!(report_id = report.id.as_str(), "updated report");

        Ok(report)
    }

    async fn delete(
        &self,
        id: &Self::Id,
        client_id: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error> {
        let report: Report = sqlx::query_as!(
            PostgresReport,
            r#"
            DELETE FROM report r
                   WHERE r.id = $1
                     AND ($2::text IS NULL OR r.client_id = $2)
                   RETURNING r.*
            "#,
            id.as_str(),
            client_id as _,
        )
        .fetch_one(&self.db)
        .await?
        .try_into()?;

        info!(report_id = report.id.as_str(), "deleted report");

        Ok(report)
    }
}

/// Deletes all reports on the events of a program, as part of deleting the program in the transaction of `conn`.
/// Call this before deleting the events, as the foreign key from a report to its event does not cascade.
pub(super) async fn delete_reports_by_program_id(
    conn: &mut PgConnection,
    program_id: &ProgramId,
) -> Result<Vec<Report>, AppError> {
    sqlx::query_as!(
        PostgresReport,
        r#"
        DELETE FROM report r
               USING event e
               WHERE r.event_id = e.id
                 AND e.program_id = $1
               RETURNING r.*
        "#,
        program_id.as_str(),
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(TryInto::try_into)
    .collect()
}

/// Deletes all reports on the events of a program, as part of deleting the program in the transaction of `conn`.
/// Call this before deleting the events, as the foreign key from a report to its event does not cascade.
pub(super) async fn delete_reports_by_event_id(
    conn: &mut PgConnection,
    event_id: &EventId,
) -> Result<Vec<Report>, AppError> {
    sqlx::query_as!(
        PostgresReport,
        r#"
        DELETE FROM report r
            WHERE r.event_id = $1
            RETURNING r.*
        "#,
        event_id.as_str(),
    )
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(TryInto::try_into)
    .collect()
}
