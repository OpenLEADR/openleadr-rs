#[cfg(feature = "internal-oauth")]
use crate::data_source::{AuthSource, postgres::user::PgAuthSource};

use super::{Migrate, VenObjectPrivacy};
use crate::{
    data_source::{
        DataSource, EventCrud, ProgramCrud, ReportCrud, ResourceCrud, ResourceGroupCrud, VenCrud,
        postgres::{
            event::PgEventStorage, program::PgProgramStorage, report::PgReportStorage,
            resource_group::PgResourceGroupStorage, subscription::PgSubscriptionStorage,
            ven::PgVenStorage,
        },
    },
    error::AppError,
};
use async_trait::async_trait;
use dotenvy::dotenv;
use openleadr_wire::{ClientId, target::Target};
use resource::PgResourceStorage;
use serde::Serialize;
use sqlx::{PgPool, migrate::MigrateError, postgres::PgPoolOptions};
use std::sync::Arc;
use tracing::{error, info};

mod event;
mod program;
mod report;
mod resource;
mod resource_group;
mod subscription;
#[cfg(feature = "internal-oauth")]
mod user;
mod ven;

#[derive(Clone)]
pub struct PostgresStorage {
    db: PgPool,
}

impl DataSource for PostgresStorage {
    fn programs(&self) -> Arc<dyn ProgramCrud> {
        Arc::<PgProgramStorage>::new(self.db.clone().into())
    }

    fn reports(&self) -> Arc<dyn ReportCrud> {
        Arc::<PgReportStorage>::new(self.db.clone().into())
    }

    fn events(&self) -> Arc<dyn EventCrud> {
        Arc::<PgEventStorage>::new(self.db.clone().into())
    }

    fn vens(&self) -> Arc<dyn VenCrud> {
        Arc::<PgVenStorage>::new(self.db.clone().into())
    }

    fn ven_object_privacy(&self) -> Arc<dyn VenObjectPrivacy> {
        Arc::<PgVenStorage>::new(self.db.clone().into())
    }

    fn resources(&self) -> Arc<dyn ResourceCrud> {
        Arc::<PgResourceStorage>::new(self.db.clone().into())
    }

    fn resource_groups(&self) -> Arc<dyn ResourceGroupCrud> {
        Arc::<PgResourceGroupStorage>::new(self.db.clone().into())
    }

    fn subscriptions(&self) -> Arc<dyn super::SubscriptionCrud> {
        Arc::<PgSubscriptionStorage>::new(self.db.clone().into())
    }

    #[cfg(feature = "internal-oauth")]
    fn auth(&self) -> Arc<dyn AuthSource> {
        Arc::<PgAuthSource>::new(self.db.clone().into())
    }

    /// Verify the connection pool is open and has at least one connection
    fn connection_active(&self) -> bool {
        !self.db.is_closed() && self.db.size() > 0
    }
}

#[async_trait]
impl Migrate for PostgresStorage {
    async fn migrate(&self) -> Result<(), MigrateError> {
        sqlx::migrate!("./migrations").run(&self.db).await
    }
}

impl PostgresStorage {
    pub fn new(db: PgPool) -> Result<Self, sqlx::Error> {
        Ok(Self { db })
    }

    pub async fn from_env() -> Result<Self, sqlx::Error> {
        dotenv().ok();
        let db_url = std::env::var("DATABASE_URL")
            .expect("Missing DATABASE_URL env var even though the 'postgres' feature is active");

        let db = PgPoolOptions::new()
            .min_connections(1)
            .connect(&db_url)
            .await?;

        let connect_options = db.connect_options();
        let safe_db_url = format!(
            "{}:{}/{}",
            connect_options.get_host(),
            connect_options.get_port(),
            connect_options.get_database().unwrap_or_default()
        );

        Self::new(db)
            .inspect_err(|err| error!(?err, "could not connect to Postgres database"))
            .inspect(|_| {
                info!(
                    "Successfully connected to Postgres backend at {}",
                    safe_db_url
                )
            })
    }
}

fn to_json_value<T: Serialize>(v: Option<T>) -> Result<Option<serde_json::Value>, AppError> {
    v.map(|v| serde_json::to_value(v).map_err(AppError::SerdeJsonBadRequest))
        .transpose()
}

/// Returns the targets of the VEN associated with the given `client_id` and it's resources.
/// If the VEN does not exist, returns an empty vector.
async fn get_ven_targets(db: PgPool, client_id: &ClientId) -> Result<Vec<Target>, AppError> {
    let ven_store: PgVenStorage = db.into();
    match ven_store.targets_by_client_id(client_id).await {
        Ok(t) => Ok(t),
        // Cite from OpenADR Spec 3.1.1 Definition.md, "VEN created object privacy":
        //      4. If a VEN object is not found, return objects that do not have targets and do not proceed to step 5.
        //      [...]
        //      6. If the union of the targets of the VEN and its resources is empty, return objects that do not have targets and do not proceed to step 7.
        Err(AppError::NotFound) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

fn intersection<'a, T: PartialEq>(a: &'a [T], b: &'a [T]) -> Vec<&'a T> {
    a.iter().filter(|x| b.contains(x)).collect()
}

fn is_subset<T: PartialEq>(a: &[T], b: &[T]) -> bool {
    a.iter().all(|x| b.contains(x))
}

/// Limit the targets displayed to the VEN to the targets the VEN has access to.
/// Nested target lists are only shown if the VEN has access to all targets in the list.
///
/// Compare to the spec v3.1.1, Definition.md:
/// Target hiding: For program and event objects, a VTN will only include requested targets in a
/// response. This prevents VENs from learning targets that have not been explicitly assigned to
/// them by BL. Target hiding is not performed on ven, resource, or subscription objects as these
/// objects are read-able only by a specific VEN.
fn hide_targets(
    targets: &mut Vec<Target>,
    nested_targets: &mut Option<Vec<Vec<Target>>>,
    ven_targets: &[Target],
) {
    targets.retain(|t| ven_targets.contains(t));
    if let Some(nested_targets) = nested_targets {
        nested_targets.retain(|list| !list.is_empty() && is_subset(list, ven_targets));
    }

    if nested_targets.as_ref().is_some_and(|nt| nt.is_empty()) {
        *nested_targets = None
    }
}

/// The sorted ids of all rows in `table`, to check which rows a (cascaded) delete left behind.
#[cfg(all(test, feature = "live-db-test"))]
async fn ids_in_table(db: &sqlx::PgPool, table: &str) -> Vec<String> {
    let query = format!("SELECT id FROM {table} ORDER BY id");
    sqlx::query_scalar(&query).fetch_all(db).await.unwrap()
}

#[cfg(test)]
mod test {
    use openleadr_wire::target::Target;
    use std::str::FromStr;

    #[test]
    fn intersection() {
        let t1 = Target::from_str("t1").unwrap();
        let t2 = Target::from_str("t2").unwrap();
        let t3 = Target::from_str("t3").unwrap();
        let t4 = Target::from_str("t4").unwrap();

        let a = vec![t1, t2.clone(), t3.clone()];
        let b = vec![t2.clone(), t3.clone(), t4];

        let i = super::intersection(&a, &b);
        assert_eq!(i, vec![&t2, &t3]);
    }
}
