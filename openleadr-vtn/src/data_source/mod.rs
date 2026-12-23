#[cfg(feature = "postgres")]
mod postgres;

use crate::{error::AppError, jwt::Scope};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use openleadr_wire::{
    ClientId, Event, Program, Report,
    event::{EventId, EventRequest},
    program::{ProgramId, ProgramRequest},
    report::{ReportId, ReportRequest},
    resource::{BlResourceRequest, Resource, ResourceId},
    resource_group::{BlResourceGroupRequest, ResourceGroup, ResourceGroupId},
    subscription::{Subscription, SubscriptionId, SubscriptionRequest},
    target::Target,
    ven::{BlVenRequest, Ven, VenId},
};
#[cfg(feature = "postgres")]
pub use postgres::PostgresStorage;
use serde::{Deserialize, Serialize};
use sqlx::migrate::MigrateError;
use std::sync::Arc;

#[async_trait]
pub trait VenObjectPrivacy: Send + Sync + 'static {
    /// Returns the union of the VEN object [`targets`](field@BlVenRequest::targets) with all resources [`targets`](field@BlResourceRequest::targets) of resources that belong to the VEN.
    async fn targets_by_client_id(&self, client_id: &ClientId) -> Result<Vec<Target>, AppError>;

    async fn resource_group_visible_for_client(
        &self,
        client_id: &ClientId,
        resource_group_id: &ResourceGroupId,
    ) -> Result<bool, AppError>;

    async fn ven_id_by_client_id(&self, client_id: &ClientId) -> Result<Option<VenId>, AppError>;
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
pub(crate) fn hide_targets(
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

#[async_trait]
pub trait Crud: Send + Sync + 'static {
    type Type;
    type Id;
    type NewType;
    type Error;
    type Filter;
    type PermissionFilter;
    type DeleteType;

    async fn create(
        &self,
        new: Self::NewType,
        permission_filter: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error>;
    async fn retrieve(
        &self,
        id: &Self::Id,
        permission_filter: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error>;
    async fn retrieve_all(
        &self,
        filter: &Self::Filter,
        permission_filter: &Self::PermissionFilter,
    ) -> Result<Vec<Self::Type>, Self::Error>;
    async fn update(
        &self,
        id: &Self::Id,
        new: Self::NewType,
        permission_filter: &Self::PermissionFilter,
    ) -> Result<Self::Type, Self::Error>;
    async fn delete(
        &self,
        id: &Self::Id,
        permission_filter: &Self::PermissionFilter,
    ) -> Result<Self::DeleteType, Self::Error>;
}

/// The deleted objects, along with all cascaded deleted objects.
/// For all of them a notification needs to be sent, so this can't happen on a database level.
#[derive(Clone, Debug)]
pub struct DeletedProgram {
    pub program: Program,
    pub events: Vec<Event>,
    pub reports: Vec<Report>,
    pub subscriptions: Vec<Subscription>,
}
#[derive(Clone, Debug)]
pub struct DeletedEvent {
    pub event: Event,
    pub reports: Vec<Report>,
}
#[derive(Clone, Debug)]
pub struct DeletedVen {
    pub ven: Ven,
    pub resources: Vec<Resource>,
}

impl From<DeletedProgram> for Program {
    fn from(value: DeletedProgram) -> Self {
        value.program
    }
}

impl From<DeletedEvent> for Event {
    fn from(value: DeletedEvent) -> Self {
        value.event
    }
}

impl From<DeletedVen> for Ven {
    fn from(value: DeletedVen) -> Self {
        value.ven
    }
}

pub trait ProgramCrud:
    Crud<
        Type = Program,
        Id = ProgramId,
        NewType = ProgramRequest,
        Error = AppError,
        Filter = crate::api::program::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = DeletedProgram,
    >
{
}
pub trait ReportCrud:
    Crud<
        Type = Report,
        Id = ReportId,
        NewType = ReportRequest,
        Error = AppError,
        Filter = crate::api::report::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = Report,
    >
{
}
pub trait EventCrud:
    Crud<
        Type = Event,
        Id = EventId,
        NewType = EventRequest,
        Error = AppError,
        Filter = crate::api::event::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = DeletedEvent,
    >
{
}

pub trait VenCrud:
    Crud<
        Type = Ven,
        Id = VenId,
        NewType = BlVenRequest,
        Error = AppError,
        Filter = crate::api::ven::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = DeletedVen,
    >
{
}

pub trait ResourceCrud:
    Crud<
        Type = Resource,
        Id = ResourceId,
        NewType = BlResourceRequest,
        Error = AppError,
        Filter = crate::api::resource::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = Resource,
    >
{
}

pub trait ResourceGroupCrud:
    Crud<
        Type = ResourceGroup,
        Id = ResourceGroupId,
        NewType = BlResourceGroupRequest,
        Error = AppError,
        Filter = crate::api::resource_group::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = ResourceGroup,
    >
{
}

pub trait SubscriptionCrud:
    Crud<
        Type = Subscription,
        Id = SubscriptionId,
        NewType = SubscriptionRequest,
        Error = AppError,
        Filter = crate::api::subscription::QueryParams,
        PermissionFilter = Option<ClientId>,
        DeleteType = Subscription,
    >
{
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
pub struct UserDetails {
    pub(crate) id: String,
    pub(crate) reference: String,
    pub(crate) description: Option<String>,
    pub(crate) scope: Vec<Scope>,
    pub(crate) client_ids: Vec<ClientId>,
    #[serde(with = "openleadr_wire::serde_rfc3339")]
    pub(crate) created: DateTime<Utc>,
    #[serde(with = "openleadr_wire::serde_rfc3339")]
    pub(crate) modified: DateTime<Utc>,
}

impl UserDetails {
    pub fn id(&self) -> &str {
        &self.id
    }
}

#[async_trait]
#[cfg(feature = "internal-oauth")]
pub trait AuthSource: Send + Sync + 'static {
    async fn check_credentials(&self, client_id: &str, client_secret: &str) -> Option<AuthInfo>;
    async fn get_user(&self, user_id: &str) -> Result<UserDetails, AppError>;
    async fn get_all_users(&self) -> Result<Vec<UserDetails>, AppError>;
    async fn add_user(
        &self,
        reference: &str,
        description: Option<&str>,
        scope: &[Scope],
    ) -> Result<UserDetails, AppError>;
    async fn add_credential(
        &self,
        user_id: &str,
        client_id: &str,
        client_secret: &str,
    ) -> Result<UserDetails, AppError>;
    async fn remove_credentials(
        &self,
        user_id: &str,
        client_id: &str,
    ) -> Result<UserDetails, AppError>;
    async fn remove_user(&self, user_id: &str) -> Result<UserDetails, AppError>;
    async fn edit_user(
        &self,
        user_id: &str,
        reference: &str,
        description: Option<&str>,
        scope: &[Scope],
    ) -> Result<UserDetails, AppError>;
}

pub trait DataSource: Send + Sync + 'static {
    fn programs(&self) -> Arc<dyn ProgramCrud>;
    fn reports(&self) -> Arc<dyn ReportCrud>;
    fn events(&self) -> Arc<dyn EventCrud>;
    fn vens(&self) -> Arc<dyn VenCrud>;
    fn ven_object_privacy(&self) -> Arc<dyn VenObjectPrivacy>;
    fn resources(&self) -> Arc<dyn ResourceCrud>;
    fn resource_groups(&self) -> Arc<dyn ResourceGroupCrud>;
    fn subscriptions(&self) -> Arc<dyn SubscriptionCrud>;
    #[cfg(feature = "internal-oauth")]
    fn auth(&self) -> Arc<dyn AuthSource>;
    fn connection_active(&self) -> bool;
}

#[async_trait]
pub trait Migrate {
    async fn migrate(&self) -> Result<(), MigrateError>;
}

#[derive(Debug, Clone)]
#[cfg(feature = "internal-oauth")]
pub struct AuthInfo {
    pub(crate) client_id: String,
    pub(crate) scope: Vec<Scope>,
}
