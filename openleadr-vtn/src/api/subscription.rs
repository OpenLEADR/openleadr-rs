use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::Arc,
    time::Duration,
};

use axum::{
    Json,
    extract::{Path, State},
    routing::MethodRouter,
};
#[cfg(feature = "websockets")]
use axum::{
    extract::ws::{Message, WebSocketUpgrade},
    response::Response,
};
use chrono::Utc;
use openleadr_wire::{
    ClientId, Identifier, ObjectType,
    program::ProgramId,
    subscription::{
        AnyObject, MqttNotifierAuthentication, MqttNotifierBindingObject, MqttPushNotification,
        Notification, NotificationMechanism, NotifierOperationsTopics, NotifierTopicsResponse,
        NotifiersResponse, Operation, SerializationType, Subscription, SubscriptionId,
        SubscriptionRequest,
    },
};
use paho_mqtt::QoS;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use tokio::sync::{Mutex, mpsc};
use tracing::{error, info, trace, warn};
use uuid::{ContextV7, Uuid};
use validator::Validate;

use crate::{
    api::{AppResponse, ValidatedJson, ValidatedQuery},
    data_source::{EventCrud, NewSubscription, SubscriptionCrud, VenCrud, VenObjectPrivacy},
    error::AppError,
    jwt::{Claims, Scope, User},
    state::{AppState, MqttState},
};

pub(crate) struct NotifierState {
    uuidv7_context: Arc<Mutex<ContextV7>>,
    websockets: Mutex<HashMap<ClientId, (mpsc::UnboundedSender<Notification>, Claims)>>,
    subscriptions: Mutex<HashMap<SubscriptionId, (Subscription, Vec<Scope>)>>,
    mqtt_state: Option<MqttState>,
    webhook_client: Client,
}

impl NotifierState {
    pub(crate) async fn load_from_storage(
        storage: &dyn SubscriptionCrud,
        mqtt_state: Option<MqttState>,
    ) -> Result<Self, AppError> {
        let subscriptions = storage
            .retrieve_all(
                &QueryParams {
                    program_id: None,
                    client_name: None,
                    objects: None,
                    skip: 0,
                    limit: i64::MAX,
                },
                &None,
            )
            .await?;

        let mut subscriber_scopes = storage.subscriber_scopes().await?;

        Ok(Self {
            uuidv7_context: Arc::new(Mutex::new(ContextV7::new())),
            websockets: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(
                subscriptions
                    .into_iter()
                    .map(|subscription| {
                        let scopes = subscriber_scopes
                            .remove(&subscription.id)
                            .unwrap_or_default(); //sub with no saved scopes doesn't deliver
                        (subscription.id.clone(), (subscription, scopes))
                    })
                    .collect(),
            ),
            mqtt_state,
            webhook_client: callback_client_builder()
                .build()
                .map_err(AppError::HttpClient)?,
        })
    }
}

pub async fn get_all(
    State(subscription_source): State<Arc<dyn SubscriptionCrud>>,
    ValidatedQuery(query_params): ValidatedQuery<QueryParams>,
    User(user): User,
) -> AppResponse<Vec<Subscription>> {
    trace!(?query_params);

    // FIXME update retrieve_all implementation when removing this
    if query_params.objects.as_deref().unwrap_or(&[]).len() > 1 {
        let error = "Tried to filter subscriptions by multiple object types. \
            This is not allowed in the current version of openLEADR as the specification \
            is not quite clear about if this should require all or any of the object types \
            to apply to subscriptions. If you have a use case for either option, please \
            open an issue on GitHub.";
        error!("{}", error);
        return Err(AppError::BadRequest(error));
    }

    let resources = if user.has_scope(Scope::ReadAll) {
        subscription_source
            .retrieve_all(&query_params, &None)
            .await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        subscription_source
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
    State(subscription_source): State<Arc<dyn SubscriptionCrud>>,
    Path(id): Path<SubscriptionId>,
    User(user): User,
) -> AppResponse<Subscription> {
    let subscription = if user.has_scope(Scope::ReadAll) {
        subscription_source.retrieve(&id, &None).await?
    } else if user.has_scope(Scope::ReadVenObjects) {
        subscription_source
            .retrieve(&id, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden(
            "Missing 'read_all' or 'read_ven_objects' scope",
        ));
    };

    trace!(
        %subscription.id,
        subscription.program_id=?subscription.content.program_id,
        client_id = user.sub,
        "subscription retrieved"
    );

    Ok(Json(subscription))
}

const CALLBACK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ECHO_RESPONSE_BYTES: usize = 1024;

/// Builder for clients to call webhook callback URLs.
/// Spec requires HTTPS URLs, timeout of 10-30s and rejects redirects
fn callback_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .https_only(true)
        .timeout(CALLBACK_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
}

#[derive(Debug)]
enum CallbackCheckError {
    Unreachable,
    ResponseError,
    Non200(#[allow(dead_code)] StatusCode), // only read through Debug when logged
    ChallengeNotMet,
    ResponseTooLarge,
}

async fn check_callback_url(url: &str, client: &Client) -> Result<(), CallbackCheckError> {
    let challenge = Uuid::new_v4().simple().to_string();
    let mut response = client
        .get(url)
        .query(&[("echo", &challenge)])
        .send()
        .await
        .map_err(|_| CallbackCheckError::Unreachable)?;

    let status = response.status();

    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| CallbackCheckError::ResponseError)?
    {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_ECHO_RESPONSE_BYTES {
            return Err(CallbackCheckError::ResponseTooLarge);
        }
    }

    let challenge_met = String::from_utf8_lossy(&body).trim() == challenge;

    match status {
        StatusCode::OK if challenge_met => Ok(()),
        StatusCode::OK => Err(CallbackCheckError::ChallengeNotMet),
        status => Err(CallbackCheckError::Non200(status)),
    }
}

pub async fn add(
    State(subscription_source): State<Arc<dyn SubscriptionCrud>>,
    State(app_state): State<AppState>,
    User(user): User,
    ValidatedJson(new_subscription): ValidatedJson<SubscriptionRequest>,
) -> Result<(StatusCode, Json<Subscription>), AppError> {
    let client_id = user.client_id()?;

    let is_valid_scope =
        user.has_scope(Scope::WriteSubscriptionsVen) || user.has_scope(Scope::WriteSubscriptionsBl);

    if !is_valid_scope {
        return Err(AppError::Forbidden("Missing 'write_subscriptions' scope"));
    }

    let webhook_callback_urls = webhook_callback_urls(&new_subscription);
    if !webhook_callback_urls.is_empty() {
        check_callback_urls(&webhook_callback_urls, &app_state.notifier.webhook_client).await?;
    }
    let subscription = subscription_source
        .create(
            NewSubscription {
                request: new_subscription,
                subscriber_scopes: Some(user.granted_scopes()),
            },
            &Some(client_id),
        )
        .await?;

    app_state.notifier.subscriptions.lock().await.insert(
        subscription.id.clone(),
        (subscription.clone(), user.granted_scopes()),
    );

    info!(
        %subscription.id,
        subscription.program_id=?subscription.content.program_id,
        client_id = user.sub,
        "resource added"
    );

    Ok((StatusCode::CREATED, Json(subscription)))
}

fn webhook_callback_urls(request: &SubscriptionRequest) -> HashSet<&str> {
    request
        .object_operations
        .iter()
        .filter_map(|object_operation| match object_operation.mechanism {
            NotificationMechanism::Webhook => object_operation.callback_url.as_deref(),
            NotificationMechanism::Websocket => None,
        })
        .collect()
}

async fn check_callback_urls(
    webhook_callback_urls: &HashSet<&str>,
    client: &Client,
) -> Result<(), AppError> {
    let mut futures = vec![];

    for url in webhook_callback_urls.iter() {
        futures.push(check_callback_url(url, client));
    }

    futures::future::try_join_all(futures)
        .await
        .map_err(|reason| {
            warn!(?reason, "webhook callback check failed");
            AppError::BadRequest("callback url verification failed")
        })?;

    Ok(())
}

pub async fn edit(
    State(subscription_source): State<Arc<dyn SubscriptionCrud>>,
    State(app_state): State<AppState>,
    Path(id): Path<SubscriptionId>,
    User(user): User,
    ValidatedJson(update): ValidatedJson<SubscriptionRequest>,
) -> AppResponse<Subscription> {
    let is_valid_scope =
        user.has_scope(Scope::WriteSubscriptionsVen) || user.has_scope(Scope::WriteSubscriptionsBl);

    if !is_valid_scope {
        return Err(AppError::Forbidden("Missing 'write_subscriptions' scope"));
    }

    let webhook_callback_urls = webhook_callback_urls(&update);
    if !webhook_callback_urls.is_empty() {
        check_callback_urls(&webhook_callback_urls, &app_state.notifier.webhook_client).await?;
    }

    let (subscription, subscriber_scopes) = if user.has_scope(Scope::WriteSubscriptionsBl) {
        // A BL can edit anyone's subscription. Only save its scopes if it owns this one,
        // otherwise its ReadAll would leak into the owner's webhook.
        let existing = subscription_source.retrieve(&id, &None).await?;
        let is_owner = existing.client_id == user.client_id()?;
        let subscriber_scopes = if is_owner {
            Some(user.granted_scopes())
        } else {
            None
        };
        let subscription = subscription_source
            .update(
                &id,
                NewSubscription {
                    request: update,
                    subscriber_scopes: subscriber_scopes.clone(),
                },
                &None,
            )
            .await?;

        (subscription, subscriber_scopes)
    } else {
        // Storage only updates a VEN's own subscription, so the editor is the owner
        let subscriber_scopes = Some(user.granted_scopes());
        let subscription = subscription_source
            .update(
                &id,
                NewSubscription {
                    request: update,
                    subscriber_scopes: Some(user.granted_scopes()),
                },
                &Some(user.client_id()?),
            )
            .await?;

        (subscription, subscriber_scopes)
    };
    let mut subscriptions = app_state.notifier.subscriptions.lock().await;
    // None means a BL edited someone else's subscription: keep the scopes already saved
    let scopes = match subscriber_scopes {
        Some(scopes) => scopes,
        None => subscriptions
            .get(&subscription.id)
            .map(|(_, scopes)| scopes.clone())
            .unwrap_or_default(),
    };

    subscriptions.insert(subscription.id.clone(), (subscription.clone(), scopes));

    info!(
        %subscription.id,
        subscription.program_id=?subscription.content.program_id,
        client_id = user.sub,
        "resource updated"
    );

    Ok(Json(subscription))
}

pub async fn delete(
    State(subscription_source): State<Arc<dyn SubscriptionCrud>>,
    State(app_state): State<AppState>,
    Path(id): Path<SubscriptionId>,
    User(user): User,
) -> AppResponse<Subscription> {
    let subscription = if user.has_scope(Scope::WriteSubscriptionsBl) {
        subscription_source.delete(&id, &None).await?
    } else if user.has_scope(Scope::WriteSubscriptionsVen) {
        subscription_source
            .delete(&id, &Some(user.client_id()?))
            .await?
    } else {
        return Err(AppError::Forbidden("Missing 'write_subscriptions' scope"));
    };

    app_state
        .notifier
        .subscriptions
        .lock()
        .await
        .remove(&subscription.id);

    info!(%id, client_id = user.sub, "deleted subscription");

    Ok(Json(subscription))
}

#[derive(Deserialize, Validate, Debug)]
#[serde(rename_all = "camelCase")]
pub struct QueryParams {
    #[serde(rename = "programID")]
    pub(crate) program_id: Option<ProgramId>,
    #[validate(length(min = 1, max = 128))]
    pub(crate) client_name: Option<String>,
    #[validate(length(min = 0, max = 6))]
    pub(crate) objects: Option<Vec<ObjectType>>,
    #[serde(default)]
    #[validate(range(min = 0))]
    pub(crate) skip: i64,
    #[validate(range(min = 1, max = 50))]
    #[serde(default = "get_50")]
    pub(crate) limit: i64,
}

fn get_50() -> i64 {
    50
}

async fn privacy_filter_object(
    object: &AnyObject,
    privacy: &dyn VenObjectPrivacy,
    client_id: &ClientId,
    claims: &Claims,
) -> Option<AnyObject> {
    if claims.has_scope(Scope::ReadAll) {
        return Some(object.clone());
    }

    match object {
        AnyObject::Program(program) => {
            if claims.has_scope(Scope::ReadTargets) {
                let targets = privacy.targets_by_client_id(client_id).await.ok()?;
                let filtered_targets: Vec<_> = program
                    .content
                    .targets
                    .iter()
                    .filter(|t| targets.contains(t))
                    .cloned()
                    .collect();
                if program.content.targets.is_empty() || !filtered_targets.is_empty() {
                    let mut filtered_program = program.clone();
                    filtered_program.content.targets = filtered_targets;
                    Some(AnyObject::Program(filtered_program))
                } else {
                    None
                }
            } else {
                None
            }
        }
        AnyObject::Report(report) => {
            if &report.client_id == client_id && claims.has_scope(Scope::ReadVenObjects) {
                Some(object.clone())
            } else {
                None
            }
        }
        AnyObject::Event(event) => {
            if claims.has_scope(Scope::ReadTargets) {
                let targets = privacy.targets_by_client_id(client_id).await.ok()?;
                let filtered_targets: Vec<_> = event
                    .content
                    .targets
                    .iter()
                    .filter(|t| targets.contains(t))
                    .cloned()
                    .collect();
                if event.content.targets.is_empty() || !filtered_targets.is_empty() {
                    let mut filtered_event = event.clone();
                    filtered_event.content.targets = filtered_targets;
                    Some(AnyObject::Event(filtered_event))
                } else {
                    None
                }
            } else {
                None
            }
        }
        AnyObject::Subscription(subscription) => {
            if &subscription.client_id == client_id && claims.has_scope(Scope::ReadVenObjects) {
                Some(object.clone())
            } else {
                None
            }
        }
        AnyObject::Ven(ven) => {
            if &ven.content.client_id == client_id && claims.has_scope(Scope::ReadVenObjects) {
                Some(object.clone())
            } else {
                None
            }
        }
        AnyObject::Resource(resource) => {
            if &resource.client_id == client_id && claims.has_scope(Scope::ReadVenObjects) {
                Some(object.clone())
            } else {
                None
            }
        }
        AnyObject::ResourceGroup(resourcegroup) => {
            if claims.has_scope(Scope::ReadVenObjects)
                && privacy
                    .resource_group_visible_for_client(client_id, &resourcegroup.id)
                    .await
                    .unwrap_or_default()
            {
                Some(object.clone())
            } else {
                None
            }
        }
    }
}

pub(crate) async fn notify(
    ven_source: &dyn VenCrud,
    event_source: &dyn EventCrud,
    privacy: &dyn VenObjectPrivacy,
    notifier_state: &NotifierState,
    operation: Operation,
    object: AnyObject,
) {
    let uuid: Identifier = Uuid::new_v7(uuid::Timestamp::now(
        &*notifier_state.uuidv7_context.lock().await,
    ))
    .to_string()
    .parse()
    .expect("uuid should always be a valid identifier");

    let event_program_id;
    let target_program_id = match &object {
        AnyObject::Program(program) => Some(&program.id),
        AnyObject::Report(report) => {
            if let Ok(event) = event_source.retrieve(&report.content.event_id, &None).await {
                event_program_id = event.content.program_id;
                Some(&event_program_id)
            } else {
                None
            }
        }
        AnyObject::Event(event) => Some(&event.content.program_id),
        AnyObject::Subscription(_)
        | AnyObject::Ven(_)
        | AnyObject::Resource(_)
        | AnyObject::ResourceGroup(_) => None,
    };

    trace!(id = %object.id(), object = ?object, "notify {operation:?}");

    notify_mqtt(
        ven_source,
        privacy,
        notifier_state,
        Notification {
            id: uuid.clone(),
            operation,
            object: object.clone(),
        },
    )
    .await;

    for (subscription, scopes) in notifier_state.subscriptions.lock().await.values() {
        let program_id = subscription.content.program_id.as_ref();

        for object_operation in &subscription.content.object_operations {
            if !object_operation.operations.contains(&operation)
                || !object_operation.objects.contains(&object.kind())
                || (program_id.is_some() && program_id != target_program_id)
            {
                continue;
            }

            match object_operation.mechanism {
                NotificationMechanism::Websocket => {
                    if let Some((tx, claims)) = notifier_state
                        .websockets
                        .lock()
                        .await
                        .get(&subscription.client_id)
                        && let Some(object) =
                            privacy_filter_object(&object, privacy, &subscription.client_id, claims)
                                .await
                    {
                        let _ = tx.send(Notification {
                            id: uuid.clone(),
                            operation,
                            object: object.clone(),
                        });
                    }
                }
                NotificationMechanism::Webhook => {
                    let claims =
                        Claims::for_webhook_subscriber(&subscription.client_id, scopes.clone());

                    if let Some(url) = &object_operation.callback_url
                        && let Some(object) = privacy_filter_object(
                            &object,
                            privacy,
                            &subscription.client_id,
                            &claims,
                        )
                        .await
                    {
                        let client = notifier_state.webhook_client.clone();
                        tokio::spawn(notify_webhook(
                            client,
                            url.clone(),
                            object_operation.bearer_token.clone(),
                            Notification {
                                id: uuid.clone(),
                                operation,
                                object,
                            },
                        ));
                    }
                }
            }
        }
    }
}

async fn publish_mqtt_push(
    mqtt_state: &MqttState,
    notification: Vec<u8>,
    push_notification: Vec<u8>,
    topic: &str,
) {
    if let Err(err) = mqtt_state
        .client
        .publish(paho_mqtt::Message::new(
            format!("{}{}", mqtt_state.topic_prefix, topic),
            notification,
            QoS::AtMostOnce,
        ))
        .await
    {
        tracing::warn!(
            topic = format!("{}{}", mqtt_state.topic_prefix, topic),
            "Could not send mqtt notification: {}",
            err
        )
    }
    if let Err(err) = mqtt_state
        .client
        .publish(paho_mqtt::Message::new(
            format!("{}push/{}", mqtt_state.topic_prefix, topic),
            push_notification,
            QoS::AtMostOnce,
        ))
        .await
    {
        tracing::warn!(
            topic = format!("{}push/{}", mqtt_state.topic_prefix, topic),
            "Could not send mqtt notification: {}",
            err
        )
    }
}

async fn publish_mqtt_push_by_targets(
    ven_source: &dyn VenCrud,
    privacy: &dyn VenObjectPrivacy,
    mqtt_state: &MqttState,
    notification: &Notification,
    push_notification: Vec<u8>,
    topic: &str,
) {
    if let Ok(vens) = ven_source
        .retrieve_all(
            &super::ven::QueryParams {
                ven_name: None,
                targets: crate::api::TargetQueryParams(None),
                skip: 0,
                limit: i64::MAX,
            },
            &None,
        )
        .await
    {
        for ven in vens {
            if let Some(object) = privacy_filter_object(
                &notification.object,
                privacy,
                &ven.content.client_id,
                &Claims::temporary_claims_for_mqtt_ven(&ven),
            )
            .await
            {
                publish_mqtt_push(
                    mqtt_state,
                    serde_json::to_vec(&Notification {
                        id: notification.id.clone(),
                        operation: notification.operation,
                        object,
                    })
                    .unwrap(),
                    push_notification.clone(),
                    &format!("vens/{}/{}", ven.id, topic),
                )
                .await;
            }
        }
    }
}

async fn notify_webhook(
    client: Client,
    url: String,
    bearer_token: Option<String>,
    notification: Notification,
) {
    let mut request = client.post(&url).json(&notification);
    if let Some(token) = &bearer_token {
        request = request.bearer_auth(token);
    }
    match request.send().await {
        Ok(response) if response.status() == StatusCode::OK => {}
        Ok(response) => {
            warn!(url, status=%response.status(), "webhook callback rejected the notification")
        }
        Err(error) => warn!(url, error=%error,  "error on request to webhook callback"),
    }
}

async fn notify_mqtt(
    ven_source: &dyn VenCrud,
    privacy: &dyn VenObjectPrivacy,
    notifier_state: &NotifierState,
    notification: Notification,
) {
    let notification_date_time = Utc::now();
    let operation_str = match notification.operation {
        Operation::Create => "create",
        Operation::Update => "update",
        Operation::Delete => "delete",
    };

    if let Some(mqtt_state) = &notifier_state.mqtt_state {
        let mqtt_notification = serde_json::to_vec(&notification).unwrap();
        let mqtt_push_notification = serde_json::to_vec(&MqttPushNotification {
            id: notification.object.id(),
            notification_id: notification.id.clone(),
            object_type: notification.object.kind(),
            operation: notification.operation,
            notification_date_time,
        })
        .unwrap();

        match notification.object {
            AnyObject::Ven(ven) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("vens/{operation_str}"),
                )
                .await;
                if notification.operation != Operation::Create {
                    publish_mqtt_push(
                        mqtt_state,
                        mqtt_notification,
                        mqtt_push_notification,
                        &format!("vens/{}/{operation_str}", ven.id),
                    )
                    .await;
                }
            }
            AnyObject::Resource(resource) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("resources/{operation_str}"),
                )
                .await;
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("vens/{}/resources/{operation_str}", resource.content.ven_id),
                )
                .await;
            }
            AnyObject::ResourceGroup(_) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("resource_groups/{operation_str}"),
                )
                .await;
                publish_mqtt_push_by_targets(
                    ven_source,
                    privacy,
                    mqtt_state,
                    &notification,
                    mqtt_push_notification,
                    &format!("resource_groups/{operation_str}"),
                )
                .await;
            }
            AnyObject::Program(ref program) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("programs/{}/{operation_str}", program.id),
                )
                .await;
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("programs/{operation_str}"),
                )
                .await;
                publish_mqtt_push_by_targets(
                    ven_source,
                    privacy,
                    mqtt_state,
                    &notification,
                    mqtt_push_notification,
                    &format!("programs/{operation_str}"),
                )
                .await;
            }
            AnyObject::Event(ref event) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!(
                        "events/program/{}/{operation_str}",
                        event.content.program_id
                    ),
                )
                .await;
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("events/{operation_str}"),
                )
                .await;
                publish_mqtt_push_by_targets(
                    ven_source,
                    privacy,
                    mqtt_state,
                    &notification,
                    mqtt_push_notification,
                    &format!("events/{operation_str}"),
                )
                .await;
            }
            AnyObject::Report(_) => {
                publish_mqtt_push(
                    mqtt_state,
                    mqtt_notification.clone(),
                    mqtt_push_notification.clone(),
                    &format!("reports/{operation_str}"),
                )
                .await;
            }
            AnyObject::Subscription(_) => {}
        }
    }
}

pub(crate) async fn notifier_get(
    State(notifier_state): State<Arc<NotifierState>>,
    User(_): User,
) -> Result<Json<NotifiersResponse>, AppError> {
    Ok(Json(NotifiersResponse {
        websocket: cfg!(feature = "websockets"),
        mqtt: notifier_state
            .mqtt_state
            .as_ref()
            .map(|mqtt_state| MqttNotifierBindingObject {
                uris: vec![mqtt_state.advertise_url.clone()],
                serialization: SerializationType::Json,
                authentication: MqttNotifierAuthentication::Oauth2BearerToken {
                    username: "{clientID}".to_owned(),
                },
            }),
        push_mqtt: notifier_state
            .mqtt_state
            .as_ref()
            .map(|mqtt_state| MqttNotifierBindingObject {
                uris: vec![mqtt_state.advertise_url.clone()],
                serialization: SerializationType::Json,
                authentication: MqttNotifierAuthentication::Oauth2BearerToken {
                    username: "{clientID}".to_owned(),
                },
            }),
        // The OpenADR spec currently requires this to always be true
        webhook: true,
    }))
}

#[cfg(feature = "websockets")]
pub(crate) async fn notifier_websocket_get(
    State(notifier_state): State<Arc<NotifierState>>,
    User(user): User,
    ws: WebSocketUpgrade,
) -> Result<Response, AppError> {
    let client_id = user.client_id()?;

    let mut websockets = notifier_state.websockets.lock().await;
    if websockets.contains_key(&client_id) {
        // FIXME close existing connection instead
        return Err(AppError::Conflict(
            "websocket connection already open".to_owned(),
            None,
        ));
    }
    let (tx, mut rx) = mpsc::unbounded_channel(); // FIXME use bounded channel
    websockets.insert(client_id.clone(), (tx, user));
    drop(websockets);

    Ok(ws.on_upgrade(|mut socket| async move {
        while let Some(msg) = rx.recv().await {
            if socket
                .send(Message::Text(serde_json::to_string(&msg).unwrap().into()))
                .await
                .is_err()
            {
                break;
            }
        }
        notifier_state.websockets.lock().await.remove(&client_id);
    }))
}

pub(crate) fn mqtt_notifier() -> axum::Router<AppState> {
    axum::Router::new()
        // Public routes
        .route("/topics/programs", mqtt_route_public("programs/", true))
        .route("/topics/events", mqtt_route_public("events/", true))
        //
        // BL-only routes
        .route("/topics/reports", mqtt_route_bl("reports/", true))
        //.route("/topics/subscriptions", mqtt_route_bl("subscriptions/", true))
        .route("/topics/vens", mqtt_route_bl("vens/", true))
        .route("/topics/resources", mqtt_route_bl("resources/", true))
        .route(
            "/topics/resource_groups",
            mqtt_route_bl("resource_groups/", true),
        )
        .route(
            "/topics/programs/{program_id}",
            mqtt_route_bl_by_program_id("programs/", false),
        )
        .route(
            "/topics/programs/{program_id}/events",
            mqtt_route_bl_by_program_id("events/program/", true),
        )
        //
        // per-VEN routes
        .route("/topics/vens/{ven_id}", mqtt_route_by_ven_id("", false))
        .route(
            "/topics/vens/{ven_id}/events",
            mqtt_route_by_ven_id("events/", true),
        )
        .route(
            "/topics/vens/{ven_id}/programs",
            mqtt_route_by_ven_id("programs/", true),
        )
        .route(
            "/topics/vens/{ven_id}/resources",
            mqtt_route_by_ven_id("resources/", true),
        )
        .route(
            "/topics/vens/{ven_id}/resource_groups",
            mqtt_route_by_ven_id("resource_groups/", true),
        )
}

pub(crate) fn push_mqtt_notifier() -> axum::Router<AppState> {
    axum::Router::new()
        // Public routes
        .route(
            "/topics/programs",
            mqtt_route_public("push/programs/", true),
        )
        .route("/topics/events", mqtt_route_public("push/events/", true))
        //
        // BL-only routes
        .route("/topics/reports", mqtt_route_bl("push/reports/", true))
        //.route("/topics/subscriptions", mqtt_route_bl("push/subscriptions/", true))
        .route("/topics/vens", mqtt_route_bl("push/vens/", true))
        .route("/topics/resources", mqtt_route_bl("push/resources/", true))
        .route(
            "/topics/resource_groups",
            mqtt_route_bl("push/resource_groups/", true),
        )
        .route(
            "/topics/programs/{program_id}",
            mqtt_route_bl_by_program_id("push/programs/", false),
        )
        .route(
            "/topics/programs/{program_id}/events",
            mqtt_route_bl_by_program_id("push/events/program/", true),
        )
        //
        // per-VEN routes
        .route(
            "/topics/vens/{ven_id}",
            mqtt_route_by_ven_id("push/", false),
        )
        .route(
            "/topics/vens/{ven_id}/events",
            mqtt_route_by_ven_id("push/events/", true),
        )
        .route(
            "/topics/vens/{ven_id}/programs",
            mqtt_route_by_ven_id("push/programs/", true),
        )
        .route(
            "/topics/vens/{ven_id}/resources",
            mqtt_route_by_ven_id("push/resources/", true),
        )
        .route(
            "/topics/vens/{ven_id}/resource_groups",
            mqtt_route_by_ven_id("push/resource_groups/", true),
        )
}

fn mqtt_route_public(
    base_topic: &'static str,
    subscribe_create: bool,
) -> MethodRouter<AppState, Infallible> {
    axum::routing::get(
        move |State(notifier_state): State<Arc<NotifierState>>| async move {
            match &notifier_state.mqtt_state {
                Some(mqtt_state) => {
                    let prefix = &mqtt_state.topic_prefix;
                    Ok(Json(NotifierTopicsResponse {
                        topics: NotifierOperationsTopics {
                            create: subscribe_create
                                .then_some(format!("{prefix}{base_topic}create")),
                            update: format!("{prefix}{base_topic}update"),
                            delete: format!("{prefix}{base_topic}delete"),
                            all: Some(format!("{prefix}{base_topic}+")),
                        },
                    }))
                }
                None => Err(AppError::NotFound),
            }
        },
    )
}

fn mqtt_route_bl(
    base_topic: &'static str,
    subscribe_create: bool,
) -> MethodRouter<AppState, Infallible> {
    axum::routing::get(
        move |State(notifier_state): State<Arc<NotifierState>>| async move {
            // We deliberately do not do access control here since these topic
            // paths are completely predictable anyway. Therefore, doing access
            // control can only create the false impression that hiding the
            // names of these topics provides a level of security which is not
            // real.
            match &notifier_state.mqtt_state {
                Some(mqtt_state) => {
                    let prefix = &mqtt_state.topic_prefix;
                    Ok(Json(NotifierTopicsResponse {
                        topics: NotifierOperationsTopics {
                            create: subscribe_create
                                .then_some(format!("{prefix}{base_topic}create")),
                            update: format!("{prefix}{base_topic}update"),
                            delete: format!("{prefix}{base_topic}delete"),
                            all: Some(format!("{prefix}{base_topic}+")),
                        },
                    }))
                }
                None => Err(AppError::NotFound),
            }
        },
    )
}

fn mqtt_route_bl_by_program_id(
    base_topic: &'static str,
    subscribe_create: bool,
) -> MethodRouter<AppState, Infallible> {
    axum::routing::get(
        move |State(notifier_state): State<Arc<NotifierState>>, Path(program_id): Path<String>| async move {
            // We deliberately do not do access control here since these topic
            // paths are completely predictable anyway. Therefore, doing access
            // control can only create the false impression that hiding the
            // names of these topics provides a level of security which is not
            // real.
            match &notifier_state.mqtt_state {
                Some(mqtt_state) => {
                    let prefix = &mqtt_state.topic_prefix;
                    Ok(Json(NotifierTopicsResponse {
                        topics: NotifierOperationsTopics {
                            create: subscribe_create
                                .then_some(format!("{prefix}{base_topic}{program_id}/create")),
                            update: format!("{prefix}{base_topic}{program_id}/update"),
                            delete: format!("{prefix}{base_topic}{program_id}/delete"),
                            all: Some(format!("{prefix}{base_topic}{program_id}/+")),
                        },
                    }))
                }
                None => Err(AppError::NotFound),
            }
        },
    )
}

fn mqtt_route_by_ven_id(
    base_topic: &'static str,
    subscribe_create: bool,
) -> MethodRouter<AppState, Infallible> {
    axum::routing::get(
        move |State(notifier_state): State<Arc<NotifierState>>, Path(ven_id): Path<String>| async move {
            // We deliberately do not do access control here since these topic
            // paths are completely predictable anyway. Therefore, doing access
            // control can only create the false impression that hiding the
            // names of these topics provides a level of security which is not
            // real.
            match &notifier_state.mqtt_state {
                Some(mqtt_state) => {
                    let prefix = &mqtt_state.topic_prefix;
                    Ok(Json(NotifierTopicsResponse {
                        topics: NotifierOperationsTopics {
                            create: subscribe_create
                                .then_some(format!("{prefix}{base_topic}vens/{ven_id}/create")),
                            update: format!("{prefix}{base_topic}vens/{ven_id}/update"),
                            delete: format!("{prefix}{base_topic}vens/{ven_id}/delete"),
                            all: Some(format!("{prefix}{base_topic}vens/{ven_id}/+")),
                        },
                    }))
                }
                None => Err(AppError::NotFound),
            }
        },
    )
}

#[cfg(test)]
mod test {
    use std::{
        collections::{BTreeSet, HashMap},
        net::{Ipv4Addr, SocketAddr},
        sync::Arc,
        time::Duration,
    };

    use async_trait::async_trait;
    use axum::body::Body;
    use chrono::DateTime;
    use openleadr_wire::{
        ClientId, Event, ObjectType, Program, Report, Ven,
        event::{EventId, EventRequest, Priority},
        problem::Problem,
        program::ProgramRequest,
        report::ReportRequest,
        resource::{BlResourceRequest, Resource, ResourceRequest},
        resource_group::ResourceGroupId,
        subscription::{
            AnyObject, MqttPushNotification, Notification, NotificationMechanism, Operation,
            Subscription, SubscriptionObjectOperation, SubscriptionRequest,
        },
        target::Target,
        ven::{BlVenRequest, VenId, VenRequest},
    };
    use paho_mqtt::QoS;
    use reqwest::{Method, StatusCode, header::AUTHORIZATION};
    use sqlx::PgPool;
    use tokio::{
        net::TcpListener,
        sync::{
            Mutex,
            mpsc::{UnboundedReceiver, unbounded_channel},
        },
    };
    use uuid::ContextV7;

    use crate::{
        api::{
            self,
            subscription::{
                CallbackCheckError, MAX_ECHO_RESPONSE_BYTES, NotifierState,
                callback_client_builder, check_callback_url, notify, notify_webhook,
                privacy_filter_object,
            },
            test::ApiTest,
        },
        data_source::{Crud, DataSource, EventCrud, PostgresStorage, VenCrud, VenObjectPrivacy},
        error::AppError,
        jwt::{Claims, Scope},
    };

    struct TestVenObjectPrivacyTargets;

    #[async_trait]
    impl VenObjectPrivacy for TestVenObjectPrivacyTargets {
        async fn targets_by_client_id(
            &self,
            client_id: &ClientId,
        ) -> Result<Vec<Target>, AppError> {
            assert_eq!(client_id, &"test_client_id".parse::<ClientId>().unwrap());
            Ok(vec!["test_target_1".parse().unwrap()])
        }

        async fn resource_group_visible_for_client(
            &self,
            _client_id: &ClientId,
            _resource_group_id: &ResourceGroupId,
        ) -> Result<bool, AppError> {
            unimplemented!()
        }

        async fn ven_id_by_client_id(
            &self,
            _client_id: &ClientId,
        ) -> Result<Option<VenId>, AppError> {
            unimplemented!()
        }
    }

    struct TestVenObjectPrivacyNoCallExpected;

    #[async_trait]
    impl VenObjectPrivacy for TestVenObjectPrivacyNoCallExpected {
        async fn targets_by_client_id(
            &self,
            _client_id: &ClientId,
        ) -> Result<Vec<Target>, AppError> {
            unimplemented!()
        }

        async fn resource_group_visible_for_client(
            &self,
            _client_id: &ClientId,
            _resource_group_id: &ResourceGroupId,
        ) -> Result<bool, AppError> {
            unimplemented!()
        }

        async fn ven_id_by_client_id(
            &self,
            _client_id: &ClientId,
        ) -> Result<Option<VenId>, AppError> {
            unimplemented!()
        }
    }

    struct TestEventCrud;

    #[async_trait]
    impl Crud for TestEventCrud {
        type Type = Event;
        type Id = EventId;
        type NewType = EventRequest;
        type Error = AppError;
        type Filter = api::event::QueryParams;
        type PermissionFilter = Option<ClientId>;

        async fn create(
            &self,
            _new: Self::NewType,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn retrieve(
            &self,
            _id: &Self::Id,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn retrieve_all(
            &self,
            _filter: &Self::Filter,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Vec<Self::Type>, Self::Error> {
            unimplemented!()
        }
        async fn update(
            &self,
            _id: &Self::Id,
            _new: Self::NewType,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn delete(
            &self,
            _id: &Self::Id,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
    }

    impl EventCrud for TestEventCrud {}

    struct TestVenCrud;

    #[async_trait]
    impl Crud for TestVenCrud {
        type Type = Ven;
        type Id = VenId;
        type NewType = BlVenRequest;
        type Error = AppError;
        type Filter = api::ven::QueryParams;
        type PermissionFilter = Option<ClientId>;

        async fn create(
            &self,
            _new: Self::NewType,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn retrieve(
            &self,
            _id: &Self::Id,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn retrieve_all(
            &self,
            _filter: &Self::Filter,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Vec<Self::Type>, Self::Error> {
            unimplemented!()
        }
        async fn update(
            &self,
            _id: &Self::Id,
            _new: Self::NewType,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
        async fn delete(
            &self,
            _id: &Self::Id,
            _permission_filter: &Self::PermissionFilter,
        ) -> Result<Self::Type, Self::Error> {
            unimplemented!()
        }
    }

    impl VenCrud for TestVenCrud {}

    #[tokio::test]
    async fn subscription_filtering() {
        let (test_client_a_tx, mut test_client_a_rx) = unbounded_channel();
        let (test_client_b_tx, mut test_client_b_rx) = unbounded_channel();
        let (test_client_c_tx, mut test_client_c_rx) = unbounded_channel();
        let websockets = HashMap::from([
            (
                "test_client_a".parse().unwrap(),
                (test_client_a_tx, Claims::from_scopes(vec![Scope::ReadAll])),
            ),
            (
                "test_client_id".parse().unwrap(),
                (
                    test_client_b_tx,
                    Claims::from_scopes(vec![Scope::ReadVenObjects, Scope::ReadTargets]),
                ),
            ),
            (
                "test_client_c".parse().unwrap(),
                (test_client_c_tx, Claims::from_scopes(vec![Scope::ReadAll])),
            ),
        ]);

        let subscription_1 = Subscription {
            id: "subscription_1".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id: "test_client_a".parse().unwrap(),
            content: SubscriptionRequest {
                client_name: "subscription 1".into(),
                program_id: None,
                object_operations: vec![SubscriptionObjectOperation {
                    objects: vec![ObjectType::Event],
                    operations: vec![Operation::Create],
                    mechanism: NotificationMechanism::Websocket,
                    callback_url: None,
                    bearer_token: None,
                }],
            },
        };

        let subscription_2 = Subscription {
            id: "subscription_2".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id: "test_client_id".parse().unwrap(),
            content: SubscriptionRequest {
                client_name: "subscription 2".into(),
                program_id: None,
                object_operations: vec![SubscriptionObjectOperation {
                    objects: vec![ObjectType::Event],
                    operations: vec![Operation::Create, Operation::Delete],
                    mechanism: NotificationMechanism::Websocket,
                    callback_url: None,
                    bearer_token: None,
                }],
            },
        };

        let subscription_3 = Subscription {
            id: "subscription_3".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id: "test_client_c".parse().unwrap(),
            content: SubscriptionRequest {
                client_name: "subscription 3".into(),
                program_id: Some("program_2".parse().unwrap()),
                object_operations: vec![SubscriptionObjectOperation {
                    objects: vec![ObjectType::Event],
                    operations: vec![Operation::Create],
                    mechanism: NotificationMechanism::Websocket,
                    callback_url: None,
                    bearer_token: None,
                }],
            },
        };

        let subscriptions = HashMap::from([
            ("subscription_1".parse().unwrap(), (subscription_1, vec![])),
            ("subscription_2".parse().unwrap(), (subscription_2, vec![])),
            ("subscription_3".parse().unwrap(), (subscription_3, vec![])),
        ]);

        let state = NotifierState {
            uuidv7_context: Arc::new(Mutex::new(ContextV7::new())),
            websockets: Mutex::new(websockets),
            subscriptions: Mutex::new(subscriptions),
            mqtt_state: None,
            webhook_client: callback_client_builder().https_only(false).build().unwrap(),
        };

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            AnyObject::Event(Event {
                id: "test_event_1".parse().unwrap(),
                created_date_time: DateTime::from_timestamp_nanos(15_000_000),
                modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
                content: EventRequest {
                    program_id: "program_1".parse().unwrap(),
                    event_name: None,
                    duration: None,
                    priority: Priority::MIN,
                    targets: vec!["test_target_1".parse().unwrap()],
                    report_descriptors: None,
                    payload_descriptors: None,
                    interval_period: None,
                    intervals: None,
                },
            }),
        )
        .await;

        assert!(test_client_a_rx.try_recv().is_ok());
        assert!(test_client_a_rx.try_recv().is_err());
        assert!(test_client_b_rx.try_recv().is_ok());
        assert!(test_client_b_rx.try_recv().is_err());
        assert!(test_client_c_rx.try_recv().is_err());

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            AnyObject::Event(Event {
                id: "test_event_2".parse().unwrap(),
                created_date_time: DateTime::from_timestamp_nanos(15_000_000),
                modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
                content: EventRequest {
                    program_id: "program_2".parse().unwrap(),
                    event_name: None,
                    duration: None,
                    priority: Priority::MIN,
                    targets: vec!["test_target_2".parse().unwrap()],
                    report_descriptors: None,
                    payload_descriptors: None,
                    interval_period: None,
                    intervals: None,
                },
            }),
        )
        .await;

        assert!(test_client_a_rx.try_recv().is_ok());
        assert!(test_client_a_rx.try_recv().is_err());
        assert!(test_client_b_rx.try_recv().is_err());
        assert!(test_client_c_rx.try_recv().is_ok());
        assert!(test_client_c_rx.try_recv().is_err());

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Delete,
            AnyObject::Event(Event {
                id: "test_event_1".parse().unwrap(),
                created_date_time: DateTime::from_timestamp_nanos(15_000_000),
                modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
                content: EventRequest {
                    program_id: "program_1".parse().unwrap(),
                    event_name: None,
                    duration: None,
                    priority: Priority::MIN,
                    targets: vec!["test_target_1".parse().unwrap()],
                    report_descriptors: None,
                    payload_descriptors: None,
                    interval_period: None,
                    intervals: None,
                },
            }),
        )
        .await;

        assert!(test_client_a_rx.try_recv().is_err());
        assert!(test_client_b_rx.try_recv().is_ok());
        assert!(test_client_b_rx.try_recv().is_err());
        assert!(test_client_c_rx.try_recv().is_err());
    }

    #[cfg(feature = "websockets")]
    #[sqlx::test(fixtures("vens", "programs", "events"))]
    async fn websocket_end_to_end(db: PgPool) {
        use futures::StreamExt;
        use tokio_tungstenite::{
            connect_async,
            tungstenite::{ClientRequestBuilder, Message},
        };

        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![
                Scope::WriteReportsVen,
                Scope::WriteSubscriptionsBl,
                Scope::ReadAll,
            ],
        )
        .await;

        let (status, _) = server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(r#"{"clientName": "ven-1-name", "programID": "program-1", "objectOperations": [{"objects": ["REPORT"], "operations": ["CREATE"], "mechanism": "WEBSOCKET"}]}"#),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);

        let (token, addr, handle) = server.run().await;
        let request = ClientRequestBuilder::new(
            format!("ws://localhost:{}/notifiers/ws", addr.port())
                .parse()
                .unwrap(),
        )
        .with_header("Authorization", format!("Bearer {token}"));
        let (mut client_socket, _) = connect_async(request).await.unwrap();

        let (status, _) = server
            .request::<Report>(
                Method::POST,
                "/reports",
                Body::from(
                    r#"{"eventID": "event-1", "clientName": "report-1-name", "resources": []}"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);

        let Message::Text(notification) = client_socket.next().await.unwrap().unwrap() else {
            panic!("Unexpected message type");
        };

        let notification: Notification = serde_json::from_str(&notification).unwrap();

        assert_eq!(notification.operation, Operation::Create);

        client_socket.close(None).await.ok();

        handle.abort();
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_events() {
        let object = AnyObject::Event(Event {
            id: "event_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_id".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec![
                    "test_target_1".parse().unwrap(),
                    "test_target_2".parse().unwrap(),
                ],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });
        let no_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scopes_result.is_none());
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        let Some(AnyObject::Event(ven_scopes_event)) = ven_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            ven_scopes_event.content.targets,
            vec!["test_target_1".parse().unwrap()]
        );
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Event(bl_scopes_event)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scopes_event.content.targets,
            vec![
                "test_target_1".parse().unwrap(),
                "test_target_2".parse().unwrap()
            ]
        );

        let object = AnyObject::Event(Event {
            id: "event_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_id".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec!["test_target_2".parse().unwrap()],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        assert!(ven_scopes_result.is_none());
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Event(bl_scopes_event)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scopes_event.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );

        let object = AnyObject::Event(Event {
            id: "event_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_id".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec![],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        let Some(AnyObject::Event(ven_scopes_event)) = ven_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(ven_scopes_event.content.targets, vec![]);
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Event(bl_scopes_event)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(bl_scopes_event.content.targets, vec![]);
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_programs() {
        let object = AnyObject::Program(Program {
            id: "program_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: ProgramRequest {
                program_name: "Test Program".into(),
                interval_period: None,
                program_descriptions: None,
                payload_descriptors: None,
                attributes: None,
                targets: vec![
                    "test_target_1".parse().unwrap(),
                    "test_target_2".parse().unwrap(),
                ],
            },
        });
        let no_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scopes_result.is_none());
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        let Some(AnyObject::Program(ven_scopes_program)) = ven_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            ven_scopes_program.content.targets,
            vec!["test_target_1".parse().unwrap()]
        );
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Program(bl_scopes_program)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scopes_program.content.targets,
            vec![
                "test_target_1".parse().unwrap(),
                "test_target_2".parse().unwrap()
            ]
        );

        let object = AnyObject::Program(Program {
            id: "program_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: ProgramRequest {
                program_name: "Test Program".into(),
                interval_period: None,
                program_descriptions: None,
                payload_descriptors: None,
                attributes: None,
                targets: vec!["test_target_2".parse().unwrap()],
            },
        });
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        assert!(ven_scopes_result.is_none());
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Program(bl_scopes_program)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scopes_program.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );

        let object = AnyObject::Program(Program {
            id: "program_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: ProgramRequest {
                program_name: "Test Program".into(),
                interval_period: None,
                program_descriptions: None,
                payload_descriptors: None,
                attributes: None,
                targets: vec![],
            },
        });
        let ven_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadTargets]),
        )
        .await;
        let Some(AnyObject::Program(ven_scopes_program)) = ven_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(ven_scopes_program.content.targets, vec![]);
        let bl_scopes_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyTargets,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Program(bl_scopes_program)) = bl_scopes_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(bl_scopes_program.content.targets, vec![]);
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_report() {
        let object = AnyObject::Report(Report {
            id: "report_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: ReportRequest {
                event_id: "event_id".parse().unwrap(),
                client_name: "client_reporting_name".into(),
                report_name: None,
                payload_descriptors: None,
                resources: vec![],
            },
            client_id: "test_client_id".parse().unwrap(),
        });
        let no_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scope_result.is_none());
        let ven_scope_wrong_client_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_wrong_client_result.is_none());
        let ven_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_result.is_some());
        let bl_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        assert!(bl_scope_result.is_some());
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_resource() {
        let object = AnyObject::Resource(Resource {
            id: "report_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id: "test_client_id".parse().unwrap(),
            content: BlResourceRequest {
                targets: vec!["test_target_2".parse().unwrap()],
                resource_name: "resource_name".into(),
                ven_id: "ven_id".parse().unwrap(),
                attributes: None,
            },
        });
        let no_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scope_result.is_none());
        let ven_scope_wrong_client_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_wrong_client_result.is_none());
        let ven_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        let Some(AnyObject::Resource(ven_scope_resource)) = ven_scope_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            ven_scope_resource.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );
        let bl_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Resource(bl_scope_resource)) = bl_scope_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scope_resource.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_subscription() {
        let object = AnyObject::Subscription(Subscription {
            id: "report_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id: "test_client_id".parse().unwrap(),
            content: SubscriptionRequest {
                client_name: "client name".into(),
                program_id: None,
                object_operations: vec![],
            },
        });
        let no_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scope_result.is_none());
        let ven_scope_wrong_client_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_wrong_client_result.is_none());
        let ven_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_result.is_some());
        let bl_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        assert!(bl_scope_result.is_some());
    }

    #[tokio::test]
    async fn privacy_filter_object_filters_ven() {
        let object = AnyObject::Ven(Ven {
            id: "report_id".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: BlVenRequest {
                client_id: "test_client_id".parse().unwrap(),
                targets: vec!["test_target_2".parse().unwrap()],
                ven_name: "ven name".into(),
                attributes: None,
            },
        });
        let no_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![]),
        )
        .await;
        assert!(no_scope_result.is_none());
        let ven_scope_wrong_client_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"other_test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        assert!(ven_scope_wrong_client_result.is_none());
        let ven_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadVenObjects]),
        )
        .await;
        let Some(AnyObject::Ven(ven_scope_ven)) = ven_scope_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            ven_scope_ven.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );
        let bl_scope_result = privacy_filter_object(
            &object,
            &TestVenObjectPrivacyNoCallExpected,
            &"test_client_id".parse().unwrap(),
            &Claims::from_scopes(vec![Scope::ReadAll]),
        )
        .await;
        let Some(AnyObject::Ven(bl_scope_ven)) = bl_scope_result else {
            panic!("Unexpected result from filter.");
        };
        assert_eq!(
            bl_scope_ven.content.targets,
            vec!["test_target_2".parse().unwrap()]
        );
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn empty_object_operations_not_allowed(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsBl, Scope::ReadAll],
        )
        .await;

        let (status, _) = server
            .request::<Problem>(
                Method::POST,
                "/subscriptions",
                Body::from(r#"{"clientName": "ven-1-name", "objectOperations": []}"#),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn bl_can_add_subscription(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsBl, Scope::ReadAll],
        )
        .await;

        let new_subscription = r#"{
            "clientName": "myClient",
            "programID": "program-1",
            "objectOperations": [{
                "mechanism": "WEBSOCKET",
                "operations": ["CREATE"],
                "objects": ["EVENT"]
            }]
        }"#;
        let (status, subscription) = server
            .request::<Subscription>(Method::POST, "/subscriptions", Body::from(new_subscription))
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(subscription.client_id.as_str(), "ven-1-client-id");
        assert_eq!(
            subscription.content,
            serde_json::from_str::<SubscriptionRequest>(new_subscription).unwrap()
        );

        let (status, retrieved) = server
            .request::<Subscription>(
                Method::GET,
                &format!("/subscriptions/{}", subscription.id),
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retrieved, subscription);
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn ven_can_add_subscription(db: PgPool) {
        let server = ApiTest::new(db, "ven-1-client-id", vec![Scope::WriteSubscriptionsVen]).await;

        let (status, subscription) = server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE"],
                            "objects": ["EVENT"]
                        }]
                    }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(subscription.client_id.as_str(), "ven-1-client-id");
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn cannot_add_subscription_without_correct_scope(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            Scope::all()
                .into_iter()
                .filter(|s| {
                    !(*s == Scope::WriteSubscriptionsBl || *s == Scope::WriteSubscriptionsVen)
                })
                .collect(),
        )
        .await;

        let (status, problem) = server
            .request::<Problem>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE"],
                            "objects": ["EVENT"]
                        }]
                    }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            problem.detail.as_deref(),
            Some("Missing 'write_subscriptions' scope")
        );
        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(Method::GET, "/subscriptions", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(subscriptions.is_empty());
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn get_many(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsBl, Scope::ReadAll],
        )
        .await;

        let (status, _) = server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE", "UPDATE"],
                            "objects": ["EVENT", "PROGRAM"]
                        }]
                    }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);

        let (status, _) = server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "programId": "PROGRAM-100",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE", "UPDATE"],
                            "objects": ["EVENT", "RESOURCE"]
                        }]
                    }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(Method::GET, "/subscriptions", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscriptions.len(), 2);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(
                Method::GET,
                "/subscriptions?objects=EVENT",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscriptions.len(), 2);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(
                Method::GET,
                "/subscriptions?objects=RESOURCE",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscriptions.len(), 1);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(
                Method::GET,
                "/subscriptions?objects=REPORT",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscriptions.len(), 0);

        let (status, _) = server
            .request::<Problem>(Method::GET, "/subscriptions?objects=INVALID", Body::empty())
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(
                Method::GET,
                "/subscriptions?programID=PROGRAM-100",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        // subscriptions without program id filter also match
        assert_eq!(subscriptions.len(), 2);

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(
                Method::GET,
                "/subscriptions?programID=PROGRAM-999999",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscriptions.len(), 2);
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn get_many_multiple_object_types_not_allowed(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsBl, Scope::ReadAll],
        )
        .await;

        let (status, _) = server
            .request::<Problem>(
                Method::GET,
                "/subscriptions?objects=PROGRAM&objects=RESOURCE",
                Body::empty(),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    const EDITED_SUBSCRIPTION: &str = r#"{
        "clientName": "edited",
        "objectOperations": [{
            "mechanism": "WEBSOCKET",
            "operations": ["UPDATE"],
            "objects": ["PROGRAM"]
        }]
    }"#;

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn bl_can_edit_subscription(db: PgPool) {
        // `subscription-1` belongs to `ven-1-client-id`; a BL can edit it regardless
        let server = ApiTest::new(
            db,
            "bl-client-id",
            vec![Scope::WriteSubscriptionsBl, Scope::ReadAll],
        )
        .await;

        let (status, subscription) = server
            .request::<Subscription>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(subscription.client_id.as_str(), "ven-1-client-id");
        assert_eq!(
            subscription.content,
            serde_json::from_str::<SubscriptionRequest>(EDITED_SUBSCRIPTION).unwrap()
        );

        let (status, retrieved) = server
            .request::<Subscription>(Method::GET, "/subscriptions/subscription-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retrieved, subscription);
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn ven_can_edit_own_subscription(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsVen, Scope::ReadAll],
        )
        .await;

        let (status, subscription) = server
            .request::<Subscription>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            subscription.content,
            serde_json::from_str::<SubscriptionRequest>(EDITED_SUBSCRIPTION).unwrap()
        );

        let (status, retrieved) = server
            .request::<Subscription>(Method::GET, "/subscriptions/subscription-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retrieved, subscription);
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn ven_cannot_edit_other_vens_subscription(db: PgPool) {
        let server = ApiTest::new(
            db.clone(),
            "ven-2-client-id",
            vec![Scope::WriteSubscriptionsVen],
        )
        .await;

        // not found rather than forbidden, so other VENs' subscription IDs aren't revealed
        let (status, _) = server
            .request::<Problem>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let owner = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadAll]).await;
        let (status, retrieved) = owner
            .request::<Subscription>(Method::GET, "/subscriptions/subscription-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retrieved.content.client_name, "abc");
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn cannot_edit_subscription_without_correct_scope(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            Scope::all()
                .into_iter()
                .filter(|s| {
                    !(*s == Scope::WriteSubscriptionsBl || *s == Scope::WriteSubscriptionsVen)
                })
                .collect(),
        )
        .await;

        let (status, _) = server
            .request::<Problem>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, retrieved) = server
            .request::<Subscription>(Method::GET, "/subscriptions/subscription-1", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retrieved.content.client_name, "abc");
    }

    // FIXME add delete tests

    #[sqlx::test(fixtures("vens", "users"))]
    async fn mqtt_business_logic(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-100-client-id",
            vec![
                Scope::WriteVensBl,
                Scope::WriteSubscriptionsBl,
                Scope::WritePrograms,
                Scope::ReadAll,
            ],
        )
        .await;

        let vtn_config = server.vtn_config();
        let mqtt_client = paho_mqtt::AsyncClient::new(paho_mqtt::CreateOptions::new()).unwrap();
        mqtt_client
            .connect(
                paho_mqtt::ConnectOptionsBuilder::new()
                    .server_uris(&[&vtn_config.mqtt_url.as_ref().unwrap()])
                    .user_name(vtn_config.mqtt_username.as_ref().unwrap())
                    .password(vtn_config.mqtt_password.as_ref().unwrap().as_bytes())
                    .finalize(),
            )
            .await
            .unwrap();
        mqtt_client
            .subscribe(
                format!("{}push/#", vtn_config.mqtt_topic_prefix),
                QoS::ExactlyOnce,
            )
            .await
            .unwrap();
        let mqtt_rx = mqtt_client.start_consuming();

        let expect_msg =
            |id: &str, object_type: ObjectType, operation: Operation, topics: &[&str]| {
                let mut topics = topics.iter().copied().collect::<BTreeSet<&str>>();
                while !topics.is_empty() {
                    let msg = mqtt_rx
                        .recv_timeout(Duration::from_millis(50))
                        .unwrap()
                        .unwrap();
                    if !topics.remove(
                        msg.topic()
                            .strip_prefix(&vtn_config.mqtt_topic_prefix)
                            .unwrap(),
                    ) {
                        panic!("unexpected message {msg:?}");
                    }
                    let msg_data: MqttPushNotification =
                        serde_json::from_slice(msg.payload()).unwrap();
                    assert_eq!(msg_data.id.as_str(), id);
                    assert_eq!(msg_data.object_type, object_type);
                    assert_eq!(msg_data.operation, operation);
                }
                if let Ok(msg) = mqtt_rx.recv_timeout(Duration::from_millis(50)) {
                    panic!("stray message {msg:?}")
                }
            };

        let (status, ven) = server
            .request::<Ven>(
                Method::POST,
                "/vens",
                Body::from(
                    serde_json::to_vec(&VenRequest::BlVenRequest(BlVenRequest {
                        client_id: "ven-100-client-id".parse().unwrap(),
                        targets: vec!["target-1".parse().unwrap()],
                        ven_name: "ven-100".to_owned(),
                        attributes: None,
                    }))
                    .unwrap(),
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        expect_msg(
            ven.id.as_str(),
            ObjectType::Ven,
            Operation::Create,
            &["push/vens/create"],
        );

        let (status, program) = server
            .request::<Program>(
                Method::POST,
                "/programs",
                Body::from(
                    serde_json::to_vec(&ProgramRequest {
                        program_name: "program_name".to_string(),
                        interval_period: None,
                        program_descriptions: None,
                        payload_descriptors: None,
                        attributes: None,
                        targets: vec![],
                    })
                    .unwrap(),
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        expect_msg(
            program.id.as_str(),
            ObjectType::Program,
            Operation::Create,
            &[
                "push/programs/create",
                "push/vens/ven-1/programs/create",
                "push/vens/ven-2/programs/create",
                "push/vens/ven-3/programs/create",
                "push/vens/ven-4/programs/create",
                "push/vens/ven-has-no-targets/programs/create",
                &format!("push/programs/{}/create", program.id),
                &format!("push/vens/{}/programs/create", ven.id),
            ],
        );

        let (status, program) = server
            .request::<Program>(
                Method::POST,
                "/programs",
                Body::from(
                    serde_json::to_vec(&ProgramRequest {
                        program_name: "program_name2".to_string(),
                        interval_period: None,
                        program_descriptions: None,
                        payload_descriptors: None,
                        attributes: None,
                        targets: vec!["target-1".parse().unwrap(), "target-2".parse().unwrap()],
                    })
                    .unwrap(),
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        expect_msg(
            program.id.as_str(),
            ObjectType::Program,
            Operation::Create,
            &[
                "push/programs/create",
                &format!("push/programs/{}/create", program.id),
                &format!("push/vens/{}/programs/create", ven.id),
            ],
        );

        let (status, resource) = server
            .request::<Resource>(
                Method::POST,
                "/resources",
                Body::from(
                    serde_json::to_vec(&ResourceRequest::BlResourceRequest(BlResourceRequest {
                        targets: vec![],
                        resource_name: "my_resource100".to_string(),
                        ven_id: ven.id.clone(),
                        attributes: None,
                    }))
                    .unwrap(),
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);
        expect_msg(
            resource.id.as_str(),
            ObjectType::Resource,
            Operation::Create,
            &[
                "push/resources/create",
                &format!("push/vens/{}/resources/create", ven.id),
            ],
        );
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn get_notifiers_advertises_webhook(db: PgPool) {
        let server = ApiTest::new(db, "ven-1-client-id", vec![Scope::ReadAll]).await;

        let (status, body) = server
            .request::<serde_json::Value>(Method::GET, "/notifiers", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["WEBHOOK"], serde_json::Value::Bool(true));
    }
    async fn start_callback_server(router: axum::Router) -> String {
        let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
            .await
            .unwrap();
        let listen_addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, router).into_future());
        format!("http://{listen_addr}/callback")
    }

    #[tokio::test]
    async fn callback_check_passes_when_echo_matches() {
        let router =
            axum::Router::new().route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::OK,
                            params.get("echo").cloned().unwrap_or_default(),
                        )
                    },
                ),
            );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();

        let result = check_callback_url(&url, &client).await;

        assert!(result.is_ok())
    }

    #[tokio::test]
    async fn callback_check_fails_when_echo_does_not_match() {
        let router = axum::Router::new().route(
            "/callback",
            axum::routing::get(|| async move { (StatusCode::OK, "wrong".to_string()) }),
        );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();

        let result = check_callback_url(&url, &client).await;

        assert!(matches!(result, Err(CallbackCheckError::ChallengeNotMet)))
    }

    #[tokio::test]
    async fn callback_check_fails_when_response_too_large() {
        let router =
            axum::Router::new().route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::OK,
                            format!(
                                "{}{}",
                                params.get("echo").cloned().unwrap_or_default(),
                                " ".repeat(MAX_ECHO_RESPONSE_BYTES)
                            ),
                        )
                    },
                ),
            );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();

        let result = check_callback_url(&url, &client).await;

        assert!(
            matches!(result, Err(CallbackCheckError::ResponseTooLarge)),
            "{:?}",
            result
        );
    }

    #[tokio::test]
    async fn callback_check_fails_on_non_200_status() {
        let router =
            axum::Router::new().route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::CREATED,
                            params.get("echo").cloned().unwrap_or_default(),
                        )
                    },
                ),
            );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();

        let result = check_callback_url(&url, &client).await;

        assert!(matches!(
            result,
            Err(CallbackCheckError::Non200(StatusCode::CREATED))
        ))
    }

    #[tokio::test]
    async fn callback_check_fails_when_unreachable() {
        let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
            .await
            .unwrap();
        let listen_addr = listener.local_addr().unwrap();
        drop(listener);

        let url = format!("http://{listen_addr}/callback");
        let client = callback_client_builder().https_only(false).build().unwrap();

        let result = check_callback_url(&url, &client).await;

        assert!(matches!(result, Err(CallbackCheckError::Unreachable)))
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn webhook_subscription_not_created_when_callback_check_fails(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsVen, Scope::ReadAll],
        )
        .await;

        let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
            .await
            .unwrap();
        let listen_addr = listener.local_addr().unwrap();
        drop(listener);

        let url = format!("https://{listen_addr}/callback");

        let body = serde_json::json!({
            "clientName": "myClient",
            "objectOperations": [{
                "mechanism": "WEBHOOK",
                "callbackUrl": url,
                "operations": ["CREATE"],
                "objects": ["EVENT"]
            }]
        });

        let (status, problem) = server
            .request::<Problem>(Method::POST, "/subscriptions", Body::from(body.to_string()))
            .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail.as_deref(),
            Some("callback url verification failed")
        );

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(Method::GET, "/subscriptions", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(subscriptions.is_empty());
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn webhook_subscription_not_created_with_plain_http_callback_url(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsVen, Scope::ReadAll],
        )
        .await;

        // working echo server, so non-HTTPS scheme is the only thing wrong
        let router =
            axum::Router::new().route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::OK,
                            params.get("echo").cloned().unwrap_or_default(),
                        )
                    },
                ),
            );
        let url = start_callback_server(router).await;
        assert!(url.starts_with("http://"));

        let body = serde_json::json!({
            "clientName": "myClient",
            "objectOperations": [{
                "mechanism": "WEBHOOK",
                "callbackUrl": url,
                "operations": ["CREATE"],
                "objects": ["EVENT"]
            }]
        });

        let (status, problem) = server
            .request::<Problem>(Method::POST, "/subscriptions", Body::from(body.to_string()))
            .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        let detail = problem.detail.unwrap_or_default();
        assert!(
            detail.contains("callback_url must use HTTPS"),
            "got detail: {detail}"
        );

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(Method::GET, "/subscriptions", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(subscriptions.is_empty());
    }

    #[tokio::test]
    async fn callback_client_refuses_plain_http() {
        let router =
            axum::Router::new().route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::OK,
                            params.get("echo").cloned().unwrap_or_default(),
                        )
                    },
                ),
            );
        let url = start_callback_server(router).await;

        // the same server passes the check when HTTPS is not enforced, so the only
        // difference below is the HTTPS rule.
        let http_client = callback_client_builder().https_only(false).build().unwrap();
        assert!(check_callback_url(&url, &http_client).await.is_ok());

        let https_client = callback_client_builder().build().unwrap();

        let result = check_callback_url(&url, &https_client).await;

        assert!(matches!(result, Err(CallbackCheckError::Unreachable)))
    }

    #[tokio::test]
    async fn callback_check_does_not_follow_redirects() {
        let router = axum::Router::new()
            .route(
                "/echo",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        (
                            StatusCode::OK,
                            params.get("echo").cloned().unwrap_or_default(),
                        )
                    },
                ),
            )
            .route(
                "/callback",
                axum::routing::get(
                    |axum::extract::Query(params): axum::extract::Query<
                        HashMap<String, String>,
                    >| async move {
                        axum::response::Redirect::temporary(&format!(
                            "/echo?echo={value}",
                            value = params.get("echo").cloned().unwrap_or_default()
                        ))
                    },
                ),
            );
        let url = start_callback_server(router).await;

        let client = callback_client_builder().https_only(false).build().unwrap();
        let result = check_callback_url(&url, &client).await;

        assert!(
            matches!(
                result,
                Err(CallbackCheckError::Non200(StatusCode::TEMPORARY_REDIRECT)),
            ),
            "got {result:?}"
        )
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn cannot_edit_webhook_subscription_when_callback_check_fails(db: PgPool) {
        let server = ApiTest::new(
            db,
            "ven-1-client-id",
            vec![Scope::WriteSubscriptionsVen, Scope::ReadAll],
        )
        .await;

        let listener = TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0))
            .await
            .unwrap();
        let listen_addr = listener.local_addr().unwrap();
        drop(listener);

        let url = format!("https://{listen_addr}/callback");

        let body = serde_json::json!({
            "clientName": "abc",
            "objectOperations": [{
                "mechanism": "WEBHOOK",
                "callbackUrl": url,
                "operations": ["CREATE"],
                "objects": ["EVENT"]
            }]
        });

        let (status, problem) = server
            .request::<Problem>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(body.to_string()),
            )
            .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            problem.detail.as_deref(),
            Some("callback url verification failed")
        );

        let (status, subscriptions) = server
            .request::<Vec<Subscription>>(Method::GET, "/subscriptions", Body::empty())
            .await;
        assert_eq!(status, StatusCode::OK);
        let sub = subscriptions
            .iter()
            .find(|s| s.id.as_str() == "subscription-1")
            .expect("subscription should exist");
        assert!(sub.content.object_operations.is_empty());
    }

    #[tokio::test]
    async fn webhook_delivery_posts_notification_with_bearer_token() {
        let (tx, mut rx) = unbounded_channel();
        let router = axum::Router::new().route(
            "/callback",
            axum::routing::post(
                move |headers: axum::http::HeaderMap,
                      axum::Json(notification): axum::Json<Notification>| {
                    let tx = tx.clone();
                    async move {
                        let header = headers
                            .get(AUTHORIZATION)
                            .map(|value| value.to_str().unwrap().to_string());
                        tx.send((header, notification)).unwrap();
                        StatusCode::OK
                    }
                },
            ),
        );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();
        let notification = Notification {
            id: "notification-1".parse().unwrap(),
            operation: Operation::Create,
            object: AnyObject::Event(Event {
                id: "test_event_1".parse().unwrap(),
                created_date_time: DateTime::from_timestamp_nanos(15_000_000),
                modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
                content: EventRequest {
                    program_id: "program_1".parse().unwrap(),
                    event_name: None,
                    duration: None,
                    priority: Priority::MIN,
                    targets: vec!["test_target_1".parse().unwrap()],
                    report_descriptors: None,
                    payload_descriptors: None,
                    interval_period: None,
                    intervals: None,
                },
            }),
        };

        notify_webhook(
            client,
            url,
            Some("secret-token".to_string()),
            notification.clone(),
        )
        .await;

        let (header, body) = rx.try_recv().unwrap();
        assert_eq!(header, Some("Bearer secret-token".to_string()));
        assert_eq!(body, notification);
    }

    #[tokio::test]
    async fn webhook_delivery_omits_authorization_without_bearer_token() {
        let (tx, mut rx) = unbounded_channel();
        let router = axum::Router::new().route(
            "/callback",
            axum::routing::post(
                move |headers: axum::http::HeaderMap,
                      axum::Json(notification): axum::Json<Notification>| {
                    let tx = tx.clone();
                    async move {
                        let header = headers
                            .get(AUTHORIZATION)
                            .map(|value| value.to_str().unwrap().to_string());
                        tx.send((header, notification)).unwrap();
                        StatusCode::OK
                    }
                },
            ),
        );
        let url = start_callback_server(router).await;
        let client = callback_client_builder().https_only(false).build().unwrap();
        let notification = Notification {
            id: "notification-1".parse().unwrap(),
            operation: Operation::Create,
            object: AnyObject::Event(Event {
                id: "test_event_1".parse().unwrap(),
                created_date_time: DateTime::from_timestamp_nanos(15_000_000),
                modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
                content: EventRequest {
                    program_id: "program_1".parse().unwrap(),
                    event_name: None,
                    duration: None,
                    priority: Priority::MIN,
                    targets: vec!["test_target_1".parse().unwrap()],
                    report_descriptors: None,
                    payload_descriptors: None,
                    interval_period: None,
                    intervals: None,
                },
            }),
        };

        notify_webhook(client, url, None, notification.clone()).await;

        let (header, body) = rx.try_recv().unwrap();
        assert!(header.is_none());
        assert_eq!(body, notification);
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn creating_subscription_saves_requester_scopes(db: PgPool) {
        let scopes = vec![Scope::WriteSubscriptionsVen, Scope::ReadTargets];
        let server = ApiTest::new(db.clone(), "ven-1-client-id", scopes.clone()).await;

        let (status, subscription) = server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE"],
                            "objects": ["EVENT"]
                        }]
                    }"#,
                ),
            )
            .await;

        assert_eq!(status, StatusCode::CREATED);

        let saved = PostgresStorage::new(db)
            .unwrap()
            .subscriptions()
            .subscriber_scopes()
            .await
            .unwrap();

        assert_eq!(saved[&subscription.id], scopes)
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn owner_edit_replaces_saved_scopes(db: PgPool) {
        let scopes = vec![Scope::WriteSubscriptionsVen, Scope::ReadVenObjects];
        let server = ApiTest::new(db.clone(), "ven-1-client-id", scopes.clone()).await;

        let (status, subscription) = server
            .request::<Subscription>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;

        assert_eq!(status, StatusCode::OK);

        let saved = PostgresStorage::new(db)
            .unwrap()
            .subscriptions()
            .subscriber_scopes()
            .await
            .unwrap();

        assert_eq!(saved[&subscription.id], scopes)
    }

    #[sqlx::test(fixtures("vens", "users", "subscriptions"))]
    async fn bl_editing_others_subscription_keeps_saved_scopes(db: PgPool) {
        let ven_scopes = vec![Scope::WriteSubscriptionsVen, Scope::ReadVenObjects];
        let ven_server = ApiTest::new(db.clone(), "ven-1-client-id", ven_scopes.clone()).await;

        let (status, _subscription) = ven_server
            .request::<Subscription>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;

        assert_eq!(status, StatusCode::OK);
        let bl_scopes = vec![Scope::WriteSubscriptionsBl, Scope::ReadAll];
        let bl_server = ApiTest::new(db.clone(), "bl-client-id", bl_scopes.clone()).await;

        let (status, subscription) = bl_server
            .request::<Subscription>(
                Method::PUT,
                "/subscriptions/subscription-1",
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::OK);

        let saved = PostgresStorage::new(db)
            .unwrap()
            .subscriptions()
            .subscriber_scopes()
            .await
            .unwrap();

        assert_eq!(saved[&subscription.id], ven_scopes)
    }

    #[sqlx::test(fixtures("vens", "users"))]
    async fn bl_editing_own_subscription_replaces_saved_scopes(db: PgPool) {
        let creating_scopes = vec![Scope::WriteSubscriptionsBl];
        let creating_server =
            ApiTest::new(db.clone(), "bl-client-id", creating_scopes.clone()).await;

        let (status, subscription) = creating_server
            .request::<Subscription>(
                Method::POST,
                "/subscriptions",
                Body::from(
                    r#"{
                        "clientName": "myClient",
                        "objectOperations": [{
                            "mechanism": "WEBSOCKET",
                            "operations": ["CREATE"],
                            "objects": ["EVENT"]
                        }]
                    }"#,
                ),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED);

        // same client, different scopes, so "replaced" and "kept" can be told apart
        let editing_scopes = vec![Scope::WriteSubscriptionsBl, Scope::ReadAll];
        let editing_server = ApiTest::new(db.clone(), "bl-client-id", editing_scopes.clone()).await;

        let (status, _) = editing_server
            .request::<Subscription>(
                Method::PUT,
                &format!("/subscriptions/{}", subscription.id),
                Body::from(EDITED_SUBSCRIPTION),
            )
            .await;
        assert_eq!(status, StatusCode::OK);

        let saved = PostgresStorage::new(db)
            .unwrap()
            .subscriptions()
            .subscriber_scopes()
            .await
            .unwrap();

        assert_eq!(saved[&subscription.id], editing_scopes)
    }

    async fn webhook_notifier(
        scopes: Vec<Scope>,
        client_id: ClientId,
    ) -> (
        NotifierState,
        UnboundedReceiver<(Option<String>, Notification)>,
    ) {
        let (tx, rx) = unbounded_channel();
        let router = axum::Router::new().route(
            "/callback",
            axum::routing::post(
                move |headers: axum::http::HeaderMap,
                      axum::Json(notification): axum::Json<Notification>| {
                    let tx = tx.clone();
                    async move {
                        let header = headers
                            .get(AUTHORIZATION)
                            .map(|value| value.to_str().unwrap().to_string());
                        tx.send((header, notification)).unwrap();
                        StatusCode::OK
                    }
                },
            ),
        );

        let url = start_callback_server(router).await;

        let subscription_1 = Subscription {
            id: "subscription_1".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            client_id,
            content: SubscriptionRequest {
                client_name: "subscription 1".into(),
                program_id: None,
                object_operations: vec![SubscriptionObjectOperation {
                    objects: vec![ObjectType::Event],
                    operations: vec![Operation::Create],
                    mechanism: NotificationMechanism::Webhook,
                    callback_url: Some(url),
                    bearer_token: Some("secret-token".to_string()),
                }],
            },
        };

        let subscriptions =
            HashMap::from([("subscription_1".parse().unwrap(), (subscription_1, scopes))]);

        let state = NotifierState {
            uuidv7_context: Arc::new(Mutex::new(ContextV7::new())),
            websockets: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(subscriptions),
            mqtt_state: None,
            webhook_client: callback_client_builder().https_only(false).build().unwrap(),
        };

        (state, rx)
    }

    #[tokio::test]
    async fn notify_delivers_to_webhook_subscription() {
        let (state, mut rx) = webhook_notifier(
            vec![Scope::ReadAll],
            ClientId::new("test_client_a").unwrap(),
        )
        .await;
        let event = AnyObject::Event(Event {
            id: "test_event_1".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_1".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec!["test_target_1".parse().unwrap()],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            event.clone(),
        )
        .await;

        let (header, body) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("webhook was not delivered within 2s")
            .expect("channel closed");

        assert_eq!(body.object, event);
        assert_eq!(header, Some("Bearer secret-token".to_string()));
    }

    #[tokio::test]
    async fn notify_does_not_deliver_to_webhook_without_saved_scopes() {
        let (state, mut rx) =
            webhook_notifier(vec![], ClientId::new("test_client_a").unwrap()).await;
        let event = AnyObject::Event(Event {
            id: "test_event_1".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_1".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec!["test_target_1".parse().unwrap()],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            event.clone(),
        )
        .await;

        let result = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
        assert!(result.is_err(), "expected no delivery, got {result:?}");
    }

    #[tokio::test]
    async fn notify_filters_webhook_delivery_by_saved_ven_scopes() {
        let (state, mut rx) = webhook_notifier(
            vec![Scope::ReadVenObjects, Scope::ReadTargets],
            ClientId::new("test_client_id").unwrap(),
        )
        .await;

        //include test_target_2 in event, but expect it to be filtered out
        let test_event_1 = AnyObject::Event(Event {
            id: "test_event_1".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_1".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec![
                    "test_target_1".parse().unwrap(),
                    "test_target_2".parse().unwrap(),
                ],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            test_event_1,
        )
        .await;

        let (_, body) = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("event was not delivered within 2s")
            .expect("channel closed");

        let AnyObject::Event(event) = body.object else {
            panic!("expected an event")
        };
        assert_eq!(
            event.content.targets,
            vec!["test_target_1".parse().unwrap()]
        );

        //entire event should be filtered
        let test_event_2 = AnyObject::Event(Event {
            id: "test_event_2".parse().unwrap(),
            created_date_time: DateTime::from_timestamp_nanos(15_000_000),
            modification_date_time: DateTime::from_timestamp_nanos(15_000_000),
            content: EventRequest {
                program_id: "program_1".parse().unwrap(),
                event_name: None,
                duration: None,
                priority: Priority::MIN,
                targets: vec!["test_target_2".parse().unwrap()],
                report_descriptors: None,
                payload_descriptors: None,
                interval_period: None,
                intervals: None,
            },
        });

        notify(
            &TestVenCrud,
            &TestEventCrud,
            &TestVenObjectPrivacyTargets,
            &state,
            Operation::Create,
            test_event_2,
        )
        .await;

        let result = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
        assert!(
            result.is_err(),
            "expected no delivery of test_event_2, got {result:?}"
        );
    }
}
