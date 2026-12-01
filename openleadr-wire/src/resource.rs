use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_with::{DefaultOnNull, serde_as, skip_serializing_none};
use std::{fmt::Display, str::FromStr};
use validator::Validate;

use crate::{
    ClientId, Identifier, IdentifierError, target::Target, values_map::ValuesMap, ven::VenId,
};

/// A resource is an energy device or system subject to control by a VEN.
#[skip_serializing_none]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Validate)]
#[serde(rename_all = "camelCase", tag = "objectType", rename = "RESOURCE")]
pub struct Resource {
    /// URL safe VTN assigned object ID.
    pub id: ResourceId,
    /// datetime in ISO 8601 format
    #[serde(with = "crate::serde_rfc3339")]
    pub created_date_time: DateTime<Utc>,
    /// datetime in ISO 8601 format
    #[serde(with = "crate::serde_rfc3339")]
    pub modification_date_time: DateTime<Utc>,
    #[serde(flatten)]
    #[validate(nested)]
    pub content: ResourceRequest,
}

/// Client provided representation of a [`Resource`].
///
/// Only a business logic (BL) client provides `clientID`, `venID`, and `targets`.
/// For a VEN client, the VTN writes `clientID` and `venID` from the request's token,
/// and responds with 403 Forbidden if the request contains a `clientID`, a `venID`,
/// or non-empty `targets`.
///
/// The [`Resource`] returned by the VTN always contains a `venID`.
#[skip_serializing_none]
#[serde_as]
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Validate)]
#[serde(rename_all = "camelCase")]
pub struct ResourceRequest {
    /// User generated identifier, resource may be configured with identifier out-of-band.
    #[serde(deserialize_with = "crate::string_within_range_inclusive::<1, 128, _>")]
    pub resource_name: String,
    /// A list of targets. Provided by BL only, see [`ResourceRequest`].
    #[serde(default)]
    #[serde_as(deserialize_as = "DefaultOnNull")]
    pub targets: Vec<Target>,
    /// The ID of the VEN this resource belongs to. Provided by BL only, see [`ResourceRequest`].
    #[serde(rename = "venID")]
    pub ven_id: Option<VenId>,
    /// The clientID of the VEN this resource belongs to. Provided by BL only, see [`ResourceRequest`].
    #[serde(rename = "clientID")]
    pub client_id: Option<ClientId>,
    /// A list of valuesMap objects describing attributes.
    #[serde(default)]
    #[serde_as(deserialize_as = "DefaultOnNull")]
    pub attributes: Vec<ValuesMap>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Hash, Eq)]
pub struct ResourceId(pub(crate) Identifier);

impl Display for ResourceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ResourceId {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn new(identifier: &str) -> Option<Self> {
        Some(Self(identifier.parse().ok()?))
    }
}

impl FromStr for ResourceId {
    type Err = IdentifierError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.parse()?))
    }
}

#[cfg(test)]
mod test {
    use super::{Resource, ResourceId, ResourceRequest};
    use crate::ven::VenId;

    #[test]
    fn example_roundtrip() {
        let example = r#"
        {
          "id": "test-resource",
          "createdDateTime": "2023-06-15T09:30:00Z",
          "modificationDateTime": "2023-06-15T09:30:00Z",
          "resourceName": "RESOURCE_0999",
          "objectType": "RESOURCE",
          "clientID": "ven_client",
          "venID": "0",
          "targets": [
            "resource_0999"
          ]
        }"#;

        let parsed = serde_json::from_str::<Resource>(example).unwrap();

        let expected = Resource {
            id: ResourceId("test-resource".parse().unwrap()),
            created_date_time: "2023-06-15T09:30:00Z".parse().unwrap(),
            modification_date_time: "2023-06-15T09:30:00Z".parse().unwrap(),
            content: ResourceRequest {
                attributes: Vec::new(),
                targets: vec!["resource_0999".parse().unwrap()],
                resource_name: "RESOURCE_0999".to_string(),
                ven_id: Some(VenId("0".parse().unwrap())),
                client_id: Some("ven_client".parse().unwrap()),
            },
        };

        assert_eq!(expected, parsed);

        let serialized = serde_json::to_string_pretty(&expected).unwrap();

        // Make sure the "objectType" discriminator is only printed once
        let num_object_type = serialized
            .as_bytes()
            .windows("objectType".len())
            .filter(|&w| w == "objectType".as_bytes())
            .count();

        assert_eq!(num_object_type, 1);

        // Make sure the correct discriminator is printed
        assert!(serialized.contains(r#""objectType": "RESOURCE""#));

        let parsed = serde_json::from_str::<Resource>(&serialized).unwrap();
        assert_eq!(expected, parsed);
    }

    #[test]
    fn request_optional_fields() {
        let ven_request = r#"{ "resourceName": "RESOURCE_0999", "targets": null }"#;

        assert_eq!(
            serde_json::from_str::<ResourceRequest>(ven_request).unwrap(),
            ResourceRequest {
                resource_name: "RESOURCE_0999".to_string(),
                targets: vec![],
                ven_id: None,
                client_id: None,
                attributes: vec![],
            }
        );

        let bl_request = r#"
        {
          "resourceName": "RESOURCE_0999",
          "venID": "0",
          "clientID": "ven_client",
          "targets": ["group-1"]
        }"#;

        assert_eq!(
            serde_json::from_str::<ResourceRequest>(bl_request).unwrap(),
            ResourceRequest {
                resource_name: "RESOURCE_0999".to_string(),
                targets: vec!["group-1".parse().unwrap()],
                ven_id: Some(VenId("0".parse().unwrap())),
                client_id: Some("ven_client".parse().unwrap()),
                attributes: vec![],
            }
        );
    }
}
