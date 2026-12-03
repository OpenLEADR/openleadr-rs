//! Types to filter resources

use crate::Identifier;
use derive_more::FromStr;
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, fmt::Display};
use validator::{ValidateLength, ValidationError};

/// User generated target string.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Hash, Eq, FromStr, PartialOrd, Ord)]
#[cfg_attr(feature = "sqlx", derive(sqlx::Type), sqlx(transparent))]
pub struct Target(pub(crate) Identifier);

impl Display for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl Target {
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

pub(crate) fn validate_nested_targets(
    nested_targets: &[Vec<Target>],
) -> Result<(), ValidationError> {
    for targets in nested_targets {
        if !targets.validate_length(Some(1), Some(128), None) {
            let mut err = ValidationError::new("length").with_message(Cow::Borrowed(
                "each nested target list must contain 1 to 128 targets",
            ));
            err.add_param(Cow::Borrowed("min"), &1);
            err.add_param(Cow::Borrowed("max"), &128);
            err.add_param(Cow::Borrowed("value"), &targets.len());
            return Err(err);
        }
    }
    Ok(())
}
