//! Descriptions of temporal periods

use crate::{Duration, values_map::ValuesMap};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use serde::{Deserialize, Serialize};
use serde_with::skip_serializing_none;

/// An object defining a temporal window and a list of valuesMaps. if intervalPeriod present may set
/// temporal aspects of interval or override event.intervalPeriod.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Interval {
    /// A client generated number assigned an interval object. Not a sequence number.
    pub id: i32,
    /// Defines start and durations of intervals.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_period: Option<IntervalPeriod>,
    /// A list of valuesMap objects.
    pub payloads: Vec<ValuesMap>,
}

impl Interval {
    pub fn new(id: i32, payloads: Vec<ValuesMap>) -> Self {
        Self {
            id,
            interval_period: None,
            payloads,
        }
    }
}

/// Defines temporal aspects of intervals.
///
/// A start of "0001-01-01T00:00:00Z" ([`IntervalPeriod::START_NOW`]) may indicate 'now'. See User Guide.
/// A duration of "P9999Y" may indicate infinity. See User Guide.
/// A randomizeStart indicates absolute range of client applied offset to start. See User Guide.
#[skip_serializing_none]
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntervalPeriod {
    /// The start time of an interval or set of intervals.
    ///
    /// The first interval of an event without a start of its own uses the start of the event's
    /// interval period. If that is absent too, the start of the interval is undefined.
    #[serde(default, with = "crate::serde_rfc3339::option")]
    pub start: Option<DateTime<Utc>>,
    /// The duration of an interval or set of intervals.
    ///
    /// An absent duration on an interval inherits the duration of the event's interval period.
    pub duration: Option<Duration>,
    /// Indicates a randomization time that may be applied to start.
    ///
    /// An absent `randomizeStart` means no randomization.
    pub randomize_start: Option<Duration>,
}

impl IntervalPeriod {
    /// The start "0001-01-01T00:00:00Z", which means 'now'.
    ///
    /// Together with a duration of "P9999Y" it indicates a 'do it now' event,
    /// without a duration it cancels the event.
    pub const START_NOW: DateTime<Utc> = NaiveDate::from_ymd_opt(1, 1, 1)
        .unwrap()
        .and_time(NaiveTime::MIN)
        .and_utc();

    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            start: Some(start),
            duration: None,
            randomize_start: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::interval::IntervalPeriod;

    #[test]
    fn parse_interval_period() {
        let only_start = r#"{"start": "2021-01-01T00:00:00Z"}"#;
        let interval: IntervalPeriod = serde_json::from_str(only_start).unwrap();
        assert_eq!(
            interval.start,
            Some("2021-01-01T00:00:00Z".parse().unwrap())
        );
        assert!(interval.duration.is_none());
        assert!(interval.randomize_start.is_none());

        let start_now = r#"{"start": "0001-01-01T00:00:00Z"}"#;
        let interval: IntervalPeriod = serde_json::from_str(start_now).unwrap();
        assert_eq!(interval.start, Some(IntervalPeriod::START_NOW));
        assert!(interval.duration.is_none());
        assert!(interval.randomize_start.is_none());

        let explicit_nulls =
            r#"{"start": "2021-01-01T00:00:00Z", "duration": null, "randomizeStart": null}"#;
        let interval: IntervalPeriod = serde_json::from_str(explicit_nulls).unwrap();
        assert!(interval.duration.is_none());
        assert!(interval.randomize_start.is_none());

        let infinit_duration = r#"{"duration": "P9999Y", "start":"2021-01-01T00:00:00Z"}"#;
        let interval: IntervalPeriod = serde_json::from_str(infinit_duration).unwrap();
        assert_eq!(interval.duration.unwrap().to_string(), "P9999Y0M0DT0H0M0S");
        assert_eq!(
            interval.start,
            Some("2021-01-01T00:00:00Z".parse().unwrap())
        );
        assert!(interval.randomize_start.is_none());

        let all_fields = r#"{
                  "duration": "P0Y1M2DT3H4M5S",
                  "start": "2021-01-01T01:02:03Z",
                  "randomizeStart": "PT3M"
               }"#;
        let interval: IntervalPeriod = serde_json::from_str(all_fields).unwrap();
        assert_eq!(interval.duration.unwrap().to_string(), "P0Y1M2DT3H4M5S");
        assert_eq!(
            interval.start,
            Some("2021-01-01T01:02:03Z".parse().unwrap())
        );
        assert_eq!(
            interval.randomize_start.unwrap().to_string(),
            "P0Y0M0DT0H3M0S"
        );
    }

    #[test]
    fn start_is_optional() {
        let only_duration = r#"{"duration":"P0Y0M0DT1H0M0S"}"#;
        let interval: IntervalPeriod = serde_json::from_str(only_duration).unwrap();
        assert_eq!(interval.start, None);
        assert_eq!(interval.duration, Some(crate::Duration::PT1H));
        assert_eq!(serde_json::to_string(&interval).unwrap(), only_duration);

        let invalid_start = r#"{"start": "0000-00-00"}"#;
        assert!(serde_json::from_str::<IntervalPeriod>(invalid_start).is_err());
    }
}
