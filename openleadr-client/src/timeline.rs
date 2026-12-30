use std::{collections::HashSet, ops::Range};

use chrono::{DateTime, Utc};
use tracing::{debug, warn};

use openleadr_wire::{
    Program,
    event::{EventRequest, EventValuesMap, Priority},
    interval::IntervalPeriod,
};

#[derive(Debug, Clone, PartialEq, Eq)]
struct InternalInterval {
    /// Id so that split intervals with a randomized start don't start randomly twice
    id: u32,
    /// Relative priority of event
    priority: Priority,
    /// Indicates a randomization time that may be applied to start.
    randomize_start: Option<chrono::Duration>,
    /// The actual values that are active during this interval
    value_map: Vec<EventValuesMap>,
}

/// A sequence of ordered, non-overlapping intervals and associated values.
///
/// Intervals are sorted by their timestamp. The intervals will not overlap, but there may be gaps
/// between intervals.
#[allow(unused)]
#[derive(Clone, Default, Debug)]
pub struct Timeline {
    data: rangemap::RangeMap<DateTime<Utc>, InternalInterval>,
}

impl Timeline {
    /// Create an empty [`Timeline`]
    pub fn new() -> Self {
        Self {
            data: rangemap::RangeMap::new(),
        }
    }

    /// Creates a [`Timeline`] from a [`Program`], and the [`Event`](crate::Event)s that belong to it.
    ///
    /// It sorts events according to their priority and builds the timeline accordingly.
    /// The timeline can have gaps if the intervals in the events contain gaps.
    /// The event with the highest priority always takes presence at a specific time point.
    /// Therefore, a long-lasting, low-priority event can be interrupted by a short, high-priority event,
    /// for example.
    /// In this case, the long-lasting event will be split into two parts,
    /// such that the high-priority event fits in between.
    ///
    /// ```text
    /// Input:
    /// |------------------------long, low prio--------------------------|    |--another-interval--|
    ///                    |-----short, high prio---|
    /// Result:
    /// |--long, low prio--|-----short, high prio---|---long, low prio---|    |--another-interval--|
    /// ```
    ///
    /// This function logs at `warn` level if provided with an [`Event`](crate::Event)
    /// those [`program_id`](openleadr_wire::event::EventRequest::program_id) does not match with the [`Program::id`].
    /// The corresponding event will be ignored then building the timeline.
    ///
    /// This function also logs at `warn`
    /// level if there are two overlapping events at the same priority.
    /// There is no guarantee which event will take precedence, though in the current implementation
    /// the event stored later in the `events` param will take precedence.
    ///
    /// The [`IntervalPeriod`] of an individual interval takes precedence over the one specified in the event.
    /// An interval without a start of its own starts when the previous interval ends.
    /// For the first interval, this is the start specified in the event.
    /// If that is absent too, the start is undefined.
    /// The interval will be ignored and this function logs at `warn` level.
    ///
    /// An interval that starts at [`IntervalPeriod::START_NOW`] without a duration,
    /// neither of its own nor specified in the event, is cancelled.
    /// It will not be part of the timeline.
    pub fn from_events(program: &Program, mut events: Vec<&EventRequest>) -> Option<Self> {
        let mut data = Self::default();

        events.sort_by_key(|e| e.priority);

        for (id, event) in events.iter().enumerate() {
            if event.program_id != program.id {
                warn!(?event, %program.id, "skipping event that does not belong into the program; different program id");
                continue;
            }

            let default_period = event.interval_period.as_ref();

            let mut current_start = default_period.and_then(|p| p.start);

            if let Some(event_intervals) = &event.intervals {
                for event_interval in event_intervals {
                    let own_period = event_interval.interval_period.as_ref();

                    let Some(start) = own_period.and_then(|p| p.start).or(current_start) else {
                        warn!(
                            ?event,
                            interval_id = event_interval.id,
                            "skipping interval with an undefined start"
                        );
                        continue;
                    };

                    // An absent interval duration inherits the duration of the event interval period
                    let duration = own_period
                        .and_then(|p| p.duration.as_ref())
                        .or(default_period.and_then(|p| p.duration.as_ref()));

                    // An absent `randomize_start` means no randomization. The one of the event
                    // only applies when the interval has no period at all.
                    let randomize_start = own_period
                        .or(default_period)
                        .and_then(|p| p.randomize_start.as_ref());

                    // Nothing can follow an open-ended interval
                    if start == DateTime::<Utc>::MAX_UTC {
                        warn!(
                            ?event,
                            interval_id = event_interval.id,
                            "skipping interval that follows an open-ended interval"
                        );
                        continue;
                    }

                    let end = match duration {
                        Some(duration) => start + duration.to_chrono_at_datetime(start),
                        None => DateTime::<Utc>::MAX_UTC,
                    };
                    let range = start..end;

                    current_start = Some(range.end);

                    // An interval can be cancelled in the same way as an event
                    if start == IntervalPeriod::START_NOW && duration.is_none() {
                        debug!(
                            ?event,
                            interval_id = event_interval.id,
                            "skipping cancelled interval"
                        );
                        continue;
                    }

                    let interval = InternalInterval {
                        id: id as u32,
                        randomize_start: randomize_start.map(|d| d.to_chrono_at_datetime(start)),
                        value_map: event_interval.payloads.clone(),
                        priority: event.priority,
                    };

                    for (existing_range, existing) in data.data.overlapping(&range) {
                        if existing.priority == event.priority {
                            warn!(
                                ?existing_range,
                                ?existing,
                                new_range = ?range,
                                new = ?interval,
                                "Overlapping ranges with equal priority"
                            );
                        }
                    }

                    data.data.insert(range, interval);
                }
            }
        }

        Some(data)
    }

    /// Get an iterator over the [`Interval`]s in this [`Timeline`]
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            iter: self.data.iter(),
            seen: HashSet::default(),
        }
    }

    /// Returns the [`Interval`] applicable at the requested time point and the range it is valid for.
    pub fn at_datetime(
        &self,
        datetime: &DateTime<Utc>,
    ) -> Option<(&Range<DateTime<Utc>>, Interval<'_>)> {
        let (range, internal_interval) = self.data.get_key_value(datetime)?;

        let interval = Interval {
            randomize_start: internal_interval.randomize_start,
            value_map: &internal_interval.value_map,
        };

        Some((range, interval))
    }

    /// Returns the time when to next change takes effect.
    ///
    /// **Example:**
    /// ```text
    ///   |--interval 1--|---interval 2---|       |---interval 3---|
    ///   ↑              ↑                ↑       ↑                ↑
    /// 08:03          09:56            10:59   11:01            12:00
    /// ```
    /// For the timeline illustrated above,
    /// * `next_update(09:56)` would return `Some(10:59)`
    /// * `next_update(10:00)` would return `Some(10:59)`
    /// * `next_update(11:00)` would return `Some(11:01)`
    /// * `next_update(12:00)` would return `None`
    /// * `next_update(12:01)` would return `None`
    pub fn next_update(&self, datetime: &DateTime<Utc>) -> Option<DateTime<Utc>> {
        if let Some((k, _)) = self.at_datetime(datetime) {
            return Some(k.end);
        }

        let (last_range, _) = self.data.last_range_value()?;

        let (range, _) = self.data.overlapping(*datetime..last_range.end).next()?;

        Some(range.start)
    }
}

/// Holds the data stored in a [`Timeline`].
///
/// This data type is returned by the Iterator over the [`Timeline`] and by the [`at_datetime`](Timeline::at_datetime)
/// method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interval<'a> {
    randomize_start: Option<chrono::Duration>,
    value_map: &'a [EventValuesMap],
}

impl Interval<'_> {
    /// Indicates a randomization time that may be applied to start.
    pub fn randomize_start(&self) -> Option<chrono::Duration> {
        self.randomize_start
    }

    /// The actual values that are active during this interval
    pub fn value_map(&self) -> &[EventValuesMap] {
        self.value_map
    }
}

/// Iterator over [`Timeline`].
///
/// **Important:** The specification does not specify how to handle the `randomize_start`
/// for overlapping intervals.
/// This implementation sets the [`randomize_start`](Interval::randomize_start)
/// value to [`None`] if it's not the first part of that interval.
/// A single interval can be split in multiple parts
/// if it is partly covered by an event with higher priority.
/// See [`Timeline::from_events`].
///
/// **Example:**
/// ```text
/// |----interval 1----|-----interval 2---|----interval 1----|
/// ```
/// If `interval 1` has a `randomize_start` specified,
/// this iterator will only set this in the first part, but `None` in the second.
pub struct Iter<'a> {
    iter: rangemap::map::Iter<'a, DateTime<Utc>, InternalInterval>,
    seen: HashSet<u32>,
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a Range<DateTime<Utc>>, Interval<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let (range, internal) = self.iter.next()?;

        let interval = Interval {
            // only the first occurrence of an id should randomize its start
            randomize_start: match self.seen.insert(internal.id) {
                true => internal.randomize_start,
                false => None,
            },
            value_map: &internal.value_map,
        };

        Some((range, interval))
    }
}

#[cfg(test)]
mod test {
    use std::ops::Range;

    use chrono::{DateTime, Duration, Utc};

    use super::*;
    use openleadr_wire::{
        event::EventInterval,
        program::{ProgramId, ProgramRequest},
        values_map::Value,
    };

    fn test_program_id() -> ProgramId {
        ProgramId::new("test-program-id").unwrap()
    }

    fn test_event_content(range: Range<u32>, value: i64) -> EventRequest {
        EventRequest::new(test_program_id())
            .with_intervals(vec![event_interval_with_value(range, value)])
    }

    fn test_program(name: &str) -> Program {
        Program {
            id: test_program_id(),
            created_date_time: Default::default(),
            modification_date_time: Default::default(),
            content: ProgramRequest::new(name),
        }
    }

    fn event_interval_with_value(range: Range<u32>, value: i64) -> EventInterval {
        EventInterval {
            id: range.start as _,
            interval_period: Some(IntervalPeriod {
                start: Some(DateTime::UNIX_EPOCH + Duration::hours(range.start.into())),
                duration: Some(openleadr_wire::Duration::hours(
                    (range.end - range.start) as _,
                )),
                randomize_start: None,
            }),
            payloads: vec![EventValuesMap {
                value_type: openleadr_wire::event::EventType::Price,
                values: vec![Value::Integer(value)],
            }],
        }
    }

    fn interval_with_value(
        id: u32,
        range: Range<u32>,
        value: i64,
        priority: Priority,
    ) -> (Range<DateTime<Utc>>, InternalInterval) {
        let start = DateTime::UNIX_EPOCH + Duration::hours(range.start.into());
        let end = DateTime::UNIX_EPOCH + Duration::hours(range.end.into());

        (
            start..end,
            InternalInterval {
                id,
                randomize_start: None,
                value_map: vec![EventValuesMap {
                    value_type: openleadr_wire::event::EventType::Price,
                    values: vec![Value::Integer(value)],
                }],
                priority,
            },
        )
    }

    // The spec does not specify the behavior when two intervals with the same priority overlap.
    // Our current implementation uses `RangeMap`, and its behavior is to overwrite the existing
    // range with a new one.
    // In other words: the event which is inserted last wins.
    #[test]
    fn overlap_same_priority() {
        let program = test_program("p");

        let event1 = test_event_content(0..10, 42);
        let event2 = test_event_content(5..15, 43);

        // first come, last serve
        let tl1 = Timeline::from_events(&program, vec![&event1, &event2]).unwrap();
        assert_eq!(
            tl1.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(0, 0..5, 42, Priority::UNSPECIFIED),
                interval_with_value(1, 5..15, 43, Priority::UNSPECIFIED),
            ]
        );

        // first come, last serve
        let tl2 = Timeline::from_events(&program, vec![&event2, &event1]).unwrap();
        assert_eq!(
            tl2.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(1, 0..10, 42, Priority::UNSPECIFIED),
                interval_with_value(0, 10..15, 43, Priority::UNSPECIFIED),
            ]
        );
    }

    #[test]
    fn overlap_lower_priority() {
        let event1 = test_event_content(0..10, 42).with_priority(Priority::new(1));
        let event2 = test_event_content(5..15, 43).with_priority(Priority::new(2));

        let tl = Timeline::from_events(&test_program("p"), vec![&event1, &event2]).unwrap();
        assert_eq!(
            tl.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(1, 0..10, 42, Priority::new(1)),
                interval_with_value(0, 10..15, 43, Priority::new(2)),
            ],
            "a lower priority event MUST NOT overwrite a higher priority one",
        );

        let tl = Timeline::from_events(&test_program("p"), vec![&event2, &event1]).unwrap();
        assert_eq!(
            tl.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(1, 0..10, 42, Priority::new(1)),
                interval_with_value(0, 10..15, 43, Priority::new(2)),
            ],
            "a lower priority event MUST NOT overwrite a higher priority one",
        );
    }

    #[test]
    fn overlap_higher_priority() {
        let event1 = test_event_content(0..10, 42).with_priority(Priority::new(2));
        let event2 = test_event_content(5..15, 43).with_priority(Priority::new(1));

        let tl = Timeline::from_events(&test_program("p"), vec![&event1, &event2]).unwrap();
        assert_eq!(
            tl.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(0, 0..5, 42, Priority::new(2)),
                interval_with_value(1, 5..15, 43, Priority::new(1)),
            ],
            "a higher priority event MUST overwrite a lower priority one",
        );

        let tl = Timeline::from_events(&test_program("p"), vec![&event2, &event1]).unwrap();
        assert_eq!(
            tl.data.into_iter().collect::<Vec<_>>(),
            vec![
                interval_with_value(0, 0..5, 42, Priority::new(2)),
                interval_with_value(1, 5..15, 43, Priority::new(1)),
            ],
            "a higher priority event MUST overwrite a lower priority one",
        );
    }

    #[test]
    fn default_interval() {
        let program = test_program("p");

        let event_intervals = vec![
            EventInterval::new(
                0,
                vec![EventValuesMap {
                    value_type: openleadr_wire::event::EventType::Price,
                    values: vec![Value::Number(1.23)],
                }],
            ),
            EventInterval::new(
                1,
                vec![EventValuesMap {
                    value_type: openleadr_wire::event::EventType::Simple,
                    values: vec![Value::Number(2.34)],
                }],
            ),
        ];

        let mut event = EventRequest::new(program.id.clone()).with_intervals(event_intervals);

        event.interval_period = Some(IntervalPeriod {
            start: Some(DateTime::UNIX_EPOCH),
            duration: Some(openleadr_wire::Duration::hours(5.)),
            randomize_start: None,
        });

        let timeline = Timeline::from_events(&program, vec![&event]).unwrap();

        let interval = timeline
            .at_datetime(&(DateTime::UNIX_EPOCH + Duration::hours(2)))
            .unwrap();
        assert_eq!(
            interval.1.value_map[0].value_type,
            openleadr_wire::event::EventType::Price
        );

        let interval = timeline
            .at_datetime(&(DateTime::UNIX_EPOCH + Duration::hours(8)))
            .unwrap();
        assert_eq!(
            interval.1.value_map[0].value_type,
            openleadr_wire::event::EventType::Simple
        );
    }

    #[test]
    fn absent_interval_duration_inherits_from_event() {
        let program = test_program("p");

        let start = DateTime::UNIX_EPOCH + Duration::hours(10);
        let mut event = EventRequest::new(program.id.clone()).with_intervals(vec![EventInterval {
            id: 0,
            interval_period: Some(IntervalPeriod {
                start: Some(start),
                duration: None,
                randomize_start: None,
            }),
            payloads: vec![EventValuesMap {
                value_type: openleadr_wire::event::EventType::Price,
                values: vec![Value::Number(1.23)],
            }],
        }]);

        event.interval_period = Some(IntervalPeriod {
            start: Some(DateTime::UNIX_EPOCH),
            duration: Some(openleadr_wire::Duration::hours(5.)),
            randomize_start: Some(openleadr_wire::Duration::hours(1.)),
        });

        let timeline = Timeline::from_events(&program, vec![&event]).unwrap();

        let (range, interval) = timeline.at_datetime(&(start + Duration::hours(2))).unwrap();
        assert_eq!(
            *range,
            start..start + Duration::hours(5),
            "an absent interval duration MUST inherit the event interval period duration"
        );
        assert_eq!(
            interval.randomize_start, None,
            "an absent `randomize_start` MUST mean no randomization"
        );
    }

    #[test]
    fn absent_durations_do_not_truncate() {
        let program = test_program("p");

        let mut event =
            EventRequest::new(program.id.clone()).with_intervals(vec![EventInterval::new(
                0,
                vec![EventValuesMap {
                    value_type: openleadr_wire::event::EventType::Price,
                    values: vec![Value::Number(1.23)],
                }],
            )]);
        event.duration = None;
        event.interval_period = Some(IntervalPeriod::new(DateTime::UNIX_EPOCH));

        let timeline = Timeline::from_events(&program, vec![&event]).unwrap();

        let (range, _) = timeline
            .at_datetime(&(DateTime::UNIX_EPOCH + Duration::days(365 * 100)))
            .unwrap();
        assert_eq!(*range, DateTime::UNIX_EPOCH..DateTime::<Utc>::MAX_UTC);
    }

    /// Creates an event with one interval per entry in `intervals`, with the index as price
    fn event_with_periods(
        event_period: Option<IntervalPeriod>,
        intervals: Vec<Option<IntervalPeriod>>,
    ) -> EventRequest {
        let intervals = intervals
            .into_iter()
            .enumerate()
            .map(|(i, interval_period)| EventInterval {
                interval_period,
                ..event_interval_with_value(0..1, i as i64)
            })
            .collect();

        let mut event = EventRequest::new(test_program_id()).with_intervals(intervals);
        event.interval_period = event_period;
        event
    }

    /// The range and price of all intervals in the timeline
    fn ranges(events: Vec<&EventRequest>) -> Vec<(Range<DateTime<Utc>>, Value)> {
        Timeline::from_events(&test_program("p"), events)
            .unwrap()
            .iter()
            .map(|(range, interval)| (range.clone(), interval.value_map[0].values[0].clone()))
            .collect()
    }

    fn hour(hour: i64) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH + Duration::hours(hour)
    }

    fn only_duration(hours: f32) -> IntervalPeriod {
        IntervalPeriod {
            duration: Some(openleadr_wire::Duration::hours(hours)),
            ..Default::default()
        }
    }

    #[test]
    fn do_it_now_event_is_active() {
        let event = event_with_periods(
            Some(IntervalPeriod {
                start: Some(IntervalPeriod::START_NOW),
                duration: Some("P9999Y".parse().unwrap()),
                randomize_start: None,
            }),
            vec![None],
        );

        let timeline = Timeline::from_events(&test_program("p"), vec![&event]).unwrap();
        assert!(timeline.at_datetime(&Utc::now()).is_some());

        // An interval that specifies its own duration is not cancelled
        let event = event_with_periods(
            Some(IntervalPeriod::new(IntervalPeriod::START_NOW)),
            vec![Some(IntervalPeriod {
                duration: Some("P9999Y".parse().unwrap()),
                ..Default::default()
            })],
        );

        let timeline = Timeline::from_events(&test_program("p"), vec![&event]).unwrap();
        assert!(timeline.at_datetime(&Utc::now()).is_some());
    }

    /// Example from the section "Variable Duration Intervals" of the User Guide
    #[test]
    fn variable_duration_intervals() {
        let event = event_with_periods(
            Some(IntervalPeriod {
                start: Some(hour(0)),
                ..only_duration(1.)
            }),
            vec![None, Some(only_duration(2.))],
        );

        assert_eq!(
            ranges(vec![&event]),
            vec![
                (hour(0)..hour(1), Value::Integer(0)),
                (hour(1)..hour(3), Value::Integer(1)),
            ]
        );
    }

    #[test]
    fn cancelled_event_is_skipped() {
        let now = || Some(IntervalPeriod::new(IntervalPeriod::START_NOW));
        let other = test_event_content(0..10, 42);
        let expected = vec![(hour(0)..hour(10), Value::Integer(42))];

        let cancelled = event_with_periods(now(), vec![None, Some(only_duration(1.))]);
        assert_eq!(ranges(vec![&cancelled, &other]), expected);

        // cancelled through the interval instead of the event
        let cancelled = event_with_periods(None, vec![now(), None]);
        assert_eq!(ranges(vec![&cancelled, &other]), expected);
    }

    #[test]
    fn undefined_start_only_skips_affected_intervals() {
        let other = test_event_content(0..1, 42);

        for event_period in [None, Some(only_duration(1.))] {
            let event = event_with_periods(
                event_period,
                vec![
                    None,
                    Some(only_duration(1.)),
                    Some(IntervalPeriod {
                        start: Some(hour(5)),
                        ..only_duration(1.)
                    }),
                ],
            );

            assert_eq!(
                ranges(vec![&event, &other]),
                vec![
                    (hour(0)..hour(1), Value::Integer(42)),
                    (hour(5)..hour(6), Value::Integer(2)),
                ]
            );
        }
    }

    #[test]
    fn interval_without_start_follows_previous() {
        let event = event_with_periods(
            Some(IntervalPeriod::new(hour(0))),
            vec![
                Some(only_duration(1.)),
                Some(only_duration(2.)),
                // open-ended, so the last interval never starts
                None,
                Some(only_duration(1.)),
            ],
        );

        assert_eq!(
            ranges(vec![&event]),
            vec![
                (hour(0)..hour(1), Value::Integer(0)),
                (hour(1)..hour(3), Value::Integer(1)),
                (hour(3)..DateTime::<Utc>::MAX_UTC, Value::Integer(2)),
            ]
        );
    }

    #[test]
    fn randomize_start_not_duplicated() {
        let event1 = test_event_content(5..10, 42).with_priority(Priority::MAX);

        let event2 = {
            let range = 0..15;
            let value = 43;
            EventRequest::new(test_program_id()).with_intervals(vec![EventInterval {
                id: range.start as _,
                interval_period: Some(IntervalPeriod {
                    start: Some(DateTime::UNIX_EPOCH + Duration::hours(range.start.into())),
                    duration: Some(openleadr_wire::Duration::hours(
                        (range.end - range.start) as _,
                    )),
                    randomize_start: Some(openleadr_wire::Duration::hours(5.0)),
                }),
                payloads: vec![EventValuesMap {
                    value_type: openleadr_wire::event::EventType::Price,
                    values: vec![Value::Integer(value)],
                }],
            }])
        };

        let tl = Timeline::from_events(&test_program("p"), vec![&event1, &event2]).unwrap();
        assert_eq!(
            tl.iter().map(|(_, i)| i).collect::<Vec<_>>(),
            vec![
                Interval {
                    randomize_start: Some(Duration::hours(5)),
                    value_map: &[EventValuesMap {
                        value_type: openleadr_wire::event::EventType::Price,
                        values: vec![Value::Integer(43)],
                    }],
                },
                Interval {
                    randomize_start: None,
                    value_map: &[EventValuesMap {
                        value_type: openleadr_wire::event::EventType::Price,
                        values: vec![Value::Integer(42)],
                    }],
                },
                Interval {
                    randomize_start: None,
                    value_map: &[EventValuesMap {
                        value_type: openleadr_wire::event::EventType::Price,
                        values: vec![Value::Integer(43)],
                    }],
                },
            ],
            "when an event is split, only the first interval should retain `randomize_start`",
        );
    }
}
