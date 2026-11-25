-- Programs used to store a single list of payload descriptors, where each element was tagged with
-- an `objectType` of either `EVENT_PAYLOAD_DESCRIPTOR` or `REPORT_PAYLOAD_DESCRIPTOR`.
-- These are now stored in two separate lists, without the `objectType` tag.

alter table program
    add column event_payload_descriptors  jsonb,
    add column report_payload_descriptors jsonb;

update program
set event_payload_descriptors  = (select jsonb_agg(elem - 'objectType' order by idx)
                                  from jsonb_array_elements(payload_descriptors) with ordinality as t(elem, idx)
                                  where elem ->> 'objectType' = 'EVENT_PAYLOAD_DESCRIPTOR'),
    report_payload_descriptors = (select jsonb_agg(elem - 'objectType' order by idx)
                                  from jsonb_array_elements(payload_descriptors) with ordinality as t(elem, idx)
                                  where elem ->> 'objectType' = 'REPORT_PAYLOAD_DESCRIPTOR')
where jsonb_typeof(payload_descriptors) = 'array';

alter table program
    drop column payload_descriptors;
