INSERT INTO program (id,
                     created_date_time,
                     modification_date_time,
                     program_name,
                     interval_period,
                     program_descriptions,
                     event_payload_descriptors,
                     report_payload_descriptors,
                     targets,
                     nested_targets)
VALUES ('program-1',
        '2024-07-25 08:31:10.776000 +00:00',
        '2024-07-25 08:31:10.776000 +00:00',
        'program-1',
        '{
          "start": "2024-07-25T08:31:10.776Z"
        }',
        '[
          {
            "URL": "https://program-description-1.com"
          }
        ]',
        '[
          {
            "payloadType": "EXPORT_PRICE"
          }
        ]',
        NULL,
        ARRAY ['group-1', 'private-value'],
        '[["group-1", "private-value"], ["region-1"]]'),
       ('program-2',
        '2024-07-25 08:31:10.776000 +00:00',
        '2024-07-25 08:31:10.776000 +00:00',
        'program-2',
        NULL,
        NULL,
        NULL,
        NULL,
        ARRAY ['group-1', 'group-2'],
        '[["group-1"], ["group-2", "region-1"]]'),
       ('program-3',
        '2024-07-25 08:31:10.776000 +00:00',
        '2024-07-25 08:31:10.776000 +00:00',
        'program-3',
        NULL,
        NULL,
        NULL,
        NULL,
        ARRAY []::text[],
        NULL);
