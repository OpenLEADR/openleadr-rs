-- Add migration script here
ALTER TABLE program ADD COLUMN nested_targets jsonb DEFAULT '[]'::jsonb NOT NULL;
ALTER TABLE event ADD COLUMN nested_targets jsonb DEFAULT '[]'::jsonb NOT NULL;
