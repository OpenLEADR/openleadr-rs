-- Add migration script here
ALTER TABLE event ADD COLUMN attributes jsonb;
