-- (Datastreams phụ thuộc vào 3 bảng khác, Things phụ thuộc vào Locations)
DROP TABLE IF EXISTS datastreams;
DROP TABLE IF EXISTS things;
DROP TABLE IF EXISTS locations;
DROP TABLE IF EXISTS sensors;
DROP TABLE IF EXISTS observed_properties;

-- 1. Bảng Locations
CREATE TABLE locations (
    location_id INT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    location_geojson TEXT 
);

-- Bảng Things
CREATE TABLE things (
    thing_id INT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    fk_location_id INT REFERENCES locations(location_id),
    properties_json JSONB
);

-- Bảng Sensors
CREATE TABLE sensors (
    sensor_id INT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    metadata_json JSONB
);

-- Bảng Observed Properties
CREATE TABLE observed_properties (
    property_id INT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    definition_uri TEXT
);

-- Bảng Datastreams
CREATE TABLE datastreams (
    datastream_id INT PRIMARY KEY,
    name TEXT NOT NULL,
    unit_of_measurement JSONB,
    fk_thing_id INT REFERENCES things(thing_id),
    fk_sensor_id INT REFERENCES sensors(sensor_id),
    fk_property_id INT REFERENCES observed_properties(property_id)
);

CREATE INDEX ON things (fk_location_id);
CREATE INDEX ON datastreams (fk_thing_id);
CREATE INDEX ON datastreams (fk_sensor_id);
CREATE INDEX ON datastreams (fk_property_id);



-- CREATE OR REPLACE FUNCTION notify_metadata_change()
-- RETURNS trigger AS $$
-- DECLARE
--     affected_id TEXT;
-- BEGIN
--     IF TG_OP = 'DELETE' THEN
--         affected_id := OLD.(TG_ARGV[0])::TEXT;
--     ELSE
--         affected_id := NEW.(TG_ARGV[0])::TEXT;
--     END IF;

--     PERFORM pg_notify(
--         'metadata_changed',
--         json_build_object(
--             'table', TG_TABLE_NAME,
--             'operation', TG_OP,
--             'id', affected_id
--         )::text
--     );

--     RETURN NULL;
-- END;
-- $$ LANGUAGE plpgsql;

-- DROP TRIGGER IF EXISTS trg_locations_metadata ON locations;
-- CREATE TRIGGER trg_locations_metadata
-- AFTER INSERT OR UPDATE OR DELETE ON locations
-- FOR EACH ROW
-- EXECUTE FUNCTION notify_metadata_change('location_id');

-- DROP TRIGGER IF EXISTS trg_things_metadata ON things;
-- CREATE TRIGGER trg_things_metadata
-- AFTER INSERT OR UPDATE OR DELETE ON things
-- FOR EACH ROW
-- EXECUTE FUNCTION notify_metadata_change('thing_id');

-- DROP TRIGGER IF EXISTS trg_sensors_metadata ON sensors;
-- CREATE TRIGGER trg_sensors_metadata
-- AFTER INSERT OR UPDATE OR DELETE ON sensors
-- FOR EACH ROW
-- EXECUTE FUNCTION notify_metadata_change('sensor_id');

-- DROP TRIGGER IF EXISTS trg_properties_metadata ON observed_properties;
-- CREATE TRIGGER trg_properties_metadata
-- AFTER INSERT OR UPDATE OR DELETE ON observed_properties
-- FOR EACH ROW
-- EXECUTE FUNCTION notify_metadata_change('property_id');

-- DROP TRIGGER IF EXISTS trg_datastreams_metadata ON datastreams;
-- CREATE TRIGGER trg_datastreams_metadata
-- AFTER INSERT OR UPDATE OR DELETE ON datastreams
-- FOR EACH ROW
-- EXECUTE FUNCTION notify_metadata_change('datastream_id');