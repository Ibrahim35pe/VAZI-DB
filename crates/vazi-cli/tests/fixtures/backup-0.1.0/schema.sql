-- Vazi DB schema-only export (Phase 13)
-- FieldIDs are comments; a logical restore allocates fresh ids in table order.
-- active schema revision 1 fingerprint e6250f146e1b292b

-- table media table_id=1
CREATE TABLE media (
    id BIGINT PRIMARY KEY, -- field_id=1000 canonical_id=1
    name TEXT, -- field_id=1001 canonical_id=2
    data BINARY, -- field_id=1002 canonical_id=3
    blob_id TEXT -- field_id=1003 canonical_id=4
);
