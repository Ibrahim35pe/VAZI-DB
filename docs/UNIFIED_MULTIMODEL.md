# Unified multi-model: one query, one transaction, every model

Wave-2 workstream F. Relational rows, JSON documents, graph
traversal, vector similarity and geospatial filtering live in one
engine and compose in **one SQL statement** — no federation, no
client-side stitching. Proven in
`crates/vazi-sql/tests/unified_multimodel.rs`.

## The one-query proof

One table carries four models (`rating` relational, `doc` JSONB,
`embedding` VECTOR, `home` GEO) and an edge table carries the graph:

```sql
SELECT p.id, p.name, p.doc ->> 'kind' AS kind,
       cosine_similarity(p.embedding, '[1,0,0]') AS sim,
       geo_distance_km(p.home, geo_point(30.0444, 31.2357)) AS km,
       g.depth
FROM places p
JOIN graph_traverse('edges', 'src', 'dst', 1, 2) g ON g.node = p.id
WHERE p.id <> 1
  AND p.rating >= 4                                   -- relational
  AND p.doc ->> 'kind' = 'cafe'                       -- JSON document
  AND cosine_similarity(p.embedding, '[1,0,0]') > 0.8 -- vector
  AND geo_within_km(p.home, 30.0444, 31.2357, 25.0)  -- geospatial
ORDER BY sim DESC;
```

The test seeds rows that each fail exactly one model (dissimilar
vector, far away in Alexandria, wrong JSON `kind`, low relational
rating, not reachable in the graph) plus rows that pass all of them
at graph depth 1 and 2. The query returns exactly the passing rows,
with JSON field, similarity, distance in km and graph depth in the
result. A `geo_in_bbox` variant of the same statement returns the
same rows.

## Geospatial SQL functions (new in this wave)

The engine already had a `GEO`/`GEO_POINT` column type, embedded
radius search (`VaziDb::geo_near`) and a persistent grid index
(`search_geo_index`), but no SQL-level distance — so geo could not
join a unified statement. `crates/vazi-sql/src/geo.rs` adds:

| Function | Returns |
|---|---|
| `geo_point(lat, lon)` | GEO value, range-validated |
| `geo_lat(point)` / `geo_lon(point)` | DOUBLE |
| `geo_distance_km(a, b)` or `geo_distance_km(lat1, lon1, lat2, lon2)` | DOUBLE km (haversine, R = 6371.0088 km — same formula as the embedded radius search, so SQL and API agree) |
| `geo_within_km(point, center, radius_km)` or `geo_within_km(point, lat, lon, radius_km)` | BOOLEAN |
| `geo_in_bbox(point, min_lat, min_lon, max_lat, max_lon)` | BOOLEAN; `min_lon > max_lon` wraps across the antimeridian |

A point argument is a GEO value or the `'lat,lon'` text form accepted
on INSERT. NULL in → NULL out. Invalid coordinates are an error,
never silently clamped. Cairo → Alexandria measures ≈180 km.

## One transaction across every model

The same test proves transactional consistency: a single transaction
inserts a relational+JSON+vector+geo row, inserts a graph edge, and
updates a JSON document (`jsonb_set`). The unified query sees all of
it inside the transaction; after `ROLLBACK` every model's write is
gone and the document update is restored. `COMMIT` makes the same
multi-model write durable as a unit. There is no per-model commit —
it is one MVCC transaction over one storage engine.

## Honest limits

- Geo SQL predicates are exact scalar functions over the scan; they
  do **not** use the persistent grid index (that remains an
  embedded-API accelerator via `search_geo_index`). A geo-only filter
  on a large table is scan-priced unless another predicate drives an
  index. Distance is haversine on a sphere, not geodesic/Vincenty.
- `graph_traverse` is BFS over an ordinary edge table (depth,
  direction, path, parent) — not a property-graph query language
  (no Cypher/GQL, no edge-property filtering inside the traversal;
  filter joined columns in `WHERE` instead).
- Vector similarity in a `WHERE` clause is exact over the scanned
  rows; the persisted vector index / ANN path is used through
  `vector_search`, not silently substituted for a scalar predicate.
- JSON is JSONB-style document operations on a column
  (`->`, `->>`, `jsonb_set`, `jsonb_contains`, …), not a separate
  document store with its own collection semantics.
- Time-series (`time_bucket`, `first_by`/`last_by`) and full-text
  search compose the same way but are proven in
  `crates/vazi-sql/tests/advanced_multimodel.rs`, not repeated here.
