# Unified multi-model: one query, one transaction, every model

Relational rows, JSON documents, graph traversal, vector similarity
and geospatial filtering live in one engine and compose in **one
SQL statement** — no federation, no client-side stitching.

## One query, every model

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

Each predicate filters on its own model — relational rating, JSON
`kind`, vector similarity, geospatial radius, graph reachability —
and the result carries the JSON field, similarity, distance in km
and graph depth together. A `geo_in_bbox` variant of the same
statement works the same way.

## Geospatial SQL functions

Alongside the `GEO`/`GEO_POINT` column type, embedded radius search
(`VaziDb::geo_near`) and the persistent grid index
(`search_geo_index`), SQL-level geo functions let distance join a
unified statement:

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

A single transaction can insert a relational+JSON+vector+geo row,
insert a graph edge, and update a JSON document (`jsonb_set`). The
unified query sees all of it inside the transaction; `ROLLBACK`
undoes every model's write together, and `COMMIT` makes the whole
multi-model write durable as a unit — one MVCC transaction over one
storage engine, with no per-model commit.

## How each model executes

- Geo SQL predicates are exact scalar functions (haversine
  distance); the persistent grid index accelerates embedded radius
  search via `search_geo_index`.
- `graph_traverse` is BFS over an ordinary edge table (depth,
  direction, path, parent); filter joined columns in `WHERE`.
- Vector similarity in a `WHERE` clause is exact over the scanned
  rows; `vector_search` provides exact top-k with distance and
  similarity columns.
- JSON documents live in JSONB-style columns with `->`, `->>`,
  `jsonb_set`, `jsonb_contains` and friends, transactional with
  the row.
- Time-series (`time_bucket`, `first_by`/`last_by`) and full-text
  search compose in the same statements.
