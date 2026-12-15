# FSCAN boundary resources

FSCAN returns object observations from a versioned PostGIS polygon dataset. Register an object resource with adapter `fscan` on the Resources service after provisioning the database. Resource validation checks that the active dataset is readable and contains features.

| Resource parameter | Value |
| --- | --- |
| `database` | `postgresql://db.example.org:5432/boundaries`, without credentials or URL options |
| `dataset` | The provisioned dataset key, for example `watersheds` |
| `credentialId` | ID or name of a Basic username/password set in the Resources credential vault |
| `loopbackWithoutTls` | Optional. Enable only for a local fixture on `127.0.0.1` or `[::1]` |

Bind the Basic credential set to `https://db.example.org:5432/boundaries` in the k.LAB 1.0 vault. The HTTPS spelling identifies the host, effective PostgreSQL port and database for vault matching. Database traffic uses PostgreSQL with `sslmode=verify-full` and the PostgreSQL JDBC trust configuration. Grant the credential to the k.LAB users or groups authorized to read that dataset. Use a database role with `USAGE` on schema `fscan` and `SELECT` on `fscan.active_datasets` and `fscan.features`. For datasets with different permissions, restrict roles with PostgreSQL row-level policies on both tables, or use separate databases and credentials.

## Selection

| URN fragment | Selection |
| --- | --- |
| None | Find the best fit within ranks `requestRank - 1` through `requestRank + 2`. Rank comes from the WGS84 bounding-box span. Maximize the area of feature overlap with the request envelope divided by the envelope area, considering only features with positive overlap with the request shape. Equal scores sort by ascending level and stable source/feature ID. An empty rank window returns no feature. |
| `#coverage` or `#mode=coverage` | Use the best fit's level and return candidates covering the request. Each candidate must have positive overlap and at least `min` of its own area within the request shape. The default `min` is 0.05. |
| `#coverage&levelPolicy=finer` | Use the next higher configured level in the same revision. An absent finer level returns an empty result. |
| `#level=2` or `#coverage&level=2&min=0.25` | Select a level directly. With `level` alone, include polygons with positive area inside the request. With coverage, apply the coverage threshold. |
| `#id=basins.731` | Look up the stable source and feature identifier in the active resource dataset, even outside the request extent. |

PostGIS narrows the search with indexed bounds, dataset, revision and rank or level. Exact polygon intersections use the full source geometry, including holes. Areas are measured in EPSG:6933. The adapter returns full polygons by default. `intersect=true` clips results to the request shape. On regular grids, simplification defaults to one cell width in the analysis projection, and `buffer` adds the specified number of cell diagonals before simplification and clipping. Use `simplify=false` to preserve polygon detail. Buffer and simplification have no effect without a regular grid. Longitudes are planar in WGS84 during intersections. Split any shapes that cross the antimeridian before loading them.

Returned objects preserve typed source attributes. FSCAN supplies `fscan.feature_id`, `fscan.collection_id`, `fscan.revision`, `im:min-spatial-scale`, and the look-up URN in `im:feature-urn`. Best-fit and coverage queries also include the corresponding overlap ratio in `fscan.coverage_factor`. Object identity is stable across revisions when the resource, source and feature ID are unchanged.

## Import shapefiles and refresh the index in Resources

Apply [the PostGIS schema](fscan-postgis.sql) once as the database administrator. Use the existing read credential for queries and configure a second Basic vault set, `writerCredentialId`, for index staging at the same endpoint. The staging role needs `USAGE` on schema `fscan`, `SELECT` and `INSERT` on `fscan.revisions`, and `INSERT` on `fscan.features`. For shared databases, apply dataset-specific row-level policies to both roles. The staging role does not need permission to change `fscan.active_datasets`.

Upload a ZIP using the **`fscan.shapefiles`** Resources import schema. Put `manifest.json` and all shapefile components at the ZIP root. Each layer needs a `.shp`, `.shx`, `.dbf`, and either a `.prj` or an explicit source CRS. A `.cpg` or `charset` supplies the DBF character encoding. The numbered `filesource.importN.name`, `.level`, and `.label` keys match the legacy configuration. Numbers can be sparse.

```json
{
  "urn": "local:alice:hydrology:watersheds",
  "database": "postgresql://db.example.org:5432/boundaries",
  "dataset": "watersheds",
  "credentialId": "watersheds-read",
  "writerCredentialId": "watersheds-index",
  "filesource.import1.name": "regions.shp",
  "filesource.import1.level": 0,
  "filesource.import1.label": "NAME",
  "filesource.import1.id": "REGION_ID",
  "filesource.import3.name": "catchments.shp",
  "filesource.import3.level": 2,
  "filesource.import3.label": "${NAME} (level ${LEVEL})",
  "filesource.import3.id": "BASIN_ID"
}
```

A label can be a DBF field or a template with `${FIELD}`, `${ID}`, and `${LEVEL}`. A missing plain label field falls back to the feature ID. Set `.id` to a stable DBF column to keep identities if records are reordered. When omitted, FSCAN uses the shapefile record ID. The optional `.source` overrides the source key, which otherwise comes from the shapefile basename. To preserve legacy `#id=table.fid` lookups, use that table name as `.source` and retain the original `fid` in the configured ID column.

Run **`fscan.index`** with the property `urn` to rebuild from the saved bundle. Upload a new ZIP to the same URN to replace the layers or their configuration. The resource owner needs Resources create permission for the first upload and update permission for refresh. These operations run on the owning local Resources service.

Each load validates and stages every layer in one database transaction, and inserts build the spatial and scale indexes on the new revision. Resources then validates and saves a new resource version pointing to that revision. Encodes use the revision on the retrieved descriptor. A failed layer load rolls back the database transaction. A catalog rejection can leave a staged revision available for administrative cleanup, while the saved resource still points to the prior index. Retain the revisions referenced by saved resource versions and in-flight reads.

## Register an externally managed dataset

Apply [the PostGIS schema](fscan-postgis.sql) as the database administrator or migration role. Stage each input layer in PostGIS with a loader such as `ogr2ogr`. For each legacy `filesource.importN` entry, choose a stable source key, use its configured level, and map the label and feature ID to staged fields. To preserve old `#id=table.fid` lookups, use the old table name as the source key and the original `fid` as the feature ID. The loader must resolve label expressions and assign the source layer's actual CRS before transforming geometries.

Load all layers into a new revision and activate it in a single transaction. For example, given a staging table with `boundary_id`, `label`, `kind` and `geom` columns:

```sql
BEGIN;
INSERT INTO fscan.revisions(dataset, revision) VALUES ('watersheds', 2);
INSERT INTO fscan.features(dataset, revision, source, feature_id, level, label, attributes, geom)
SELECT 'watersheds', 2, 'basins', boundary_id::text, 1, label,
       jsonb_build_object('kind', kind),
       ST_Multi(ST_Force2D(ST_Transform(geom, 4326)))
FROM staging.basins;
SELECT fscan.activate_revision('watersheds', 2);
COMMIT;
```

The schema checks polygon type, CRS, validity, stable ID uniqueness and row size. The activation function rejects empty revisions. A failed transaction leaves the previous revision active. Keep previous revisions for rollback and in-flight reads. The adapter uses a repeatable-read transaction so a query sees one revision throughout. Use this workflow for preloaded resources that follow the database active pointer.

## Integration test

Run against an empty, disposable `fscan_fixture` database with PostGIS available and the local fixture's `postgres` password set to `fscan_fixture_admin`. The test creates a read-only role and synthetic dataset and invokes validation and encoding through the component registry. Supply the published loopback port with `mvn -Dtest=FscanAdapterTest,FscanRefreshTest -Dfscan.test.port=<port> test`. The fixture test is skipped when the port is absent.
