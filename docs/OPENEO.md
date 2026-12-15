# openEO resources

The `openeo` adapter runs numeric raster resources on the owning Resources service. It accepts openEO 1.x API roots and reads a GeoTIFF result onto the invocation grid. The raster pipeline applies `band`, `bandmixer`, `nodata` and `interpolation` in the same way as other geospatial resources. [openEO API](https://api.openeo.org/1.2.0/)

## Configure a resource

Set `serviceUrl` to the versioned API root. Set `credentialId` to an ID or name in that Resources service's k.LAB 1.0 credential vault. The caller needs usage grants and the vault endpoint must cover the API calls. For Basic, the adapter exchanges the stored username and password at `credentials/basic`. A bearer/API key set can hold a backend-ready openEO token, such as `oidc/<provider>/<token>` for a provider that uses that prefix. Renew pre-issued tokens through the vault. Interactive OIDC and token refresh are separate integrations. The adapter sends the backend token only within the configured API root and the credential's endpoint scope. Download links outside the root can use pre-signed HTTPS URLs. [k.LAB external credentials](../../klab-services/docs/CREDENTIALS.md) · [openEO authentication](https://api.openeo.org/#section/Authentication)

Choose a process source.

- Use `processGraph` for JSON containing a process graph or an openEO user-defined process definition with `process_graph` and parameter declarations.
- Use `namespace` for the legacy URL of a process definition document. A migrated resource may instead carry a retained file named `process.json`.
- Use `processId` for a named backend process. The adapter wraps its result in `save_result` with `GTiff` by default. Use `processNamespace` to specify which backend namespace to call.

Put literal inputs in the resource's `arguments` JSON object and use `arg.<name>` in a resource URN to override one. Inline declarations can supply defaults for top-level `from_parameter` references. Bind arguments to the invocation by setting the matching resource properties.

| Property | Argument value |
| --- | --- |
| `space.bbox` | `west`, `south`, `east`, `north` and `crs` in WGS 84 |
| `space.shape` | WGS 84 GeoJSON geometry |
| `space.resolution` | The X cell size in the invocation CRS units |
| `space.projection` | EPSG code when available, otherwise WKT |
| `time.extent` | Two UTC date-times from the event interval, or the invocation interval when there is no timed event |
| `time.year` | The year of one complete UTC calendar-year interval |

For example, set `space.bbox` to `aoi` and `time.extent` to `dates` for an inline graph that uses `{"from_parameter":"aoi"}` and `{"from_parameter":"dates"}` for its load process. Process validation checks the topology and records a definition digest on import. The adapter checks the digest and uses the backend's advertised validation endpoint before submitting new work.

## Execute and resume

Use the ordinary resource reference with `execution=synchronous` (the default) for bounded requests. Choose `execution=batch` for an authenticated caller to create or follow a durable remote job. Both accept the backend's `budget` and `plan` settings. `timeoutSeconds` controls how long a single invocation can follow the work and defaults to 120 seconds for synchronous requests and 600 seconds for batch. Individual HTTP operations have a 60-second ceiling. For multiple GeoTIFF outputs set `resultAsset` to the intended asset key.

With batch execution, repeat the same resource version, caller, endpoint, credential, bound process and target geometry to resume. Resources keeps the job journal in its service data under `openeo/jobs`. The journal contains an opaque title, job ID and phase. A restarted service using that data root can resume polling and obtain a fresh result link. Set a new `batchRunId` when you deliberately want another run of the same inputs.

Resources records creation and start intent before each POST. After a lost create response, it looks up the unique title in the backend's advertised job listing. If the job cannot be identified, the same request fails with the title for reconciliation. A retry of an uncertain start polls the recorded job. These paths avoid submitting a second paid job. When the running adapter receives an interrupted scope it attempts backend cancellation if advertised. A worker interruption or wait timeout can leave the backend job running and the journal usable. For cancellation from a client whose Resources job API only cancels the local wait, cancel the job at the backend. [openEO batch API](https://api.openeo.org/1.2.0/#tag/Batch-Jobs)

## Dataflow display contract

The adapter records `openeo.processGraph` on resource validation and on successful numeric results. It is JSON with `version: 1` and a `graph` containing `nodes` and `edges`. A node has its ID, process name, result flag and optional nested callback graphs. An edge identifies the upstream node, consumer and argument path. The companion `openeo.definitionSha256` identifies the process definition. The display graph excludes arguments' literal values, credentials, request and result URLs, and job state.

Runtime captures the validated graph and definition digest when it binds an openEO resource to a computation. The snapshot lives in `Actuator.getData()` under `openeo.processGraphs`, indexed by computation position, together with the resource URN without its invocation fragment. It is saved in the actuator's existing metadata and reused when the actuator is loaded again.

In the Runtime twin, open **Dataflow**, select an actuator, then open **openEO processes**. Expand the process graph to see the nodes and directed argument dependencies. Expand a callback to see its own processes. The contextualization diagram also shows each openEO graph under its resource computation. **Reload graph** reads the persisted snapshot again. Actuators saved before graph capture have no openEO graph until a computation using a resource with display metadata is bound and saved.
