# Traffical Python SDK in a FastAPI service

A small feed service that integrates the [Traffical Python SDK](https://pypi.org/project/traffical/)
the way a production service would. `GET /feed` returns a ranked list of items. The ranking weights
and the page size are not in the code. They are Traffical parameters, so a new value, an A/B test
or a rollout of one is a change in Traffical and not a deploy of this service.

The repository shows:

- the feed's values lifted into typed parameters, with defaults that keep today's behaviour
- one `decide()` call per request, read into a checked `FeedParams` object
- six bundles that take the same code from "nothing changed" through an A/A test, an A/B test, a
  rollout and a new default
- one SDK client per process, created and closed in the FastAPI lifespan
- `/healthz` and `/readyz` built on the SDK's diagnostics
- two ways to get assignment rows into your own event pipeline, in a shape that a Traffical
  assignment definition can read, with no events sent to Traffical
- a bundle cache on a volume, dedup cache sizing and a Kubernetes manifest
- a checklist for a first rollout that starts with an A/A policy

It needs Python 3.10 or newer, [uv](https://docs.astral.sh/uv/) and `traffical` 0.4.1 or newer.

## The parameters

[Parametrization](https://docs.traffical.io/concepts/parametrization) is the idea behind this
service: change the code once so that it reads a value, and every later value is a config change.

| Parameter | Default | Range | What it does |
|---|---|---|---|
| `feed.ranking.recency_weight` | 1 | 0 to 1 | Weight of an item's recency in its score |
| `feed.ranking.popularity_weight` | 0 | 0 to 1 | Weight of an item's popularity in its score |
| `feed.ranking.recency_half_life_hours` | 24 | 1 to 168 | Hours after which the recency score has halved |
| `feed.page_size` | 10 | 1 to 50 | Items in one response |

They are defined in two files, and `tests/test_parameters.py` fails when the two disagree:

- [.traffical/config.yaml](.traffical/config.yaml) is the
  [config-as-code file](https://docs.traffical.io/tools/config-file). `traffical push` syncs it to
  the project, and Traffical enforces the ranges whenever someone edits a value.
- [feed_service/parameters.py](feed_service/parameters.py) holds the same keys, defaults and
  ranges for the code.

Three choices in these files are worth copying.

The parameters are the values themselves, not a switch between two rankings. A parameter such as
`feed.ranking` with the values `recency` and `popularity` could only ever compare two rankings
that someone had already written. With weights, a third and a fourth ranking are config changes.

The defaults are the feed as it was before it had parameters: newest first, ten items. A recency
weight of 1 and a popularity weight of 0 give exactly that order, so adding the parameters changed
nothing for any user.

The three ranking parameters are in one layer and the page size is in another. A test of the
ranking and a test of the page size can then run at the same time, and a user is assigned in each
of them independently.

## Run it offline

No Traffical account is needed. The service resolves against a bundle file in `bundles/`, and a
fake collector on your machine stands in for your event pipeline.

Install the dependencies:

```bash
uv sync
```

Start the fake collector in one terminal:

```bash
uv run python -m demo_tools.fake_collector --port 8001 --write-key demo-write-key
```

Start the service in a second terminal:

```bash
export TRAFFICAL_BUNDLE_FILE=bundles/03_ab.json
export COLLECTOR_URL=http://127.0.0.1:8001/v1/batch
export COLLECTOR_WRITE_KEY=demo-write-key
uv run uvicorn feed_service.app:app --port 8000
```

Ask for a feed in a third terminal:

```bash
curl -s 'http://127.0.0.1:8000/feed?user_id=user-1'
```

The answer carries the parameter values it was built with and the reason for them:

```json
{
  "user_id": "user-1",
  "parameters": {
    "recency_weight": 1.0,
    "popularity_weight": 0.0,
    "recency_half_life_hours": 24.0,
    "page_size": 10
  },
  "items": [{"id": "item-01", "title": "Sourdough starter, day one", "age_hours": 2, "likes": 14}],
  "decision_id": "dec_01M9MYAAPRDGZDWNBWZW5RAAME",
  "reason": "resolved"
}
```

The example is shortened to one item.

Now send requests for 2,000 users and look at what reached the collector:

```bash
uv run python -m demo_tools.simulate_traffic --users 2000
```

```bash
curl -s http://127.0.0.1:8001/summary
```

The script prints how many requests were answered with each set of values. The summary counts
rows and distinct users per policy, allocation and row type. With `03_ab.json`, 978 users land in
`control` and keep the default weights, and 1,022 land in `blend` with weights of 0.6 and 0.4. `curl -s
http://127.0.0.1:8001/messages` shows the raw track calls.

Stop the service with Ctrl+C. Rows that were still queued are delivered before the process exits.

## One deploy, then values

The six files in `bundles/` are six states of one Traffical project. The service code is the same
for all of them. To see that, run the service against a file and replace the file while the service
runs.

Stop the service, copy the first bundle to a working file and start again with that file:

```bash
cp bundles/01_defaults.json live-bundle.json
```

```bash
export TRAFFICAL_BUNDLE_FILE=live-bundle.json
uv run uvicorn feed_service.app:app --port 8000
```

Then move to the next state as often as you like. Copy a bundle over the working file, tell the
service to fetch now, and send traffic:

```bash
cp bundles/03_ab.json live-bundle.json
```

```bash
curl -s -X POST http://127.0.0.1:8000/internal/refresh-config
```

```bash
uv run python -m demo_tools.simulate_traffic --users 2000
```

Without the second command the SDK picks the new file up at its next refresh, after 60 seconds at
most. This is what each state does to 2,000 simulated users:

| Bundle | What changed in Traffical | Values the users get |
|---|---|---|
| `01_defaults.json` | The parameters exist. No policy | Everyone: weights 1 and 0. No assignment rows |
| `02_aa.json` | An A/A policy whose two allocations both set the default weights | Everyone: 1 and 0. 978 users in `a`, 1,022 in `b` |
| `03_ab.json` | An A/B policy, `control` against `blend` | 978 users: 1 and 0. 1,022 users: 0.6 and 0.4 |
| `04_rollout.json` | `blend` rolled out to a quarter of the users | 520 users: 0.6 and 0.4. 1,480 users: 1 and 0 |
| `05_new_default.json` | 0.6 and 0.4 are the parameter defaults. No policy | Everyone: 0.6 and 0.4. No assignment rows |
| `06_next_tests.json` | A four-way test of the weights, and a page size test for iOS users in the second layer | Four weight pairs with 458 to 539 users each. Of 667 iOS users, 322 get a page of 6 |

In `05_new_default.json` the winner is the parameter default. The code still holds 1 and 0 in
`parameters.py`. Those are now only the values the service falls back to when it has no bundle, and
they can follow at the next regular deploy.

`06_next_tests.json` is the reason to parametrize the values and not a variant name. The four-way
test and the page size test use values nobody had in mind when the code was written, and one of
them only applies to requests with `platform=ios` in the context.

A parameter can only choose between behaviours the code already has. A new signal in the score,
for example a penalty for showing the same author twice, is a code change that adds a parameter.
After that deploy its value is config again.

## How the SDK is integrated

[feed_service/traffical_client.py](feed_service/traffical_client.py) builds the client. The
lifespan in [feed_service/app.py](feed_service/app.py) creates it at startup and closes it at
shutdown. The snippets in this section are shortened, the files have the full code.

```python
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings.from_env()
    pipeline = AssignmentPipeline.start(settings, on_error=log_contained_error)
    traffical = build_traffical_client(settings, assignment_logger=pipeline.sink)
    ready = await asyncio.to_thread(traffical.wait_for_ready, 5.0)
    if not ready:
        logger.warning("No Traffical bundle after 5.0 s, serving defaults until one arrives")
    app.state.traffical = traffical
    try:
        yield
    finally:
        await asyncio.to_thread(traffical.close, 5.0)
        await asyncio.to_thread(pipeline.close, 5.0)
```

The handler gets the client as a dependency. It asks Traffical once for every parameter the feed
reads, ranks with the result and records the exposure:

```python
Traffical = Annotated[TrafficalClient, Depends(get_traffical)]


@app.get("/feed")
async def feed(traffical: Traffical, user_id: str, platform: str | None = None) -> FeedResponse:
    context = {"userId": user_id, "platform": platform}
    decision = traffical.decide(context, FEED_DEFAULTS)
    params = FeedParams.from_decision(decision)
    items = rank(CATALOGUE, params)
    traffical.track_exposure(decision)
```

Five things in that code are deliberate.

`wait_for_ready(timeout=...)` waits for the first bundle, but a service that cannot get one still
starts. It serves `FEED_DEFAULTS`, the SDK keeps fetching in the background, and
`decision.metadata.reason` is `"no-bundle"` until a bundle arrives. No SDK method raises into the
handler.

`decide()` is one call for all four parameters. It is a lookup against the bundle in memory, takes
well under a millisecond and makes no network call, so the handler calls it directly from
`async def`.

The context says who is asking. `userId` is the unit key the project buckets on. `platform` is
there for policies that only apply to part of the traffic, such as the page size test in
`06_next_tests.json`.

`FeedParams.from_decision()` checks what `decide()` returned. Config changes without a deploy, so
a resolved value is input like any other. A value that is not a number becomes the default, and a
number outside the range is moved to the nearest limit. The ranking code only ever sees a
`FeedParams` object and holds no weight of its own.

`close()` is bounded. The lifespan closes the client first and the pipeline second, so the sink's
last flush sees every row. `Settings.shutdown_budget_seconds` adds up the worst case, which is
16.6 seconds with the defaults.

## Uvicorn and gunicorn

Use the FastAPI lifespan as the hook in both cases.

Under uvicorn the lifespan runs once in the server process. With `uvicorn --workers N` it runs once
in each worker process.

```bash
uv run uvicorn feed_service.app:app --port 8000
```

Under gunicorn with uvicorn workers each worker runs the lifespan after gunicorn forked it. Each
worker has its own client, its own sink and its own connection to the collector. You do not need
the `post_fork` or `worker_exit` server hooks, and nothing is created in the master process.

```bash
uv run gunicorn -c gunicorn.conf.py feed_service.app:app
```

[gunicorn.conf.py](gunicorn.conf.py) sets `worker_class = "uvicorn_worker.UvicornWorker"` and a
`graceful_timeout` of 30 seconds. Gunicorn kills a worker that takes longer than that to stop, so
keep `graceful_timeout` above the shutdown budget.

The SDK client itself survives a fork. This service still creates everything in the lifespan,
because the collector's HTTP client in `CollectorForwarder` should not be shared between processes.

## Health and readiness

Both endpoints read `traffical.get_diagnostics()`, which is cheap enough to call on every probe.

`GET /healthz` is the liveness probe. It answers 200 for as long as the process answers at all. A
missing bundle or a failing collector is not fixed by a restart, so neither fails this probe.

`GET /readyz` is the readiness probe. It answers 503 until the client holds a bundle. Set
`READYZ_REQUIRES_BUNDLE=false` if you would rather serve defaults than hold traffic back. With the
default, a new pod takes no traffic until it can assign users, and an outage of the config endpoint
cannot take away pods that already hold a bundle. With `false`, a pod that starts during such an
outage serves every user the default values and logs no assignments until the fetch succeeds.

Both return the same body:

```json
{
  "status": "ok",
  "traffical": {
    "has_bundle": true,
    "config_version": "2026-01-01T00:00:00.000Z",
    "consecutive_config_fetch_failures": 0,
    "resolution_errors": 0,
    "dropped_assignment_logs": 0,
    "dropped_event_logs": 0,
    "last_error": null
  },
  "assignment_sink": {"queue_size": 0, "delivered": 4000, "failed": 0, "dropped": 0}
}
```

The example leaves out a few counters. What to watch:

| Field | Meaning when it is not at its healthy value |
|---|---|
| `has_bundle` | `false`: every request gets the defaults |
| `config_version` | Does not change after you publish: this process is not refreshing |
| `consecutive_config_fetch_failures` | Above 0: refresh is failing and the values may be stale |
| `resolution_errors` | Grows: `decide()` hit an error and returned the defaults |
| `dropped_assignment_logs`, `dropped_event_logs` | Grows: a logger callback raised |
| `assignment_sink.failed` | Grows: the collector refused batches after all retries |
| `assignment_sink.dropped` | Grows: the queue was full and the oldest rows were discarded |

`status` is `degraded` while there is no bundle or the last config fetch failed. The counters only
ever grow during the life of a process, so alert on their rate and not on their value.

The sink's counters are separate from the client's. The client does not know what happens to a row
after the sink accepted it, which is why the service reports both.

The `on_error` hook in `traffical_client.py` sends every error the SDK contained to the
`feed_service.traffical` logger, with the traceback. The SDK calls it at most once every five
minutes for each distinct failure. Put your error tracker's capture call there if you use one. The
same function is the sink's `on_error`, so a failing collector is reported the same way.

`POST /internal/refresh-config` calls `traffical.refresh_config()`, which fetches the bundle now
instead of at the next interval. Keep that route off the public network.

## Getting assignment rows into your own pipeline

The client runs with `disable_cloud_events=True`, so it sends no events to Traffical. The only
request it makes to Traffical is the bundle fetch. Assignment rows reach your pipeline in one of
two ways, chosen with `ASSIGNMENT_DELIVERY`.

### Option A: the service forwards the rows

`ASSIGNMENT_DELIVERY=server` is the default. The client's `assignment_logger` is a `BatchingSink`,
which only appends the row to a queue in memory. A background thread hands batches to
`CollectorForwarder`, which posts them to `COLLECTOR_URL`. `AssignmentPipeline` in
[feed_service/forwarding.py](feed_service/forwarding.py) creates the two:

```python
forwarder = CollectorForwarder(collector_url, write_key)
sink = BatchingSink(forwarder, batch_size=100, flush_interval_seconds=1.0)
traffical = TrafficalClient(
    TrafficalClientOptions(..., assignment_logger=sink, disable_cloud_events=True)
)
```

Each row becomes one Segment-compatible `track` call. The write key is the basic auth user name.

```json
{
  "type": "track",
  "event": "Experiment Assignment",
  "messageId": "asn_01M9MYAAPRAX5W500NHVGKK00H",
  "timestamp": "2026-01-15T10:55:56.120Z",
  "userId": "user-1",
  "properties": {
    "assignment_id": "asn_01M9MYAAPRAX5W500NHVGKK00H",
    "source_type": "exposure",
    "assigned_at": "2026-01-15T10:55:56.120Z",
    "unit_key": "user-1",
    "unit_key_field": "userId",
    "policy_key": "feed-ranking-blend",
    "allocation_key": "control",
    "layer_id": "layer_feed_ranking",
    "decision_id": "dec_01M9MYAAPRDGZDWNBWZW5RAAME",
    "config_version": "2026-01-03T00:00:00.000Z"
  }
}
```

`properties` is `assignment_row(entry)` from
[feed_service/assignment_rows.py](feed_service/assignment_rows.py). The example shows ten of its
columns. `messageId` is the row's `assignment_id`. The SDK derives it from the decision, the layer, the policy and the row
type, so a collector that deduplicates on `messageId` can receive a retried batch without counting
it twice.

The forwarder sends the unit key as `userId` or as `anonymousId`. It decides per row from
`entry.unit_key_field`, the name of the context field the SDK read the unit key from:

| `unit_key_field` | Sent as |
|---|---|
| a name listed in `COLLECTOR_ANONYMOUS_UNIT_FIELDS` | `anonymousId` |
| any other name, for example `userId` | `userId` |
| `None` | `anonymousId` |

The default list is `anonymousId`, `anonymous_id`, `deviceId`, `device_id`, `sessionId` and
`session_id`. The field is `None` only in the SDK's server evaluation mode, which this service
does not use. An id of unknown kind goes out as anonymous, so it is never attached to a user
profile by mistake. `assignment_row()` writes `unit_key_field` into the row, so the kind of id is
still known in the warehouse.

What to expect from this path:

- The SDK calls the logger for `decide()` with type `decision` and for `track_exposure()` with type
  `exposure`. This service does both on every request, so a new user produces two rows.
- The SDK deduplicates per unit, policy, allocation and type for one hour, in each process. Two
  workers that both serve the same user each send that user's rows once, and the two rows have
  different ids because they come from two decisions. Where you analyse the data, deduplicate on
  unit key, policy and type.
- The sink hands the forwarder full batches of `batch_size` rows. Rows that do not fill a batch go
  out once per flush interval. In the offline demo, 4,000 rows at a batch size of 100 reach the
  collector in about 40 requests.
- The forwarder tries a batch three times, then raises. The sink counts the rows as `failed` and
  reports the error. The queue holds 10,000 rows and discards the oldest when it is full. Rows are
  only in memory, so a process that is killed loses what it had queued.
- No request waits for the collector. The tests run the feed against a collector that answers 503
  and against one that is not listening.

### Option B: the caller reports the rows

With `ASSIGNMENT_DELIVERY=response` the service sends nothing. It returns the rows in the response
and the caller reports them through the pipeline it already has:

```python
assignments = [assignment_row(entry) for entry in traffical.assignment_entries(decision)]
```

```json
{
  "user_id": "user-1",
  "parameters": {"recency_weight": 1.0, "popularity_weight": 0.0, "page_size": 10},
  "items": [{"id": "item-01", "title": "Sourdough starter, day one", "age_hours": 2, "likes": 14}],
  "decision_id": "dec_01M9MYAAPRDGZDWNBWZW5RAAME",
  "reason": "resolved",
  "assignments": [
    {
      "assignment_id": "asn_01M9MYAAPRAX5W500NHVGKK00H",
      "source_type": "decision",
      "assigned_at": "2026-01-15T10:55:56.120Z",
      "unit_key": "user-1",
      "policy_key": "feed-ranking-blend",
      "allocation_key": "control",
      "layer_id": "layer_feed_ranking"
    }
  ]
}
```

The example is shortened to one item and a few of the row's columns. The rows have the same
columns as in option A.

`assignment_entries()` applies no deduplication. The caller gets one row per matched policy on
every request and decides how often to report it. A row's `assignment_id` is the same every time
it is produced for the same decision, so a response that is retried or replayed does not create a
second row at a receiver that deduplicates on that id. A new request is a new decision, and its
row has a new id.

To try it, restart the service with `ASSIGNMENT_DELIVERY=response` and let the traffic script play
the caller:

```bash
uv run python -m demo_tools.simulate_traffic --users 2000 --repeat 2 --report-to http://127.0.0.1:8001/v1/batch
```

It sends 4,000 requests and reports 2,000 rows, one per user and policy.

### Using the rows as a Traffical assignment source

Once the rows are in a warehouse table, a Traffical
[assignment definition](https://docs.traffical.io/concepts/warehouse-native#assignment-definitions)
can read them, and Traffical computes the results of a policy from your own data. The row has a
column for each field the definition asks for:

| Field of the definition | Column of the row |
|---|---|
| `entityKey` | `unit_key` |
| `timestamp` | `assigned_at` |
| `policyKey` | `policy_key` |
| `allocationKey` | `allocation_key` |

`policy_key` and `allocation_key` are the keys the policy and its allocations have in Traffical,
so the rows match without a lookup table. Two more columns are on every row. `layer_id` is the
layer the policy belongs to. `source_type` is `decision` or `exposure`.

A definition over a table of these rows:

```sql
SELECT unit_key, assigned_at, policy_key, allocation_key, layer_id
FROM analytics.experiment_assignment
WHERE source_type = 'exposure'
  AND assigned_at BETWEEN '{{start_date}}' AND '{{end_date}}'
```

Declare the signal of that definition as exposure. To keep both kinds of row, leave the filter on
`source_type` out, map the column and declare the signal as mixed. The table name depends on how
your loader names the table of the `Experiment Assignment` event.

`unit_key` is the value the SDK bucketed on, whether the track call carried it as `userId` or as
`anonymousId`. Use it as the entity key, and make sure the tables your metrics read carry the same
id.

`assignment_row()` is the SDK's `entry.to_row()` with four changes. They keep every column
unambiguous when a loader writes the row's columns next to the columns of the track call:

| `to_row()` | `assignment_row()` | Why |
|---|---|---|
| `timestamp` | `assigned_at` | A collector may adjust the track call's own `timestamp` for clock skew. `assigned_at` stays the time of the assignment |
| `type` | `source_type` | Not to be confused with the call type `track` |
| `anonymous_id` | left out | The track call says which kind of id it is, and `unit_key` always has the value |
| not included | `unit_key_field`, `sdk_name`, `sdk_version` | The context field the unit key was read from, and the SDK that made the assignment |

`tests/test_assignment_rows.py` checks for every bundle that each row has the mapped columns and
that its keys are those of a policy and an allocation in that bundle.

### Which one to use

Option A keeps callers unchanged. You pay for it with an outbound connection and a write key in the
service, a queue in memory that a killed process loses, and rows that mean "the service returned
this feed" and not "the user saw it".

Option B needs no queue, no credentials and no outbound call in the service. The caller can report
the row at the moment it renders the feed, which is the better exposure signal. You pay for it in
every caller. Each one has to report the rows and deduplicate them, and a caller that forgets
produces a gap in the data that nothing in this service can detect. If the caller is a browser or
an app, the rows also pass through a device you do not control.

Use A when you own the service but not its callers, or when there are many callers. Use B when one
caller already sends analytics events and you want exposure measured where the feed is shown.

A receiver can deduplicate on `messageId`, which is the row's `assignment_id`, across both
options. The row the service forwards for a decision and the row `assignment_entries()` returns for
that decision carry the same id, and `tests/test_assignment_delivery.py` checks this. That makes a
move from one option to the other safe to do with an overlap. It does not make the two options
equal in volume. Option A sends a user's row once per hour and process, option B returns one on
every request, and rows from different requests have different ids. Whichever you use, count
distinct users per policy in the analysis, not rows.

If your pipeline should carry the SDK's full decision, exposure and track events and not only the
assignment rows, the `event_logger` option takes a `BatchingSink` in the same way.

## Configuration

The service reads these environment variables once at startup.

| Variable | Default | Purpose |
|---|---|---|
| `TRAFFICAL_API_KEY`, `TRAFFICAL_PROJECT_ID`, `TRAFFICAL_ORG_ID` | none | Required unless `TRAFFICAL_BUNDLE_FILE` is set |
| `TRAFFICAL_ENV` | `production` | Environment to resolve for |
| `TRAFFICAL_BUNDLE_FILE` | unset | Resolve against this file and fetch nothing |
| `TRAFFICAL_CONFIG_CACHE_PATH` | unset | File that keeps the last fetched bundle |
| `TRAFFICAL_REFRESH_INTERVAL_SECONDS` | `60` | Bundle refresh interval |
| `TRAFFICAL_READY_TIMEOUT_SECONDS` | `5` | How long startup waits for the first bundle |
| `TRAFFICAL_CLOSE_TIMEOUT_SECONDS` | `5` | Upper limit for the client's `close()` |
| `TRAFFICAL_DEDUP_MAX_ENTRIES` | `100000` | Size of each dedup cache |
| `READYZ_REQUIRES_BUNDLE` | `true` | Whether `/readyz` fails without a bundle |
| `ASSIGNMENT_DELIVERY` | `server` | `server` or `response` |
| `COLLECTOR_URL` | none | Batch endpoint, required for `server` |
| `COLLECTOR_WRITE_KEY` | empty | Basic auth user name for the collector |
| `COLLECTOR_ANONYMOUS_UNIT_FIELDS` | six names, see option A | Unit key fields sent as `anonymousId`, comma-separated |
| `COLLECTOR_TIMEOUT_SECONDS` | `2` | Timeout of one collector request |
| `COLLECTOR_MAX_ATTEMPTS` | `3` | Attempts per batch |
| `ASSIGNMENT_BATCH_SIZE` | `100` | Rows in one batch |
| `ASSIGNMENT_FLUSH_INTERVAL_SECONDS` | `1` | Longest wait before a partial batch is sent |
| `ASSIGNMENT_MAX_QUEUE_SIZE` | `10000` | Rows the sink holds before it discards the oldest |
| `ASSIGNMENT_CLOSE_TIMEOUT_SECONDS` | `5` | Upper limit for the sink's final flush |

A value that cannot be used stops the service at startup with a message that names the variable.

To run against a real project, unset `TRAFFICAL_BUNDLE_FILE` and set the three identifiers, a
server-side API key and `TRAFFICAL_CONFIG_CACHE_PATH`. Point `COLLECTOR_URL` at your collector's
batch endpoint. For Segment that is `https://api.segment.io/v1/batch`.

## Config cache on a volume

`config_cache_path` names a file in which the SDK keeps the last bundle it fetched. A process that
starts while the config endpoint cannot be reached resolves against that file. Without it, such a
process serves defaults to everyone, and users who were in a treatment see the control experience
until the endpoint is back.

Where the file lives decides when it helps. A container's own filesystem is gone when the container
is replaced, which is exactly when a process starts fresh. An `emptyDir` volume survives a container
restart inside a pod but not a new pod. A persistent volume survives both, and if all replicas mount
the same one, a pod that is new because of a deploy or a scale-up starts with the bundle another pod
fetched last. The SDK writes the file through a rename, so replicas can share a path.

The cache belongs to the SDK's own HTTP fetch. With `TRAFFICAL_BUNDLE_FILE` set the service uses a
custom config source, and the SDK then neither reads nor writes the cache file.

## Sizing the dedup cache

`dedup_max_entries` sets the size of the cache that stops the SDK from logging the same assignment
twice. The SDK's default of 10,000 is meant for a single user's device. A full cache evicts its
oldest entry, and that user's next request is logged again.

The SDK's README gives the rule: distinct units a process serves per hour, times the policies a
unit matches, times 2 if you call `track_exposure()`. This service calls `track_exposure()` on
every request, so it needs two entries per user for each policy the user is in. That is one policy
with most of the bundles here and two with `06_next_tests.json`.

An entry costs about 210 bytes, measured with user ids of 17 characters. The service's default of
100,000 entries covers 50,000 users per process per hour with one policy, 25,000 with two, and uses
up to 21 MB in each worker. In
response mode the cache stays empty, because nothing is logged.

Undersizing does not corrupt anything. It produces extra rows for users you have already logged,
which the analysis has to deduplicate anyway.

## Kubernetes

[deploy/kubernetes.yaml](deploy/kubernetes.yaml) is a Deployment with the cache volume, both probes
and a grace period that fits the shutdown budget. The part that matters:

```yaml
spec:
  # Above the shutdown budget: 5 s client + 5 s sink + 6.6 s for one
  # collector call in flight, plus the time in-flight requests take.
  terminationGracePeriodSeconds: 30
  containers:
    - name: feed-service
      env:
        - name: TRAFFICAL_CONFIG_CACHE_PATH
          value: "/var/cache/traffical/bundle.json"
        - name: TRAFFICAL_CLOSE_TIMEOUT_SECONDS
          value: "5"
      volumeMounts:
        - name: traffical-cache
          mountPath: /var/cache/traffical
      readinessProbe:
        httpGet:
          path: /readyz
          port: http
        periodSeconds: 5
      livenessProbe:
        httpGet:
          path: /healthz
          port: http
        periodSeconds: 10
  volumes:
    - name: traffical-cache
      persistentVolumeClaim:
        claimName: feed-service-traffical-cache
```

On SIGTERM a worker finishes its requests and then runs the lifespan shutdown. Kubernetes sends
SIGKILL when `terminationGracePeriodSeconds` is over, and rows still queued at that point are lost.
Keep the limits in order. `close_timeout_seconds` is part of the shutdown budget, the budget stays
below gunicorn's `graceful_timeout`, and `graceful_timeout` stays at or below
`terminationGracePeriodSeconds`.

The manifest assumes an image that contains this repository with its dependencies installed. The
repository does not include a Dockerfile.

## A safe first rollout

The first policy you run should change nothing for users. It tests the integration, not an idea.

1. Deploy the service with the SDK and no policy that touches the feed. This is the state of
   [bundles/01_defaults.json](bundles/01_defaults.json). Every decision has the reason `default`. Check `/healthz` on each replica. `has_bundle` is true, `config_version`
   changes when you publish a config change, and `resolution_errors` stays at 0.

2. Start an A/A policy. Give it the allocation shares you plan to use later, and give every
   allocation the same parameter values. [bundles/02_aa.json](bundles/02_aa.json) shows the shape:
   two allocations of 50 % that both set the default weights.

3. Compare the number of users per allocation with the expected shares. Count distinct users, not
   rows:

   ```sql
   SELECT allocation_key, COUNT(DISTINCT unit_key) AS users
   FROM experiment_assignments
   WHERE policy_key = 'feed-ranking-aa' AND source_type = 'exposure'
   GROUP BY allocation_key;
   ```

   For `n` users and an expected share `p`, one standard deviation of the observed share is
   `sqrt(p * (1 - p) / n)`. With 2,000 users at 50 % that is 1.1 percentage points. A split that
   is off by more than three standard deviations needs an explanation before you go on. Usual
   causes are rows lost on one path, a unit key that differs between requests of the same user,
   and callers that only report for some users.

4. Check that rows arrive once per user and policy. No user may appear under two allocations of the
   same policy:

   ```sql
   SELECT unit_key
   FROM experiment_assignments
   WHERE policy_key = 'feed-ranking-aa'
   GROUP BY unit_key
   HAVING COUNT(DISTINCT allocation_key) > 1;
   ```

   This query must return nothing. Then look at rows per user and type. One process sends a user's
   row once per hour, so the number of rows per user in an hour should not exceed the number of
   worker processes. Many more means the unit key is unstable or the dedup cache is too small. Also
   compare the number of users in the table with the number of users in your request logs. Fewer
   users in the table means rows are lost, and `assignment_sink.failed` and
   `assignment_sink.dropped` say where.

5. Confirm the A/A changed nothing. Your metrics should show no difference between the allocations
   beyond noise. A difference here is a fault in the pipeline or the analysis, and it would show up
   in every later experiment.

6. Ramp. Replace the A/A policy with the real one at a small share, repeat the count check from
   step 3 at that share, watch `/healthz` and your service metrics, then raise the share in steps.
   [bundles/03_ab.json](bundles/03_ab.json) and [bundles/04_rollout.json](bundles/04_rollout.json)
   are the test and the rollout of its winner.

To rehearse steps 2 to 4 on your machine, run the offline demo with
`TRAFFICAL_BUNDLE_FILE=bundles/02_aa.json` and read the collector's `/summary`. Every user gets
the default weights, the shares are 0.489 and 0.511 for 2,000 users, and `repeated_rows` and
`units_in_several_allocations` are 0. `tests/test_feed.py` runs the same check.

## Tests

```bash
uv run pytest
```

```bash
uv run ruff check .
```

```bash
uv run ruff format --check .
```

```bash
uv run mypy
```

The tests run offline against the bundle files and a fake collector on a loopback port. They
cover:

- the parameters in `.traffical/config.yaml`, in the code and in the bundles agree
- the feed runs on the code defaults when no bundle is available
- each of the six bundles gives the values described above, with the same code
- a value that is not a number, or outside its range, never reaches the ranking
- every assignment row has the columns a Traffical assignment definition maps
- rows reach the collector in full batches, as Segment-compatible track calls
- a row has the same id on both delivery options
- a collector that answers 503, or does not listen at all, never fails a request
- shutdown delivers rows that were still queued
- response mode returns the rows and sends nothing
- readiness with and without a bundle, and the `on_error` hook

## Layout

```text
.traffical/config.yaml  the parameters as config-as-code
feed_service/
  app.py                lifespan, /feed, /healthz, /readyz
  parameters.py         parameter keys, defaults, ranges and FeedParams
  ranking.py            the items and the scoring
  traffical_client.py   client options and the on_error hook
  assignment_rows.py    the assignment row and its track envelope
  forwarding.py         the sink and the collector forwarder
  settings.py           environment variables
demo_tools/
  fake_collector.py     local collector with /summary and /messages
  simulate_traffic.py   requests for many users, optionally reporting as the caller
bundles/                six states of one project for offline runs
deploy/kubernetes.yaml  Deployment with probes, cache volume and grace period
gunicorn.conf.py        uvicorn workers and graceful timeout
tests/
```

## Licence

MIT. The Traffical Python SDK is MIT too, and its source is on
[GitHub](https://github.com/traffical/python-sdk).
