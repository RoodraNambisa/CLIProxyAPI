# ChatGPT Web browser region

## Configuration

This feature affects ChatGPT Web only. Both automatic switches default to off.
The request environment is separate from persistent Persona, device identity,
cookies and browser-environment identifiers.

```yaml
chatgpt-web:
  timezone: UTC
  # timezone-offset-minutes: 0
  browser-region:
    auto-timezone: false
    auto-language: false
    language: ""
    lookup-url: "https://ipwho.is/{ip}"
    lookup-timeout-seconds: 8
    cache-ttl-seconds: 21600
    route-cache-size: 4096
    ip-cache-size: 4096
```

- Automatic timezone uses the returned IANA zone and computes its current DST
  offset when a request starts. It does not inherit a manual offset override.
- Automatic language selects a regional default through `x/text/language`. An empty manual language uses the credential.
- Metadata requests follow the already resolved route. They have no account
  authorization, cookies or device identity and never change proxy bindings.
- A URL containing `{ip}` uses an official anonymous trace to observe the exit,
  then queries that exact IP. Both requests use the selected route. A URL without
  the placeholder uses the lookup service's observed exit, explicitly labeled
  as such. Rotating and destination-dependent proxies can produce different exits.
- The lookup service must support HTTPS and return `success`, `ip`, `country_code`,
  optional `region_code`, and `timezone.id`. Responses are limited to 64 KiB.
  Redirects are not followed. Returned query IPs and IANA zones are validated.

The standard service documents its response contract and rate limiting at
[ipwhois.io/documentation](https://ipwhois.io/documentation). A compatible service
can be configured without changing provider execution behavior.

## Lazy refresh contract

There is no scheduled full scan. Business requests read memory and enqueue at
most one refresh per route without waiting. Provider-owned work is limited to
two workers and 256 waiting jobs; workers start only when needed.

The route TTL is a soft refresh interval with 20 percent jitter. Successful IP
metadata is fresh for at most 24 hours. Expiry does not delete successful values:
applicable stale values serve requests while a refresh runs or fails. If no
applicable successful value exists, manual settings and credential/default
values apply. A newly observed IP invalidates the previous exit's region.

Failures use lazy exponential retry cooldown, starting at approximately 30
seconds and capped at 30 minutes. Valid `Retry-After` values may extend it. The
end of cooldown does not itself start work. Known identical IP lookups coalesce.

Route keys identify the selected proxy independently of the account. Raw proxy
authentication stays private. Both LRU capacities are configurable positive
integers; large independent active route sets may require larger caches.
Shrinking evicts least-recently-used entries. Changing the TTL recomputes refresh
eligibility without issuing requests. Changing the lookup service invalidates
its results. Generation checks prevent canceled, old work from publishing.
Shutdown cancels probes and releases pending jobs and caches. Nothing is persisted.

One logical execution or login flow pins its environment. Header language,
request timezone, proof data, Go VM and SDK receive the same snapshot. Temporary
values do not enter credential persistence. Remote Sentinel responses declare
`browser-region-v1`; unsupported nodes cannot silently discard locale data and
follow the configured local fallback policy or return an incompatibility error.

## Management

All paths are relative to the existing authenticated management prefix:

| Method and path | Behavior |
| --- | --- |
| `GET /chatgpt-web/browser-region` | Effective settings, including manual timezone/offset |
| `PATCH /chatgpt-web/browser-region` | Supplied fields only; validate, persist atomically, hot reload |
| `GET /chatgpt-web/browser-region/preview?auth_index=INDEX` | Read-only route/cache preview; no network or binding allocation |
| `POST /chatgpt-web/browser-region/refresh` | Body `{"auth_index":"INDEX"}`; enqueue/coalesce and return 202 |

PATCH uses the browser-region keys above plus `timezone` and
`timezone-offset-minutes`. Setting the offset to `null` restores DST derivation.
Queue saturation/cooldown returns 429 with `Retry-After`; an unresolved route
returns 409 on refresh. Startup initialization/failure blocks mutations.

The ChatGPT Web configuration panel exposes these fields, paginated credential
search and saved-configuration previews. It displays fresh/stale/fallback sources,
age and safe error reasons. Preview reads do not apply unsaved drafts. Polling
is bounded and can be resumed explicitly. Connection-scoped requests and aborts
prevent late responses from overwriting another server's state. Unsupported
backends are shown as unavailable.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| The first request uses the manual setting | Wait for the route lookup to finish. Start a new request to use the refreshed value. |
| A preview reports stale metadata | Check the lookup service, route availability and retry interval. A failed refresh can leave the last valid value in use. |
| Two routes show different regions | Check which exit the lookup service observed. A rotating proxy may use a different exit for different destinations. |
| A refresh was accepted but the preview has not changed | A 202 response means the service queued or joined a job. Reopen the saved preview after the job finishes. |

Use the [region lifecycle tests](../internal/auth/chatgptweb/browser_region_lifecycle_test.go) and [manual policy tests](../internal/auth/chatgptweb/browser_region_test.go) to check policy changes without a live account.

```sh
go test -mod=readonly ./internal/auth/chatgptweb -run 'BrowserRegion|ManualProxyRegion'
```

When reporting an issue, include the selected mode, cache status and error category. Remove credentials, device identifiers, private endpoints and proxy details from examples.
