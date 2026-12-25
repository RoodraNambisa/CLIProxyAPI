# Sentinel computation service

[简体中文](sentinel-compute_CN.md) · [Sample configuration](../config.example.yaml)

The default is local computation. Remote computation is opt-in and independent
of image generation, polling, downloads, credentials and official HTTP requests.
Never expose the computation endpoint without authentication. Use HTTPS across
public networks. Cleartext HTTP is accepted only for explicit private IPs and
`localhost`. Keep management keys separate from solver keys.

## Dedicated node

Save the node settings in a separate configuration file and start the dedicated process using that file.

```yaml
host: 127.0.0.1
port: 8317
remote-management:
  secret-key: "replace-with-management-secret"
sentinel-solver:
  enabled: true
  access-path: "/compute/Sentinel"
  api-keys: ["replace-with-solver-secret"]
  sdk-fallback-enabled: false
  memory-budget-mib: 512
```

```sh
./cli-proxy-api --sentinel-solver-only --config /path/to/solver.yaml
```

Management and computation share the main `host`, `port` and TLS settings. There
is no additional solver listener or certificate configuration. An existing HTTPS
reverse proxy can terminate TLS for both surfaces. The management page is
`/management.html`; the example solver health endpoint is
`/compute/Sentinel/health` and requires its own Bearer solver key. A private-looking
path is not encryption and does not replace authentication or HTTPS. Dedicated
mode skips PG/git/object token stores, auth scanning, login/refresh workers,
model updates and proxy routes, even if storage environment variables exist.
Normal proxy instances may enable the computation endpoint on their main listener.
Avoid reusing the same configuration/ports for two local instances.

Legacy `sentinel-solver.listen` and `sentinel-solver.tls` settings are ignored in
YAML and JSON, including old management-client updates. They can remain in an
existing file, but never open a separate listener or load certificates. New
serialized settings omit them; all other settings remain strictly validated.

## Caller

```yaml
chatgpt-web:
  sentinel:
    mode: remote
    sdk-runtime-enabled: true
    remote:
      scopes: [images]
      budget-seconds: 30
      nodes:
        - name: primary
          url: "https://solver.example.com/compute/Sentinel"
          api-key: "replace-with-solver-secret"
        - name: secondary
          url: "https://solver-2.example.com/compute/Sentinel"
          api-key: "replace-with-other-solver-secret"
```

Node URLs contain the complete solver endpoint, with case preserved. A URL with
no path uses `/v1/sentinel`; do not append that default path to a custom endpoint.
The server's `access-path` is independent of `remote-management.access-path`.
Supported values of `scopes` are `images`, `chat`, and `login`. Omitting scopes selects only
images; an explicit empty list selects none. Ordinary chat with an input image
is not image generation. Set `budget-seconds` between 1 and 3,600 seconds (default 30).
The RPC budget is cumulative per challenge round,
including retries, and excludes official HTTP waiting. A shorter parent request
budget always wins. SDK fallback is never attempted after parent cancellation.

New sessions round-robin across available nodes. All stages within one session
stay on the same node/process; do not put a non-sticky load balancer behind one
configured address. A remote failure may use the caller's local fallback,
retaining the original requirements token and challenge. It does not submit a
second image request or cool down an account. Existing local Go implementations
remain the fallback for requirements/proof; the SDK handles Turnstile/Observer.

When the `login` scope is enabled and unavailable computation stops a login,
CPA reports `sentinel_compute_unavailable`. It discards the unfinished login,
preserves the saved account and leaves the account's background retry budget
intact. Check the node's health and configuration before trying again. Account
authentication errors still follow the usual login policy.

## Updates and limits

The node owns immutable compatibility rule generations. New sessions see new
rules, while existing sessions and local SDK reconstruction retain their pinned
rules. Changing `access-path` requires restarting that instance; the old path
remains active until restart so in-flight sessions retain their endpoint. The
status view reports the currently active path and pending restart. Enabling or
disabling the service and updating keys or capacity applies without restart.
Main listener/TLS changes also require restarting the instance. Revoke API keys
only after callers have received the replacement key.

The management endpoint `GET /sentinel-solver` returns settings and runtime
status. If it returns an `ETag`, send that exact value in `If-Match` on
`PATCH /sentinel-solver`. The tag covers the entire configuration file, so
edits to other settings can also cause HTTP 412. Keep the draft and compare
changes before reloading. Refreshing runtime status alone must leave the
draft's version unchanged. Legacy clients may omit the condition.

Each compute node and local fallback owns its SDK download connections. The
default client is created on first use. A retired configuration releases its
connections after its last session ends. A caller-supplied fetcher stays
under the caller's control. Closing a node leaves other instances running.

During shutdown the shared HTTP listener stays open while existing sessions
drain. When the service is enabled, allow 1 to 3600 seconds for
`sentinel-solver.drain-timeout-seconds` (default 120). HTTP shutdown then
uses the top-level `shutdown-timeout` (0 to 3600 seconds, with 0 selecting
the default of 30 seconds). Allow time for both phases in the process
supervisor. An earlier external deadline can shorten the wait.

For rolling updates, run at least two separate solver processes, stop routing
new sessions to the target node, and let it drain before replacing its binary.
Active sessions may fall back locally if a node disappears. Updating a solver
cohosted in the proxy process still requires restarting that proxy process.
An incompatible wire protocol or changed official HTTP choreography may still
require a caller upgrade.

Memory admission reserves 128 MiB per retained session and 96 MiB per active RPC
for bounded VM/input/result/SDK and JSON buffer headroom. Creation reserves both
atomically to avoid exhausting intake capacity before a session can start.
Set `memory-budget-mib` to at least 256 MiB. `max-sessions` is also enforced, but
does not override the memory budget. This reservation is not a hard RSS cap;
leave room for the Go runtime and enforce a container/cgroup memory limit when
needed. Every program also retains its existing steps, values and heap limits.
Use the authenticated health endpoint and management counters to tune capacity.

RPC bodies contain sensitive challenge material. They are never stored in
normal proxy request logs. Solver nodes do not need account tokens, passwords,
cookies, prompts or images. SDK code is fetched only from validated official
HTTPS resources with per-session integrity checks. The v1 API consists of
health, session creation, solve, snapshot, keepalive and idempotent close.
