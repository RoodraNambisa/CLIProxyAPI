# ChatGPT Web Library Cleanup

[简体中文](chatgpt-web-library-cleanup_CN.md) · [Image generation and editing (Chinese)](images_CN.md)

Open **Web library cleanup** on the **Credentials** page. Select
ChatGPT Web credentials, or explicitly select all Web credentials regardless of
page filters, choose concurrency (1-32), and confirm deletion. Automatic cleanup
is a separate, destructive opt-in and is disabled by default.

## Deletion Scope

- All owned, first-party library files found during the inventory are selected,
  including files uploaded manually. Back up anything that must be retained.
- Shared files, third-party mounts, folders and existing trash are excluded.
- This action does not delete conversations or authentication files. It does not
  purge existing trash or implement an undo operation.
- A frozen inventory is collected before deletion. Files created outside CPA
  after inventory are not included. Capacity and rolling upload-rate limits are
  separate; clearing storage does not guarantee a rate limit is lifted.

## Execution

One credential manager runs at most one manual or scheduled cleanup job at a time.
Workers process different credentials concurrently.
Queued credentials remain available until a worker starts their maintenance.
The worker blocks new execution leases for the credential and any known account
aliases, then waits for in-flight execution leases without canceling them.
Deletion uses the credential's own persona and configured proxy. Finishing or
canceling maintenance never changes its persisted enabled/disabled state.

The panel keeps the version of each credential when you select it. For all
accounts, confirmation covers the Web credential list at that point in time.
If an account was replaced under the same name or the selection changed, review
the scope and confirm again. The panel warns when an older server cannot
verify the selection.

The complete inventory is paginated, then deleted in batches of 20. A successful
HTTP response is insufficient: each returned file result must identify the
requested library file and contain `success: true`. Missing or ambiguous results
fail the credential without replaying the deletion. Partial results are retained.
Explicit per-file failures are classified using their `status_code` and safe
error categories. Transient or unspecified rejections retry only the failed
subset, at most twice with cancelable waits of 1 and 2 seconds. Permission, not-found and
invalid-request errors are not retried. Storage usage is read before and after
the operation; the upstream capacity counter can lag behind successful deletion.

Closing the dialog does not stop the job. Cancel stops pending and ongoing work
but does not undo completed deletions. Request-owned connections are closed on
cancellation. The latest progress survives page reloads, but is memory-only and
is replaced by the next job or lost on server restart. Jobs are limited to 50,000
runtime credentials; queued targets retain IDs, not copies of tokens or cookies.

Shutting down the management handler that started a manual job or changing
its credential binding cancels the job and retires its progress. Closing a
handler that only read progress leaves other jobs running. Replacing the
credential store cancels its jobs and removes their visible progress. Files
already deleted cannot be recovered.

Credentials must have usable access tokens. Authentication failures are shown
as such; cleanup does not automatically log in, cool credentials, or change
model usage statistics. Coordinate cleanup schedules when independent managers share an account,
even when both managers run in the same process.

## Automatic Recovery

```yaml
images:
  chatgpt-web:
    auto-cleanup-library-on-full: false
```

When explicitly enabled, an image reference upload rejection carrying the
website's `library_storage_limit_exceeded` or `over_user_quota` code can schedule
a background check. The latter is ambiguous: a generic 429, `throttled`, or an
image generation quota never triggers deletion by itself. After draining the
credential, the worker reads authoritative library usage again. It deletes only
if the library is over its storage limit or remaining bytes cannot fit the
rejected upload. Failed/invalid usage reads fail closed without deletion.

The same safe inventory, maintenance gate, cancellation and progress interface
is reused. No image is automatically resubmitted. Only one manual or automatic
job runs at once; there is no unbounded automatic queue. Automatic checks are
limited to once per account per 10 minutes, with a bounded in-memory cooldown.
Progress labels automatic versus manual jobs. The setting is pinned to the
logical image request, including retries and aggregation. Normal chats and
other providers do not opt into deletion.

## Checking the result

After the job finishes, check the remaining file count and storage usage
separately. Upstream quota counters can lag behind changes to the listing.
An empty listing alone does not confirm that storage has been released.
Check the per-file result category before retrying a failed operation. A
failure on one file does not establish that the account needs a new login.

## Management API

These endpoints use the existing management authentication and access prefix:

- `GET /v0/management/chatgpt-web/library-cleanup`: latest `{ "task": ... }`,
  or `{ "task": null }` before the first job. `?page=1` selects a page of 25
  credential results; aggregate counts always cover the entire job.
- `POST /v0/management/chatgpt-web/library-cleanup`: start a job (202). Send
  `names: ["credential.json"]` or `all: true`, `concurrency: 4`, and
  `confirm_delete_all_files: true`. A concurrent start returns 409.
- `DELETE /v0/management/chatgpt-web/library-cleanup/{id}`: cancel that exact job.

Progress includes credential name, stage, counts, capacity snapshots and safe
error categories. It excludes file inventories, file content, account tokens,
cookies and signed URLs. All upstream errors remain isolated from business
request retry, cooling and usage accounting.

### Confirming the cleanup scope

Read progress first. When the response includes `supports_credential_revisions: true`,
use the matching condition below. The request body limit is 4 MiB.

- For selected files, send `credential_revisions` alongside `names`. Map each
  selected file name exactly once to the `credential_revision` listed when
  you selected it. Keep that revision across pages.
- For `all: true`, send the `selection_revision` from the progress response
  at confirmation time. This avoids sending the entire list. Keep the confirmed
  revision when polling later.

Partial conditions or mixed scopes return 400. If a target changed, the server
returns 409 with `credential_changed` and starts no job for that submission.
Reload the credentials and confirm the scope again. After a timeout, check
progress before resubmitting. Older clients can still omit conditions. In that
case the server can only check for changes after it receives the request.
