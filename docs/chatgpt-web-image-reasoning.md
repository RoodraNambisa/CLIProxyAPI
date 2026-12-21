# ChatGPT Web Image Reasoning Modes

`images.chatgpt-web.reasoning-mode` controls the conversation model that invokes
the image tool. It does not select an image engine, change image quality, disable
upstream safety checks, or guarantee that every prompt produces an image.

```yaml
images:
  chatgpt-web:
    upstream-model: auto
    reasoning-mode: instant
```

| Mode | Behavior |
| --- | --- |
| `auto` (default) | Preserve the configured `upstream-model`; do not add a thinking effort. |
| `instant` | Select the cached official Instant category; use the verified `gpt-5-6` carrier when that category is unavailable. Requires `upstream-model: auto` or an empty carrier. |
| `low` | Select an advertised `low` or `min` effort. |
| `medium` | Select an advertised `medium` or `standard` effort. |
| `high` | Select an advertised `high` or `extended` effort. |
| `xhigh` | Select an advertised `extra_high`, `xhigh`, or `max` effort. |

Explicit thinking modes use only capabilities from the selected credential's
cached official model catalog. With an `auto` carrier, the official default
Thinking model is preferred. With a custom carrier, that model must advertise
the requested effort. A missing or unsupported capability produces a local
`chatgpt_web_image_reasoning_unsupported` error before any official request;
existing credential retry limits still apply. The credential is not cooled down
and its fixed-window request allowance is not committed. No silent downgrade or
synchronous model-catalog fetch is performed.

The mode and carrier configuration are pinned for a logical image request,
including credential retries and `n` aggregation. Each credential attempt resolves
its actual model/effort once, and the same pair is used for prepare and submit.
Hot reload affects new logical requests only. Normal chat, image input without
generation, Codex, polling, downloads, and existing moderation classification are
unchanged.

Image prepare and submit both include the website's explicit `picture_v2`
ecosystem mention and `manual_send` metadata. This represents the user's request
to invoke Create Image, instead of relying on a system hint alone. User prompt
content and image attachments are retained.

## Model availability

Model availability can vary by account. For example, a catalog can offer a fixed
Thinking Mini model without allowing the caller to choose a reasoning effort.
Select an effort only when the active model advertises it. A local setting cannot
change the capabilities granted by the provider.

CPA reads the catalog for the selected credential. The
[request policy tests](../internal/runtime/executor/chatgpt_web_image_reasoning_test.go)
cover unsupported settings, model selection and retries. See the
[request guide](../reverse-records/请求链路.md) for upload and completion errors.
