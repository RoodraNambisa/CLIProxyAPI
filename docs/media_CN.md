# 视频理解与实时会话

| 需求 | 从哪里开始 | 选择的凭证 |
| --- | --- | --- |
| 在对话中提交录音 | 在 `/v1/responses` 的用户消息里传 `input_audio` | 支持音频输入的 Codex 模型和凭证 |
| 读取已经上传到上游的视频 | `POST /v1/responses`，传上游 `file_id` | 支持 Responses 视频的 Codex API 或 OpenAI 兼容渠道 |
| 应用自行取帧和音频 | `POST /v1/responses`，传 `video_id` 并回应工具调用 | 支持原生视频的 API 渠道，或使用完整历史的 Codex OAuth |
| 从 CPA 临时上传一段 MP4 | 先 `POST /v1/files`，再 `POST /v1/responses` | 有模型和读帧权限的官方 Codex OAuth 账号 |
| Codex Live 语音及视频上行 | `POST /v1/realtime/calls` 或 `POST /v1/live` | 启用 `codex.live-enabled` 的官方 Codex OAuth 凭证 |
| Codex OAuth 直连 Realtime WebSocket | `GET /v1/realtime?model=gpt-realtime-2.1`，升级到 WebSocket | 启用 `codex.live-enabled` 的官方 Codex OAuth 凭证 |
| 实时转写 | `GET /v1/realtime?intent=transcription`，升级到 WebSocket | 开启 `codex.live-enabled` 的官方 Codex OAuth 凭证 |
| 实时翻译 | `GET /v1/realtime/translations?model=gpt-realtime-translate`，升级到 WebSocket | 同上 |
| 项目 Realtime 语音、实时转写和翻译 | [选择项目渠道](#项目-realtime-与文件音频)后使用 `/v1/realtime` 及其子路径 | `multimedia.realtime` 和显式声明的项目模型 |
| 录音转写、翻译和朗读 | `/v1/audio/transcriptions`、`/v1/audio/translations`、`/v1/audio/speech` | 项目音频开关和配置的模型，朗读还须显式选项目渠道 |
| 项目端双向语音和事件 | `GET /v1/live/sessions`，升级到 WebSocket | 声明了 `gpt-live-1.1` 或 `gpt-live-1.2` 的项目渠道（视频用 1.2） |
| 项目端实时语音和单路视频上行 | `POST /v1/live/sessions` | 声明了 `gpt-live-1.1` 或 `gpt-live-1.2` 的项目渠道（视频用 1.2） |

客户端调用以上接口使用 CPA 的调用密钥。管理控制台的登录密钥仅用于管理接口。请先确认所用账号、项目和文件的授权范围。模型目录可见、文件上传成功、视频读取成功是三件事。

## 开关

在「配置面板 → Codex → 实时会话与短视频」按需开启。按上游凭证类型和协议分别开启。Codex OAuth 和项目 API Key 均可使用 `gpt-live-1.2`，各自独立启用，两条 WebRTC 路径共用媒体中继。直接 WebSocket 无需中继。配置可热更新，修改中继参数只作用于新会话。

Codex 客户端用 API Key 登录 CPA 时，密钥用于访问 CPA。普通 Responses 请求由 CPA 调度到合适的账号或渠道。「Codex API」渠道的 `websockets` 控制 Responses WebSocket，不能据此推断上游支持实时语音。项目 Live 的开关是 `multimedia.live-sessions`，默认关闭。

```yaml
multimedia:
  codex-video: false
  live-sessions: false
  live-tools: false
  live-connections: false
  live-storage: false
  realtime: false
  realtime-client-secrets: false
  audio: false
codex:
  live-enabled: false
  live-media-relay:
    mode: auto
    max-sessions: 32
    max-video-kbps: 4000
```

### WebRTC 媒体传输策略

在「配置面板 → Codex → WebRTC 媒体传输」选择策略。保存后只影响新通话，现有通话继续使用建连时的凭证与策略。普通 Responses 和直接使用 WebSocket 的语音、转写及翻译不受影响。

| `codex.live-media-relay.mode` | Codex OAuth | 项目 API Key |
| --- | --- | --- |
| `direct` 直连 | 客户端直接与上游传输媒体，可自行通过 CPA 加入控制连接 | 媒体直连，支持控制的会话可手动附加 |
| `auto` 自动 | 优先直连，CPA 主动接收上游用量。控制通道不可用时按下述条件尝试中继 | 支持控制的渠道优先直连，其余预选中继。每次只提交一份 SDP |
| `relay` 中继 | CPA 转发媒体和事件 | CPA 转发媒体和已协商的事件通道 |

显式模式优先。未填、留空或为 `null` 时沿用旧字段 `enabled`，值为 `true` 时使用中继，其余情况默认直连。其他模式值会导致配置校验失败。旧服务不认识 `mode`，使用前请确认面板显示三个选项。切换版本前核对旧字段的取值。

- **建连前**。使用自动或中继时，先确认中继的 UDP 端口、公网地址、容量及 ICE 设置可用。直连会让媒体服务看到客户端网络出口。控制连接也可能收到转写或其他事件，请按数据处理要求选择。自动采集无需开启请求抓取。
- **选择路径**。Codex 的 `quicksilver=v2` 通话取得上游 ID 后，CPA 在交付 SDP 前连接该通话的控制通道并等待 `session.started`。暂时性连接错误最多重试一次。仍然不可用时，只有成功挂断原通话才会使用同一凭证重新协商一次中继。无法确认清理时返回 `realtime_cleanup_unconfirmed`。原始建连失败、认证拒绝、限流、客户端取消均不会通过重新创建通话绕过。显式指定其他控制协议时直接采用中继。
- **通话中**。同一调用方随后加入时共享控制连接。控制通道中断后只尝试重连原通话，不重放已经发送的命令。客户端拿到 SDP 后，CPA 无法单方面将媒体改走中继。若信令成功但 ICE 或 DTLS 无法连通，请在客户端结束旧通话后用中继重新发起。
- **项目渠道**。自动模式在官方地址优先直连并附加[控制连接](https://developers.openai.com/api/docs/guides/voice-server-controls?api=live)。未知兼容网关先走一次中继。该凭证手动附加成功后，接下来 15 分钟内自动模式可选直连。若网关明确返回 404、405 或 501，后续 15 分钟优先中继。已提交的建连请求可能产生[初始化费用](https://developers.openai.com/api/docs/guides/voice-latency-cost?api=live#webrtc-initialization-charges)，附加失败时只重试控制连接，保留已经创建的媒体会话。

## Codex 录音附件

可在用户消息的 `content` 数组中发送 `input_audio`，在 `audio_url` 放置以 `data:audio/mp4;base64,` 开头的 M4A 数据。先确认模型支持音频输入。录音会随请求发给上游，提交前请确认有权分享。

有些录音虽然使用 `.m4a` 扩展名，实际内容却是带 ADTS 帧头的裸 AAC。Codex 执行器检查内联数据的帧头，在内存中把这类 AAC-LC 重新封装为 M4A，保留原始音频帧。无需安装外部工具或另开多媒体开关。CPA 不会下载远程音频。HTTP、WebSocket 和上下文压缩共用处理逻辑。

Chat Completions 的 `input_audio.data` 和 `input_audio.format` 会随文字按原顺序提交。Codex OAuth 及 OpenAI 官方 Responses 接口使用内联 `audio_url`，函数工具结果中的录音也按此格式转换。自定义 API Key 网关保留原有输入格式。若使用原始 PCM，请注明 `format.type=audio/pcm` 和真实的 `format.sample_rate`，仅支持 8,000 至 48,000 Hz、单声道、带符号的 16 位小端样本。

[官方音频输入限制](https://developers.openai.com/api/reference/resources/responses/methods/create)为每段最长 20 分钟，包含前缀和 Base64 的完整 data URL 最多 50 MiB。CPA 检查可解析的 WAV、M4A、ADTS 和 PCM 时长。其余容器的时长、编解码器和模型支持情况由上游确认。超过限制时请将录音分段，避免自动截断。

单个请求中待封装的 ADTS 数据解码后合计最多 64 MiB，最多 4096 段。格式须保持一致，每帧包含一个音频块。对于损坏、截断或本地无法封装的帧，建议从原始录音重新导出 M4A 或 WAV。更改文件名无法修复音频内容。

## 原生 Responses 视频

请按照[官方视频指南](https://developers.openai.com/api/docs/guides/tools-video-understanding)选择支持该能力的模型和工具格式。服务器执行时，先把文件上传到目标上游项目。将该项目可读取的 `file_id` 传给 CPA，确保配置的密钥有权读取它。多个上游项目不共享文件，建议为测试单独配置模型名和渠道。此路径无需打开本地 MP4 暂存。

```json
{
  "model": "gpt-6.3-astra",
  "tools": [{"type":"video_read","execution":"server"}],
  "input": [{
    "role": "user",
    "content": [
      {"type":"input_video_reference","execution":"server","file_id":"file-EXAMPLE"},
      {"type":"input_text","text":"请说明画面变化及发生时间。"}
    ]
  }]
}
```

应用自行读取时，工具和引用均使用 `execution: "client"`，引用使用 `video_id`。客户端负责保管原视频、按调用参数读取内容、返回对应的 `video_metadata_call_output` 和 `video_read_call_output`。用 `call_id` 对应请求，帧按时间排序。请勿把本地路径、签名地址或调试堆栈写入工具错误。

- API 渠道保留原生工具、调用结果和上游文件引用，使用 `/responses`，支持普通、流式和适用的 WebSocket 请求。上游必须支持相应协议。
- 官方 Codex OAuth 通过函数工具转换客户端读取协议。每轮携带完整的引用、历史调用和结果。带 `previous_response_id` 或已存会话的请求需要原生渠道。支持内联 JPEG、PNG 和合规音频结果，是否接受音频取决于模型和账号。桥接上限为每次请求 128 MiB、1024 帧、256 次调用和 64 MiB 解码后音频。服务器的通用请求上限仍生效。
- `input_video`、`video_url`、混合来源和不支持视频的压缩或计数路径会报错。Payload 规则删掉必要字段或改变视频来源时，CPA 会终止该次请求。

### 用客户端取帧验证模型

客户端取帧不需要开启 `multimedia.codex-video` 或上传整个 MP4。以一段无音频的 3 秒视频为例，先发下面的请求。`sample` 由调用方关联到本机视频。

```json
{
  "model": "gpt-6.3-astra",
  "tools": [{"type": "video_read", "execution": "client"}],
  "parallel_tool_calls": false,
  "input": [{"role": "user", "content": [
    {"type": "input_video_reference", "execution": "client", "video_id": "sample"},
    {"type": "input_text", "text": "请读取 0 到 3 秒的画面，每秒两帧，按顺序描述图形和颜色。"}
  ]}]
}
```

收到 `video_read_call` 后，将响应的 `output` 逐项追加到下一轮 `input`，再追加下面格式的结果。使用模型返回的实际 `call_id`、时间段、采样率和尺寸。下例只展示一帧的数据结构。若要求从 0 秒起每秒两帧，3 秒内需提供 6 帧，时间戳为 0、0.5、1、1.5、2、2.5 秒。保留 `tools`，再次调用 `/v1/responses`。如果先收到 `video_metadata_call`，先按相同流程返回视频时长、宽高、原始帧率和音轨信息。

```json
{
  "type": "video_read_call_output",
  "execution": "client",
  "status": "completed",
  "call_id": "call_EXAMPLE",
  "output": {
    "frames": [{"timestamp_seconds": 0, "image_url": "data:image/jpeg;base64,REPLACE_WITH_JPEG"}]
  }
}
```

## Codex OAuth 临时上传

确认有权把这段录像交给所选账号处理，再开启 `multimedia.codex-video`。在单实例上可用下面的命令验证。设置 `CPA_BASE`（例如 `http://127.0.0.1:8317`）、`CPA_KEY` 和 `CLIP`，并安装 `curl`、`jq`。

```bash
set -eu
: "${CPA_BASE:?}" "${CPA_KEY:?}" "${CLIP:?}"
base="${CPA_BASE%/}/v1"
file_id="$(curl -fsS "$base/files" -H "Authorization: Bearer $CPA_KEY" \
  -F 'purpose=user_data' -F "file=@$CLIP;type=video/mp4" | jq -er '.id')"
trap 'curl -fsS -X DELETE "$base/files/$file_id" -H "Authorization: Bearer $CPA_KEY" >/dev/null' EXIT
jq -n --arg id "$file_id" '{
  model:"gpt-6.3-astra",stream:false,
  tools:[{type:"video_read",execution:"server"}],
  input:[{role:"user",content:[
    {type:"input_video_reference",execution:"server",file_id:$id},
    {type:"input_text",text:"按时间顺序说明每次画面切换前后的内容。"}
  ]}]
}' | curl --fail-with-body -sS "$base/responses" -H "Authorization: Bearer $CPA_KEY" \
  -H 'Content-Type: application/json' --data-binary @-
```

1. `POST /v1/files` 只在当前进程暂存 MP4，使用无压缩的 multipart 表单。`file-cpav-` 开头的 ID 与调用方绑定。单文件最大 32 MiB，保留 15 分钟。单调用方最多 64 个文件、64 MiB，实例最多 1024 个文件、128 MiB。此预算包含正在接收的文件。进程重启会清空暂存。多实例部署时上传、推理和删除需到达同一实例。
2. 请求进入模型后，CPA 使用同一官方账号上传、读帧和推理。每次限一个本地视频，仅支持非流式 HTTP。按需读画面，最多 4 轮、每轮最多 12 帧，累计帧数据上限 16 MiB。此路径不分析音轨。只有上传成功而没有实际取帧时，不会按视频识别成功处理。
3. 从上传字节开始，不再切换账号重放这次请求。重新提交是一次新请求，可能重复上传和计费。多轮推理的用量合并到一条 Usage 记录，后续步骤失败时保留已完成轮次的计数。
4. 删除或过期后禁止新的引用，正在使用的文件等读者退出后回收。`DELETE /v1/files/{file_id}` 只清理本机暂存。上游已接收的内容遵循该服务的数据保留政策。

此模式依赖 [Codex Apps 的视频工具](https://github.com/router-for-me/CLIProxyAPI/blob/v8.1.31/docs/codex-video.md)。如果当前连接没有 `video_view`，请由客户端取帧。CPA 不会把已上传的视频转交另一个账号。

## Codex OAuth 实时会话

「支持的实时模型」读取 `GET /v0/management/config` 的 `codex-realtime-models`。它展示内置协议能力，账号可用范围还受模型注册、排除规则、前缀和调用方权限限制。普通聊天、Responses 和 compact 请求不能用实时音频模型替代文本模型。

- Live 对话模型用 WebRTC，可选 `gpt-live-1.2` 和 `gpt-live-1.2-codex` 等。客户端先发 SDP，再用通话 ID 加入控制连接。直接向 `GET /v1/live` 新建 WebSocket 会收到 `realtime_webrtc_required`。
- Realtime 对话模型支持 WebRTC，也可以在 `GET /v1/realtime?model=gpt-realtime-2.1` 直接建立 WebSocket。新建连接会按各凭证的别名目标筛选协议。协议不匹配时不会重新向另一类上游提交会话。
- 旧版 Codex 客户端可以用 `GET /v1/realtime?intent=quicksilver` 新建语音连接，省略模型时使用 `gpt-realtime-1.5`。此参数由 CPA 识别。出站使用标准 Realtime WebSocket，旧版 `session.update` 中的 `session.type=quicksilver` 转为 `realtime`。旧客户端固定的 `cove` 音色使用上游默认音色，其余音色原样发送。语音会话 ID 和线程 ID 分开传递。对话元数据仅保留最长 256 字节的 `thread_source`。
- 为兼容旧客户端，直接 WebSocket 中的 `gpt-live-1-codex` 仍映射到 `gpt-realtime`。WebRTC 中不带版本号的 `gpt-realtime` 仍映射到 `gpt-live-1-codex`。其他新名称按对应的上游模型发送。

打开 `codex.live-enabled` 后，用 CPA 调用密钥向 `POST /v1/realtime/calls` 提交 WebRTC SDP offer。可直接提交 `application/sdp`，也可提交 `application/json`，字段为 `sdp` 和 `session`。使用响应体中的 SDP answer 建立连接，保留 `Location` 里的通话 ID。

- 省略模型和协议时默认使用 `gpt-live-1.1-codex`。旧版 `quicksilver=v1` 客户端未指定模型时选用 `gpt-realtime-1.5`。显式协议头优先，已配置的模型别名和前缀仍按对应路由解析。版本对应关系见 [Codex 客户端源码](https://github.com/openai/codex/blob/rust-v0.179.0/codex-rs/core/src/realtime_conversation.rs#L2587-L2595)。
- 使用 Live 1.1 或 1.2 提交 WebRTC 请求时，`session` 使用 `model` 和可选的 `instructions` 等字段。CPA 会移除旧版 `session.type=quicksilver`，避免把旧式会话类型混入 Live 请求。
- 原调用方可通过 `/v1/live/{call_id}`、`/v1/realtime?call_id={call_id}` 或 `/v1/realtime?intent=quicksilver&call_id={call_id}` 加入控制通道。加入时沿用通话协商的协议，不再指定模型。通话结束时用同一密钥调用 `POST /v1/realtime/calls/{call_id}/hangup`。只断开控制通道会保留通话。
- 直连或中继均可协商 Opus 和单路 H.264 上行。中继使用 `codex.live-media-relay.max-video-kbps` 限制视频码率。收到视频包只表明传输成功。要验证模型理解画面，请让它识别问题中没有透露的内容。遇到 `delegation.created` 时，工作交给接入端处理，CPA 只转发事件。

### 实时转写与翻译

未选择项目渠道时，这两个专用入口使用 CPA 调用密钥和 Codex OAuth，支持 WebSocket。请勿携带 `call_id` 或 WebRTC 临时密钥。模型可用范围以凭证实际注册的名称为准。

- [转写](https://developers.openai.com/api/docs/guides/realtime-transcription)连接 `/v1/realtime?intent=transcription`。收到 `session.created` 后发送下面的更新，等待 `session.updated` 后再用 `input_audio_buffer.append` 发送音频。关闭自动分段时用 `input_audio_buffer.commit` 提交。可将示例模型换成 `gpt-realtime-whisper`。只开放特定模型或使用前缀时，在握手地址追加 `&model=模型名` 以便选取凭证。未指定时按 `gpt-live-transcribe` 选择凭证，第一次更新可指定该凭证同时支持的另一个转写模型。绑定后切换模型需新建连接。

```json
{"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":null}}}}
```

- [翻译](https://developers.openai.com/api/docs/guides/realtime-translation)连接 `/v1/realtime/translations?model=gpt-realtime-translate`。通过 `session.update` 设置 `session.audio.output.language`，例如 `es`。使用 `session.input_audio_buffer.append` 发送 Base64 编码的 24 kHz 单声道 PCM16 音频。结束时发送 `session.close`，等待 `session.closed`。

## 项目 Realtime 与文件音频

将项目 API Key 放在 OpenAI 兼容或 Codex API 渠道。Base URL 指向 API 根目录，例如 `https://api.openai.com/v1`。在有效的模型列表中填写原名，别名留空或与原名相同。启用相应的 `multimedia` 开关后，用 CPA 的调用密钥访问。项目请求会消耗所选渠道的用量，拒绝或失败时不会改用 OAuth 或另一个项目。

共用入口须带 `X-CPA-Media-Channel: project`。WebSocket 客户端也可改用查询参数 `cpa_channel=project`，两者只选一个。这个标记由 CPA 消费。不要在 URL 中传入项目密钥。未指定时，语音与实时转写使用原有 Codex OAuth 路由，`/v1/audio/speech` 继续使用 Grok。仅供项目使用的独立路径可以省略标记。

### Realtime 会话

启用 `multimedia.realtime`。同一通话的创建、控制和挂断使用相同的 CPA 调用密钥、项目选择标记和 CPA 实例。控制连接断开后可以用原 ID 重连，重新提交 SDP 可能产生新费用。

| 用途 | 客户端请求 | 会话配置 |
| --- | --- | --- |
| 语音 WebSocket | `GET /v1/realtime?model=gpt-realtime-2.1` | 建连后按 [Realtime 协议](https://developers.openai.com/api/docs/guides/realtime)发送音频和事件 |
| 实时转写 | `GET /v1/realtime?intent=transcription&model=gpt-transcribe` | 上游握手保留 `intent=transcription`，用 `session.update` 设置同名输入转写模型。省略模型时以 `gpt-live-transcribe` 选择项目 |
| 实时翻译 | `GET /v1/realtime/translations?model=gpt-realtime-translate` | 用 `session.update` 设置输出语言 |
| WebRTC 语音或转写 | `POST /v1/realtime/calls` | multipart 中的 `sdp` 为音频提议，`session` 为 JSON 字符串。语音使用 `{"type":"realtime","model":"gpt-realtime-2.1"}`，转写使用上文示例里的 `session` 对象 |
| WebRTC 翻译 | `POST /v1/realtime/translations/calls` | 同样的两个字段，`session` 可用 `{"model":"gpt-realtime-translate","audio":{"output":{"language":"es"}}}` |
| 附加控制 | `GET /v1/realtime?call_id={id}` | 使用 [WebSocket 控制连接](https://developers.openai.com/api/docs/guides/voice-server-controls?api=realtime)，从返回的 `Location` 获取 ID |
| 挂断 | `POST /v1/realtime/calls/{id}/hangup` | 发送空请求体 |

语音通话使用上游的 [WebRTC calls 接口](https://developers.openai.com/api/reference/resources/realtime/subresources/calls/methods/create)。[转写](https://developers.openai.com/api/docs/guides/realtime-transcription)和[翻译](https://developers.openai.com/api/docs/guides/realtime-translation)由 CPA 在同一项目申请短时凭证后提交原始音频 SDP，不向调用方返回内部凭证。若上游未给出通话 ID，不能通过 CPA 附加控制或请求挂断，需在客户端关闭媒体连接。自动模式对专用转写、翻译优先使用中继。未收到用量事件时金额未知，不把信令耗时当作音频时长。

只有需要浏览器直接与提供商通信时才另行开启 `multimedia.realtime-client-secrets`。`POST /v1/realtime/client_secrets` 必须明确选择项目，`POST /v1/realtime/translations/client_secrets` 仅供项目使用。请求中传入 `session`，可选 `expires_after.seconds` 为 10 至 7200。上游的[临时密钥](https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create)可在过期前用于多次建连，客户端可调整会话选项。只向受信任的调用方开放。直接发往提供商的请求不经过 CPA，无法由其限制后续模型选择、统计消耗或挂断。默认的 CPA 本地临时密钥只能用于相应的 OAuth 入口。

转写完成事件可分别报告音频时长和 Token。CPA 按转写条目和内容序号去重，同一条目的两种用量可以互补。没有时长时仍会保留收到的 Token，按分钟定价的模型不会凭 Token 数推算账单。收到 `session.closed` 后结束控制连接，即使终态没有附带用量。

### 文件音频

开启 `multimedia.audio`。用未压缩的 multipart 提交 `file`、`model` 及其他音频选项，单文件最多 25 MiB。CPA 在权限受限的临时文件中整理一次请求，向上游发送通用文件名和原格式扩展名，结束后释放。请为并发上传预留临时空间。

```sh
curl --fail-with-body "$base/audio/transcriptions" -H "Authorization: Bearer $CPA_KEY" \
  -F model=gpt-transcribe -F file=@sample.m4a
```

[文件转写](https://developers.openai.com/api/docs/guides/speech-to-text)建议选 `gpt-transcribe`。`/v1/audio/translations` 只接受 `whisper-1`，将录音译成英语。`/v1/audio/speech` 使用含 `model`、`voice` 和 `input` 的 JSON，显式选择项目时保留原模型。旧朗读与转写型号有[停用计划](https://developers.openai.com/api/docs/deprecations)，请核对提供商可用性。用量按[模型价格](usage-model-prices_CN.md)计算。

## 项目 API Key 实时会话

项目接口 `/v1/live/sessions` 支持 WebSocket 双向语音及 WebRTC 音视频，实际使用可能产生项目费用。先确认上游支持所选协议和模型。CPA 不会在项目凭证和 Codex OAuth 之间切换，也不会将 WebSocket 转成 WebRTC。

开启「项目 API Key · 实时会话」后，将 Base URL 指向支持 Live 的上游 API 根目录，例如 `https://api.openai.com/v1`。两类渠道各自使用配置的密钥和地址。

- **Codex API** 需要在该渠道的模型列表明确填写原名 `gpt-live-1.1` 或 `gpt-live-1.2`，别名留空或与原名相同。用其他模型冒充这个名称、只开启 Responses WebSocket、使用默认模型或排除该模型均不会获得此权限。
- **OpenAI 兼容** 沿用渠道及单个密钥上的模型设置。指定了 Responses 委派时，两类渠道都要求同一密钥同时允许委派模型的原名。

### WebSocket 语音

按[官方主连接协议](https://developers.openai.com/api/reference/resources/live/primary-websocket)从应用后端连接 `wss://example.com/v1/live/sessions`。将域名换成自己的 CPA 地址。握手用 `Authorization: Bearer <CPA_KEY>`，地址中不带查询参数。上游项目密钥只配置在 CPA。主连接同时传输音频和控制事件，无需 WebRTC 中继或额外控制连接。

连接后先发送一条 JSON 文本消息。下面的示例使用客户端委派，收到 `delegation.created` 时由应用完成委派工作。

```json
{"type":"session.start","event_id":"start_1","session":{"model":"gpt-live-1.2","audio":{"format":{"type":"audio/pcm","rate":24000},"output":{"voice":"marin"}},"delegation":{"type":"client"}}}
```

1. 等到 `session.started` 后再发送音频。握手升级成功仅表示连到了 CPA。CPA 读取首条消息、连接上游、等待上游确认这三个阶段各有 30 秒的时限，不限制已建立的通话时长。首条消息和启动确认各不超过 256 KiB。
2. 将示例格式的单声道 24 kHz 小端 PCM16 音频按完整采样分块，编码为 Base64 后通过 `{"type":"session.input_audio.append","audio":"AAAAAA=="}` 发送。示例数据为静音，替换为自己的采样，不带 WAV 文件头。按顺序解码 `session.output_audio.delta` 的 `delta`。可按[音频格式说明](https://developers.openai.com/api/docs/guides/voice-websockets?api=live)选择 16 kHz PCM 或 8 kHz G.711。CPA 不转码。启动后的客户端消息最大 24 MiB，`session.update` 最大 256 KiB。
3. 要使用上游 Responses 后端，可把 `delegation` 换成 `{"type":"responses","responses":{"model":"gpt-6-luna","tools":[{"type":"web_search"}]}}`。使用已获授权的模型，工具可省略。默认允许基本 `web_search`。更多工具和模型切换需要打开下方扩展。一个连接只启动一次。更换模型、凭证或委派方式需要重新建连。
4. 发送 `{"type":"session.close"}` 后等待 `session.closed`，保存最终用量再断开。升级后若收到 `error`，检查 `error.code` 和 `error.client_event_id`。上游握手被拒绝时，`error.status` 包含 HTTP 状态码，CPA 不自动重试或改走其他接口。

### WebRTC 音视频

`POST /v1/live/sessions` 使用 JSON 格式的 `transport.sdp`。Codex OAuth 入口使用顶层 `sdp`。只有实际创建会话才会发送 SDP。CPA 不试拨，不跟随重定向，上游拒绝时返回对应 HTTP 错误状态，不切换渠道或重发。按[官方 WebRTC 指南](https://developers.openai.com/api/docs/guides/voice-webrtc?api=live)的默认行为，OpenAI 项目创建会话时先计 15 秒语音，接通后抵扣。第三方渠道以其计费规则为准。

```javascript
// pc 为已配置音频及可选数据通道的 RTCPeerConnection。
// 生成 offer 前预留视频上行，协商 H.264。
pc.addTransceiver("video", { direction: "sendonly" });
await pc.setLocalDescription(await pc.createOffer());
if (pc.iceGatheringState !== "complete") {
  await new Promise(resolve => {
    function ready() {
      if (pc.iceGatheringState === "complete") {
        pc.removeEventListener("icegatheringstatechange", ready);
        resolve();
      }
    }
    pc.addEventListener("icegatheringstatechange", ready);
    ready();
  });
}
// 由应用服务端保存 CPA 密钥并代理这一请求。
const body = {
  session: { model: "gpt-live-1.2" },
  transport: { type: "webrtc", sdp: pc.localDescription.sdp }
};
const result = await createLiveSession(body);
await pc.setRemoteDescription({ type: "answer", sdp: result.transport.sdp });
```

- `createLiveSession` 代表应用后端向 CPA 发起一次 `POST /v1/live/sessions` 的调用。`201` 响应包含 `session.id` 和 `transport.sdp`。JSON 最大 256 KiB，SDP 最大 64 KiB。建立会话可能产生费用，失败后请先核查再重发。
- 支持 Opus 音频、可选的单路 H.264 上行和可选事件通道。收到 SDP 应答后，检查 ICE 连接、上行轨的 `bytesSent`、对端收到的帧及实际回答。只收到 201 不能证明媒体已经传通。
- 默认直连时 CPA 处理建连信令和可选的控制连接。开启中继后，CPA 转发音视频和协商好的事件通道。按网络环境配置 UDP、外部地址和 ICE。`max-video-kbps` 取 64–100000，0 或未填使用 4000。超过允许的突发预算将终止该会话。此值是中继保护上限，客户端仍应设置合理的编码码率。
- 公共 Live API 独立于 ChatGPT 桌面端的 [Skydive](https://learn.chatgpt.com/docs/features/skydive)。该入口不提供桌面控制功能。

### 项目控制连接

同一 CPA 调用方可用 `GET /v1/live/sessions/{session_id}/attach` 加入已经创建的会话。请把握手升级为 WebSocket。只接受本实例创建、尚未结束的会话。主连接和控制连接使用同一个项目凭证，不能通过查询参数或控制消息更换项目。一个会话只允许一位外部控制端，自动计量已附加时与它共享连接。

- `gpt-live-1.1` 支持语音。`gpt-live-1.2` 还支持 WebRTC 视频。新建会话可以设置 `input`、`speech_eagerness`、`wake_policy`、`audio.output.gain_db`（−12 至 12）及客户端委派。WebRTC 的 `client.data_channel` 用于限制前端可收发的事件。
- 上游附加时可能重放最近 3 秒的事件，包括输入、输出音频。自动计量只读取用量相关事件，不保存录音。应用执行工具前也要按 `event_id` 去重，避免重新加入后再次执行。
- 纯直连在信令完成后释放请求名额。未加入的归属记录保留一小时，服务重启会清空。未收到可用事件的记录到期后标记未知。建议在应用结束通话前发送 `session.close`，等到 `session.closed` 再挂断。

### 工具与委派

启用 `multimedia.live-tools` 后，可在项目 Live 的 `session.delegation.responses.tools` 中传入函数、网页搜索、文件搜索、代码解释器、图片生成、MCP 和工具搜索。请只向受信任的调用方开放。上游托管工具可能另收费用，MCP 可将数据发往第三方。CPA 仅转发协议，不在本机执行工具。MCP 服务器地址必须使用 HTTPS，不接受内嵌身份信息、查询串、`authorization` 或自定义 `headers`。

示例中的 `weather` 由应用处理。收到完成的函数调用后，核对工具名、参数和调用权限，按 `call_id` 去重。用 `response.item.create` 提交每个调用的结果，再发 `response.create`。参见[官方委派协议](https://developers.openai.com/api/docs/guides/live-delegation)。

```json
{"type":"response.item.create","item":{"type":"function_call_output","call_id":"call_example","output":"{}"}}
```

通过主 WebSocket 或控制连接更新委派设置。例如，发送下方事件前，须让同一个项目凭证明确提供目标模型。CPA 不切换项目。不要在更新中更换 Live 语音模型、委派类型或 `include_input_audio`。CPA 按上游最近确认的委派模型检查控制连接和分支权限。切换前已开始的委派保留原模型的计量记录。收到 `session.updated` 后仍需留意上游的异步验证错误。

```json
{"type":"session.update","session":{"delegation":{"type":"responses","responses":{"model":"gpt-6-luna"}}}}
```

使用 Decisions 时，设置 `delegation.type` 为 `decisions`，在 `delegation.decisions` 中提供 `model` 和 1–64 个 `questions`。每个问题都要有 `instructions`。判断题使用 `predicate`，选择题使用 `choice` 并提供 2–255 个 `choices`，评分题使用 `score` 并提供 2–10 个 `levels`。

通过 `decision.item.create` 和 `decision.item.delete` 增删用于评估的输入。触发评估时，为每次 `decision.create` 提供会话内唯一的 `event_id`，长度为 1–256 个字符。例如发送 `{"type":"decision.create","event_id":"decision_1"}`。也可以在 `triggers` 中配置输入或输出转写触发器，每类转写最多一个。上游确认的 `decision.event` 与委派 Responses 用量分别计入辅助记录。

WebRTC 的 `client.data_channel.allowed_server_events` 控制客户端可接收哪些事件。省略 `allowed_client_events` 或指定 `all` 时，CPA 只向数据通道开放音频控制、上下文、关闭和当前委派类型需要的事件。显式列表可进一步收窄。`session.update` 需要走 CPA 控制连接，以便重新检查项目权限。

### 快速连接

同时启用 `multimedia.live-connections`，并将媒体策略设为 `direct`。向 `POST /v1/live/connections` 发送与创建 Live WebRTC 相同的 `session` 和 `transport`。CPA 支持在用户激活连接时自动启动的方式，要求明确的模型，不接受 `store: true`。准备阶段不建立中继，避免提前触发上游计费。

- `201` 返回连接票据 `id`、过期时间 `expires_at` 和 `transport.sdp`。只在短时内存里保存。用户选择开始时，把应答交给生成那份提议的原始连接。取消时关闭该连接。
- 到期前，用同一 CPA 调用密钥向 `POST /v1/live/connections/{id}` 提交新的提议和完整会话设置。`200` 只更新到期时间，继续使用原应答。`201` 返回新票据和新应答，与刷新时创建的连接配对使用。
- 票据没有会话 ID。CPA 不会依据浏览器自报的 ID 授权附加控制、下载录音或推算通话费用。需要 CPA 跟踪用量时使用标准会话接口。参见 [Instant Connect](https://developers.openai.com/api/docs/guides/voice-webrtc?api=live#use-instant-connect)。

### 保存、续接与录音

默认不申请保存。请先取得参与者许可，核实项目的数据保留政策。启用 `multimedia.live-storage` 后，在新会话中显式设置 `session.store: true`。录音由上游保存。结束时等待 `session.closed` 及上游录音处理完成。即使请求保存，提供商也可能因项目设置而不留存。

| 操作 | 接口 | 使用方式 |
| --- | --- | --- |
| WebSocket 分支 | `GET /v1/live/sessions/{session_id}/fork` | 升级后发送 `{"type":"session.start","session":{}}`，等待启动确认 |
| WebRTC 分支 | `POST /v1/live/sessions/{session_id}/fork` | 提交新 `transport.sdp` 和 `transport.type: webrtc`，可省略 `session` |
| 下载录音 | `GET /v1/live/sessions/{session_id}/content` | 上游返回双声道 WAV 后，CPA 直接转发音频流 |

[分支会话](https://developers.openai.com/api/docs/guides/live-conversations)继承历史、语音模型及源会话的保存设置。可以在分支中显式关闭 `store`。使用原 CPA 调用密钥和实例。CPA 只在内存中保留归属摘要和路由信息，最多 30 天、1024 条，不落盘录音。重启、替换上游凭证或关闭相应开关后，旧 ID 不能用于取回录音。关闭开关不会删除上游的既有数据。

同一实例内，直连、媒体中继、活动控制连接与已保存会话的 ID 不得冲突。若上游返回仍在使用的 ID，CPA 会拒绝登记新会话，保留原归属，避免误接入已有通话。

## 实时用量

打开「使用统计 → 请求明细」，可选「多模态用量」「多模态预估费用」列，展开查看[价格与证据](usage-model-prices_CN.md#图片realtime-和-live)。无需开启请求日志或抓取。实时会话的认证与 Google AI Studio 网关的 `ws-auth` 独立。

| 连接 | CPA 能读取的事件 |
| --- | --- |
| 转写 WebSocket | 按条目与内容序号去重，累加转写完成事件的 `usage.seconds`。 |
| 翻译 WebSocket | 优先采用上游结算时长。缺少上报时按已转发的 PCM16 输入字节数估算，每秒 48,000 字节。 |
| 项目 Live 主 WebSocket | `session.usage.updated` 是累计快照，`session.closed` 的最终时长只计一次。提前断开时保留已有快照并标记为部分用量。委派的 `response.event` 按响应 ID 单独去重计量。 |
| Realtime WebSocket | 上游 `response.done` 的实际用量。每轮按响应 ID 去重，后续轮次继续累计用量。 |
| Codex OAuth WebRTC 直连 | 自动模式由 CPA 建立控制连接。选择直连且只有 SDP 经过 CPA 时，CPA 看不到结算事件。 |
| WebRTC 中继 | 可读取上游数据通道中的用量。与控制连接共享去重状态。项目 Live 直连时，附加控制连接可接收用量。只有建连信令时金额未知。 |

创建会话时上游明确拒绝握手，或 WebSocket 升级后只返回错误，明细会记录失败。没有计量依据时费用保持未知。后续会话更新成功时，可恢复的参数错误不会把正常通话标为失败。附加控制、刷新票据和挂断不另算一次通话。

请求明细分别显示策略、实际媒体路径、控制连接来源、重连次数及适用的中继或用量缺失原因。媒体路径表示协商结果，只有实际音视频收发才能验证通话质量。控制连接成功也不能保证上游一定返回用量。

选择直连时，可用同一 CPA 密钥接入 `/v1/live/{call_id}`。建议通过事件通道发送 `{"type":"session.close"}`，等到 `session.closed` 再挂断。自动直连时，CPA 收到已授权的空挂断请求后也会先尝试通过控制连接结束通话。若没有及时收到结束事件，再走原挂断接口。断网或强制关停仍可能丢失结算。保留可用的累计快照，缺少计量依据时显示未知，不按 HTTP 耗时推算，也不会将旧记录补成零。

对话模型在会话结束时优先采用上游实报 Token。两个通道同时存在时，时长结算最多延后 500 毫秒等待乱序 Token 报告，释放通话时立即结算。已结算的时长不再叠加迟到的 Token。仅收到部分时长或视频时长未知时会标为部分可计算。没有可用计量事件时显示未知。单帧超过 256 KiB 时跳过计量采样，原始帧继续转发。每通话最多跟踪 8192 个响应，队列积压持续到通话结束或达到跟踪上限时，统计可能不全，服务端会记录告警。

## 排查

| 现象 | 先检查 |
| --- | --- |
| `invalid_audio_data` | 确认录音可完整播放、未截断且模型支持音频输入。若错误指向 ADTS，先重新导出录音，过长的文件可分段发送 |
| 上传返回 404 | 短视频开关、调用密钥的 Codex 权限，以及是否已更新后端 |
| `video_file_not_found` | 暂存已过期、被删除、密钥不同或请求落在另一实例 |
| `model_not_found` | 先检查实际出站 `User-Agent` 和 `Version` 是否满足模型目录的 `minimal_client_version`，再核对模型名和账号权限。关闭版本策略时请自行保持客户端兼容 |
| `video_view_unavailable` | 当前连接缺少服务器取帧工具。请改用 `execution: "client"` 并由客户端按模型请求回传画面 |
| 上传后无画面 | 账号是否有视频读帧权限，模型是否发起有效读取，Payload 是否改写必要字段 |
| 429 或 503 | 按错误码区分调用方暂存额度、实例容量、无可用凭证、模型冷却和上游限流 |
| Codex Live 返回 400 | 检查实际模型、SDP 与 `OpenAI-Alpha` 是否匹配。使用内置模型时可省略协议头 |
| `realtime_hangup_in_progress` | 同一通话正在挂断，等待前一次操作完成 |
| 项目 Live WebSocket 连不上 | 检查服务端版本、`multimedia.live-sessions`、CPA 调用密钥及反向代理的 WebSocket 升级设置。使用无查询参数的 `/v1/live/sessions`，先发 `session.start`。`live_auth_unavailable` 表示没有符合当前条件的项目凭证 |
| GPT-Live-1.2 WebRTC 返回 400 或 502 | 核对模型声明、音视频方向、H.264 协商、SDP 是否有效及上游接入地址 |

文件上传与 Live 会话建立不写入请求体日志或临时抓取。开启请求日志或抓取时，常规 Responses 仍可能包含文本、上游文件引用或客户端提供的媒体。请按需要短时启用并及时清理。
