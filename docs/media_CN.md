# 视频理解与实时会话

| 需求 | 从哪里开始 | 选择的凭证 |
| --- | --- | --- |
| 读取已经上传到上游的视频 | `POST /v1/responses`，传上游 `file_id` | 支持 Responses 视频的 Codex API 或 OpenAI 兼容渠道 |
| 应用自行取帧和音频 | `POST /v1/responses`，传 `video_id` 并回应工具调用 | 支持原生视频的 API 渠道，或使用完整历史的 Codex OAuth |
| 从 CPA 临时上传一段 MP4 | 先 `POST /v1/files`，再 `POST /v1/responses` | 有模型和读帧权限的官方 Codex OAuth 账号 |
| Codex Live 语音及视频上行 | `POST /v1/realtime/calls` 或 `POST /v1/live` | 启用 `codex.live-enabled` 的官方 Codex OAuth 凭证 |
| 项目端实时语音和单路视频上行 | `POST /v1/live/sessions` | 显式配置 `gpt-live-1.2` 的 OpenAI 兼容 API 渠道 |

客户端调用以上接口使用 CPA 的调用密钥。管理控制台的登录密钥仅用于管理接口。请先确认所用账号、项目和文件的授权范围。模型目录可见、文件上传成功、视频读取成功是三件事。

## 开关

在「配置面板 → Codex → 短视频与实时会话」按需开启。两个新入口默认关闭，独立于已有的 Codex Live 语音开关。「WebRTC 媒体中继」由两种实时会话共用。旧后端不显示新设置。配置可热更新，修改中继参数只作用于新会话。

```yaml
multimedia:
  codex-video: false
  live-sessions: false
codex:
  live-enabled: false
  live-media-relay:
    enabled: false
    max-sessions: 32
    max-video-kbps: 4000
```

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

## Codex Live 会话

打开 `codex.live-enabled` 后，用 CPA 调用密钥向 `POST /v1/realtime/calls` 提交 WebRTC SDP offer。可直接提交 `application/sdp`，也可提交 `application/json`，字段为 `sdp` 和 `session`。使用响应体中的 SDP answer 建立连接，保留 `Location` 里的通话 ID。

- 省略模型和协议时默认使用 `gpt-live-1.1-codex`。旧版 `quicksilver=v1` 客户端未指定模型时选用 `gpt-realtime-1.5`。显式协议头优先，已配置的模型别名和前缀仍按对应路由解析。版本对应关系见 [Codex 客户端源码](https://github.com/openai/codex/blob/rust-v0.179.0/codex-rs/core/src/realtime_conversation.rs#L2587-L2595)。
- 原调用方可通过 `/v1/live/{call_id}` 或 `/v1/realtime?call_id={call_id}` 加入控制通道。通话结束时用同一密钥调用 `POST /v1/realtime/calls/{call_id}/hangup`。只断开控制通道会保留通话。
- 直连或中继均可协商 Opus 和单路 H.264 上行。中继使用 `codex.live-media-relay.max-video-kbps` 限制视频码率。收到视频包只表明传输成功。要验证模型理解画面，请让它识别问题中没有透露的内容。遇到 `delegation.created` 时，工作交给接入端处理，CPA 只转发事件。

## GPT-Live-1.2 项目会话

按[官方 WebRTC 指南](https://developers.openai.com/api/docs/guides/voice-webrtc?api=live)生成 SDP。使用启用的 OpenAI 兼容渠道，Base URL 指向上游 API 根目录，例如 `https://api.openai.com/v1`。在该渠道或对应密钥上显式声明 `gpt-live-1.2`。如果使用 Responses 委派，所选密钥还必须单独允许对应原名模型。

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
- 默认直连时 CPA 只处理信令。开启中继后，CPA 转发音视频和协商好的事件通道。按网络环境配置 UDP、外部地址和 ICE。`max-video-kbps` 取 64–100000，0 或未填使用 4000。超过允许的突发预算将终止该会话。此值是中继保护上限，客户端仍应设置合理的编码码率。
- 公共 Live API 独立于 ChatGPT 桌面端的 [Skydive](https://learn.chatgpt.com/docs/features/skydive)。该入口不提供桌面控制功能。

## 排查

| 现象 | 先检查 |
| --- | --- |
| 上传返回 404 | 短视频开关、调用密钥的 Codex 权限，以及是否已更新后端 |
| `video_file_not_found` | 暂存已过期、被删除、密钥不同或请求落在另一实例 |
| `model_not_found` | 先检查实际出站 `User-Agent` 和 `Version` 是否满足模型目录的 `minimal_client_version`，再核对模型名和账号权限。关闭版本策略时请自行保持客户端兼容 |
| `video_view_unavailable` | 当前连接缺少服务器取帧工具。请改用 `execution: "client"` 并由客户端按模型请求回传画面 |
| 上传后无画面 | 账号是否有视频读帧权限，模型是否发起有效读取，Payload 是否改写必要字段 |
| 429 或 503 | 按错误码区分调用方暂存额度、实例容量、无可用凭证、模型冷却和上游限流 |
| Codex Live 返回 400 | 检查实际模型、SDP 与 `OpenAI-Alpha` 是否匹配。使用内置模型时可省略协议头 |
| `realtime_hangup_in_progress` | 同一通话正在挂断，等待前一次操作完成 |
| GPT-Live-1.2 返回 400 或 502 | 核对模型声明、音视频方向、H.264 协商、SDP 是否有效及上游接入地址 |

文件上传与 Live 会话建立不写入请求体日志或临时抓取。开启请求日志或抓取时，常规 Responses 仍可能包含文本、上游文件引用或客户端提供的媒体。请按需要短时启用并及时清理。
