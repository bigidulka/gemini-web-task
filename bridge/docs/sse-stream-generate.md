# `v1/conversations:streamGenerate?alt=sse` — experimental fallback transport

Live-verified on **2026-12-16** against the Ultra web account through the
existing headless OAuthMultilogin session (`GEMINI_BRIDGE_WEB_ENGINE=stream-sse`):

- `POST https://geminiweb-pa.clients6.google.com/v1/conversations:streamGenerate?alt=sse`
  → HTTP 200 `text/event-stream`, `data: <fava-json>` events, body closes at the
  end of the turn (unlike WebChannel `processSession`, which leaves the
  long-poll open).
- Test turn: `Reply only with SSE_RUST_OK` → `SSE_RUST_OK`.
- Request with the model metadata header routed to **4 Neon** even though the
  body side-channel alone defaulted to `3.5 Flash-Lite`; the
  `x-goog-ext-525001261-bin` header + field 80/81 pairing is required for
  correct model/thinking selection.

## Request

Headers:

```
Content-Type: application/json+protobuf
X-WebChannel-Content-Type: application/json+protobuf
Accept: text/event-stream
X-Goog-Api-Key: <public web key / GEMINI_BRIDGE_WC_API_KEY>
Authorization: SAPISIDHASH …            (computed from the account cookies)
X-Goog-AuthUser: <authuser index>
x-goog-ext-525001261-bin: <base64 protobuf client metadata>
Cookie: <geminiweb-pa.clients6.google.com cookies>
Origin: https://gemini.google.com
Referer: https://gemini.google.com/
```

Body is **Fava** (JSPB positional JSON array; field *n* at array index *n-1*),
not a JSON object and not binary protobuf. Layout implemented in
`src/web/sse.rs::build_fava_request`:

| field | index | value |
|---:|---:|---|
| 1 | 0 | `[prompt, 0]` |
| 2 | 1 | `[language]` |
| 7 | 6 | `[0]` |
| 8 / 11 / 12 | 7 / 10 / 11 | `1 / 1 / 0` |
| 23 | 22 | `[…,[1]]` capability stub |
| 28 | 27 | `1` |
| 31 | 30 | packed capabilities `[4,52,27,28,48,16,19,12,41]` |
| 46 | 45 | `1` for temporary chat (keep test turns out of history) |
| 54 | 53 | `0` |
| 60 | 59 | `client:chat:<uuid>` |
| 62 | 61 | `[]` |
| 69 | 68 | `1` |
| 80 | 79 | mode category enum (`3` = PRO, `4` = AUTO) |
| 81 | 80 | thinking level enum (`1` standard, `2` extended, `4` medium) |
| 92 / 97 / 99 | 91 / 96 / 98 | `0 / 0 / 1` |

`x-goog-ext-525001261-bin` is length-delimited protobuf: fields `1=1`,
`5=model_hash`, `8=0`, `9=[4,8,38,6,33,19,22,16,20,5]`, `15=wc_id`,
`16=thinking_level`, `17=session_uuid`, `18={1: server_bl}`, `29={1:1,5:1}`.

## Response

Each `data:` event is a Fava JSON array with the same positional payload shape
as the classic `StreamGenerate` protobuf:

- `[1][0]` = conversation id (`c_…`), `[1][1]` = response id (`r_…`)
- `[4]` = candidates:
  - `[0]` = `rc_…`, `[1][0]` = cumulative reply text,
  - `[37][0][0]` = cumulative thoughts summary
- `[25]` = completion marker/continuation token; the SSE body closes after it
- `[10]` = generated conversation title (ignored by the bridge)
- `[42]` = model attribution (e.g. `4 Neon`)

## Status and limitations

Enabled only with `GEMINI_BRIDGE_WEB_ENGINE=stream-sse`; default remains
`webchannel` (`v1/processSession`). Current implementation:

- fresh-history turns only (no `cid/token` continuation yet) — the bridge
  compacts/replays full history each turn;
- no SSE reconnect/resume or image handling;
- the endpoint is the legacy/bidi cohort path (the current UI cohort uses
  `v1/executeGraphqlStream`), so Google may retire it; keep as fallback/A-B,
  do not make it the default without a stress run.
