# Gemini web wire contract — the `executeGraphqlStream` cohort

Captured live on **2026-12-12** from a clean Chrome 156 profile (`proteus g1-us`,
US ISP egress, signed-in Ultra account, mode **4 Neon**) by attaching to the page
over CDP and recording the requests of one normal UI turn. Only header **names**
and value **lengths** are recorded here; every token, cookie and account value
stays out of this file. The turn answered in ~4.5 s and the app then closed the
subscription itself.

This is a passport, not a port: the bridge still speaks `v1/processSession` with
a protobuf body (see `src/web/wc.rs`), because that endpoint keeps answering the
same accounts. The document exists so the switch to the new cohort can be made
deliberately, and so a cohort that stops answering `processSession` is diagnosed
in minutes instead of a reverse-engineering session.

## Endpoint and parameters

```
POST https://geminiweb-pa.clients6.google.com/v1/executeGraphqlStream
POST …/v1/executeGraphqlStream?...       (metadata + start pushes)
GET  …/v1/executeGraphqlStream?...       (downstream long-poll)
```

One turn is four requests, all with `VER=8`, `t=1`, `zx=<12 hex>` and
`$httpHeaders=<block>`:

| # | method | extra query params | body |
|---|--------|--------------------|------|
| 0 | POST | `RID`, `CVER=22`, `X-HTTP-Session-Id` | `headers=<block>&count=0` |
| 1 | GET | `RID=rpc`, `SID`, `gsessionid`, `AID=0`, `CI=0`, `TYPE=xmlhttp` | – |
| 2 | POST | `SID`, `gsessionid`, `RID`, `AID=0` | `count=1&ofs=0&req0___data__=<json>` |
| 3 | POST | `SID`, `gsessionid`, `RID`, `AID=0` | `count=1&ofs=1&req0___data__=<json>` |
| 4 | POST | `SID`, `gsessionid`, `RID`, `AID=0` | `count=1&ofs=2&req0___data__=<json>` (disconnect) |

Observed details worth copying exactly:

* the handshake sends `X-HTTP-Session-Id=gsessionid` **literally** (the app's
  template placeholder goes on the wire); the server still answers with a fresh
  43-char `X-HTTP-Session-Id` response header, which is what later requests use
  as `gsessionid`;
* the handshake body carries the complete header block in `headers`, while the
  query string carries only its first four lines (1665 chars vs 3423). Both are
  URL-encoded; the block ends with a single CRLF;
* every later request repeats the short block **byte-for-byte** (same
  `Authorization` timestamp, same `X-Server-Token`) — it is not re-signed per
  request;
* `RID` increments: handshake 91272 → 91273 → 91274; the long-poll is `RID=rpc`;
* the app does not send an `X-HTTP-Session-Id` HTTP header at all;
* rendered HTTP headers are only `content-type`, `referer`, `user-agent`,
  `accept-language` and the `sec-ch-ua*` set; auth lives in the tunneled block.

## The tunneled header block (`$httpHeaders` / `headers`)

The full block the handshake sends (11 lines + CRLF):

| line | value length | role |
|---|---:|---|
| `Authorization` | 201 | `SAPISIDHASH <ts>_<sha1> …` — user auth |
| `X-Goog-AuthUser` | 1 | account index |
| `X-Goog-Api-Key` | 39 | public web client key |
| `X-Server-Token` | 1356 | **BotGuard attestation** for the session, minted by the page |
| `X-WebChannel-Content-Type` | 16 | body marker |
| `x-goog-ext-525001261-bin` | 200 | base64 protobuf client metadata (see below) |
| `x-goog-ext-73010989-bin` | 4 | `08 00` → `{1: 0}` |
| `x-goog-ext-525005358-bin` | 160 | `{1: <114-char turn id>, 2: 1}` |
| `x-goog-ext-73010990-bin` | 0 | sent **empty** by this cohort |
| `x-gemini-mendel-flags` | 1220 | server-side experiment flags for the build |

`x-goog-ext-525001261-bin` (150 bytes decoded) carries, in this cohort:

```
1: 1
5: "<mode hash>"                     # 797f3d0293f288ad for 4 Neon
7: {12: …}
8: 0
9: packed varints [4, 8, 38, 6, 33, 19, 22, 16, 20, 5]
15: <model id>                       # 3 for Neon
16: <thinking level>                 # 1
17: "<36-char session uuid>"
18: {1: "<server bl>"}               # 40 bytes
28: "<timezone>"                     # e.g. America/Chicago
29: {1: 1, 5: 1}
```

What the bridge sends today (`build_tunnel_headers`) is the *classic*
`processSession` block: `Authorization`, `X-Goog-AuthUser`, `X-Goog-Api-Key`,
the four `x-goog-ext-*-bin` fields, `X-WebChannel-Content-Type`, plus operator
extras. It matches fields 1/5/8/15/16/17/18 and differs in: no field 7, list 9 is
`[4,5,6,8,16,19,20]` instead of the cohort's, an extra field 12 and a clock in
field 20 that this cohort no longer sends, and no fields 28 (timezone) / 29.
`processSession` still serves those accounts, so this is recorded rather than
changed — with the safe exception below.

### Safe alignment already adopted

When an operator supplies cohort extras (`GEMINI_BRIDGE_WC_EXTRA_HEADERS` with
`X-Server-Token` and/or `x-gemini-mendel-flags`), the bridge now also repeats the
short tunnel block (`Authorization`, `X-Goog-AuthUser`, `X-Goog-Api-Key`,
extras) on the long-poll and pushes, exactly as the new cohort does. Accounts
without extras keep the byte-exact classic request shape, so the working path
cannot regress.

## `req0___data__` payloads (JSON, not protobuf)

### `ofs=0` — `sessionRequest`

```json
{"sessionRequest":{"initialRequest":{
  "clientSessionTimeUsec":"0",
  "clientMetadata":{"locale":"en","requestSource":1,"modeId":"<mode hash>","turnId":"client:chat:[document-<uuid>]…"},
  "sessionStart":{"bard":{
    "requestTemplate":{
      "interfaceLocale":{"languageCode":"en"},
      "enableTokenStreaming":true,
      "disableQuiz":false,
      "clientCapabilities":["AST","SIMPLIFIED_CONVERSATION_TURN_CONTRACT","MULTI_MODE_PICKER"],
      "requestedModeId":"<mode hash>",
      "requestedModeCategory":"MODE_CATEGORY_PRO",
      "requestedThinkingLevel":"THINKING_LEVEL_STANDARD",
      "smartModelSelectionEnabled":true,
      "memoryOptions":{"retrievalMode":"RETRIEVAL_MODE_ENABLED"},
      "isPersonalContextDisabled":false,
      "clientTheme":"CLIENT_THEME_DARK",
      "uiProperties":{"darkModeEnabled":true},
      "query":{"text":"<prompt>","isZeroStatePrompt":false},
      "identifiers":{},
      "clientTurnId":"<114-char turn id>",
      "botguardResponse":"<1559-char attestation>",
      "botguardSalt":"<32 hex>"
    },
    "interactionMode":"BARD_INTERACTION_MODE_CLASSIC"
  }}
}}}
```

`turnId == clientTurnId`; the turn id is shared with
`x-goog-ext-525005358-bin`. **BotGuard now lives twice**: as the `X-Server-Token`
header *and* as `botguardResponse` + `botguardSalt` in this JSON. That is why a
plain HTTP client without a JS signer can pass the endpoint only while an
operator supplies the token.

### `ofs=1` — `start`

```json
{"start":{
  "subscriptionId":"1",
  "persistedQueryId":"2/iO5/Vpfnea0+MoxOW0eLmNmit43r7RufR55kGRI6E1w=",
  "operationName":"graphqlSubscriptionChatTransportSubscription",
  "variablesJson":"<JSON string: the entire requestTemplate above, plus clientTurnId>"
}}
```

`variablesJson` is a *string* (2.6 KB here), not an object:
`{"input":{"request":{…requestTemplate…,"identifiers":{}},"clientTurnId":…},
"isAgentDirectMessage":false,"includeClientMutatingOps":false}`.

### `ofs=2` — disconnect

```json
{"sessionRequest":{"disconnect":{"reason":"USER_INITIATED_DISCONNECT"}}}
```

Sent after the subscription completes (the app's teardown; 72 bytes of JSON).

## Downstream framing

Same WebChannel framing as `processSession`: `<byte-length>\n<json payload>`,
byte length counts UTF-8 bytes. A recorded turn's long-poll was 12 frames /
42.9 KB:

```
[[1,["noop"]]]
[[2,[{"sessionResponse":{"initialResponse":{}}}]]]
[[3,[{"subscriptionId":"1","event":{"payloadJson":"<JSON string, ~3.5 KB>"}}]]]
…                                   # 7 cumulative events, ~5.7-6.0 KB each
[[10,[{"subscriptionId":"1","complete":{}}]]]      ← end of turn
[[11,[{"sessionResponse":{"disconnectConfirmed":{}}}]]]
[[12,["noop"]]]
```

`payloadJson` parses to a GraphQL envelope; the fields that matter:

| path | meaning |
|---|---|
| `data.generate.conversationId` | `c_…` (also `…conversation.conversationId`) |
| `data.generate.requestId` | `r_…` for this turn |
| `data.generate.sequenceNumber` | cumulative frame counter |
| `data.generate.resumeToken` | 228-char continuation handle |
| `data.generate.conversationContinuationIdentifiers` | `{conversationId, fpHistoryVersion}` |
| `data.generate.turn.response.modelResponses[0].textResponse.text` | **reply text, cumulative** |
| `…selectedParsedResponse.constrainedChildren[0].text` | the same text, structured |
| `…modelResponses[0].completeness.state` | `STATE_COMPLETE` on the last event |
| `…turn.response.finalResponse` | `true` on the last event |
| `…turn.response.modelAttributionName` | `4 Neon` |
| `…turn.oxygenTurn.phase` | `COMPLETED` |
| `data.generate.error` | `null` on success |
| `data.generate.turn.response.responseFailed` / `responseAborted` | failure flags |

**End of turn** has two independent signals: the model response reaching
`STATE_COMPLETE`/`finalResponse:true`, and the subscription-level
`{"subscriptionId":"1","complete":{}}` frame. Unlike `processSession`, the server
does **not** close the HTTP body; the page aborts the XHR itself (observed ~27 s
after completion). A client that waits for EOF hangs until the channel idle
timeout — the bridge's `processSession` path therefore ends on the continuation
token frame, and a future GraphQL path must end on `complete`.

Errors arrive either as `data.generate.turn.response.responseFailed` or as a
GraphQL `errors` array inside `payloadJson`/the channel envelope.

## When the cohort stops answering `processSession`

The bridge classifies a GraphQL error envelope (`{"errors":[…]}` anywhere in a
control frame) as a cohort switch and says so in the log/HTTP error:

> `webchannel: upstream answered with a GraphQL error envelope (code …) instead
> of channel frames; this cohort expects v1/executeGraphqlStream
> (see docs/wc-execute-graphql-stream.md)`

(`TurnState::cohort_switch_error`, tested by
`graphql_error_envelope_names_the_cohort_switch`.) A silent stall, by contrast,
is `BridgeError::SilentTurn` → HTTP 504, logged as `event="silent_turn"`, and is
retried on another account or on the same one when it is the only live account.

## Reproducing the capture

Attach to the profile's CDP target, enable `Network`, focus
`rich-textarea [contenteditable]`, `Input.insertText`, then Enter; the four
`executeGraphqlStream` requests above appear. To read the long-poll *body*, shim
`XMLHttpRequest` in the page and neutralise `abort` — the app aborts the XHR as
soon as the turn completes, so a plain `Network.getResponseBody` returns nothing.
No captcha, no BotGuard minting and no browser interaction beyond typing is
needed to record the shape; the attestation itself is per session and expires.
