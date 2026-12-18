# Gemini Task через обычный Pi

Мост отдаёт Task-режим Gemini Web (`Remy`) как обычный OpenAI-совместимый upstream.
Отдельный `pi-task`, extension и `task_probe` для этого не нужны.

## Модели

`GET /v1/models` (при `GEMINI_BRIDGE_BACKEND=web`) содержит:

- `gemini-task-hydrogen`
- `gemini-task-neon`
- `gemini-task-carbon`

Для обычного `pi` они прописаны в `~/.pi/agent/models.json` у провайдера
`gemini-bridge` (`http://127.0.0.1:8082/v1`, `api: openai-completions`).
Ключевые поля модели:

```json
{
  "reasoning": true,
  "thinkingLevelMap": {
    "off": "standard", "medium": "medium", "high": "extended",
    "minimal": null, "low": null, "xhigh": null, "max": null
  },
  "compat": {
    "supportsDeveloperRole": true,
    "supportsReasoningEffort": true,
    "supportsUsageInStreaming": true,
    "maxTokensField": "max_tokens",
    "promptCacheKeyMode": "enabled",
    "sendSessionAffinityHeaders": true,
    "sessionAffinityFormat": "openai"
  }
}
```

`prompt_cache_key`/`session_id` из Pi связывают Pi-сессию с чатом Gemini Task;
привязка хранится в `~/.local/state/gemini-unified-bridge/task-sessions.json`.

## Запуск

```bash
pi --model gemini-bridge/gemini-task-hydrogen --thinking high
pi -c   # продолжить тот же чат Gemini Task
```

## Что попадает в поток

- `reasoning_content` — видимые резюме размышлений Gemini Task (`thoughts.thoughtSteps`).
  Pi показывает их как обычный thinking-блок (`Ctrl+T` — свернуть/развернуть).
- `content` — сначала строки о вызовах Dev MCP (`> ⚙ list · путь`, `> ✓ list 3ms · …`),
  затем финальный ответ.
- Инструменты выполняет сам Gemini Task через подключённый `@Gemini Task Dev` MCP
  (туннель); мост только читает per-turn события `~/.local/state/gemini-task-mcp/events`.
  OpenAI `tool_calls` не синтезируются, чтобы обычный Pi не выполнял их повторно.
- Инструкции из системного промпта Pi (`project_context`/AGENTS.md, `cwd`, `addendum`)
  уходят один раз при создании чата Gemini Task. Dev-инструменты: `list/read/grep/write/edit/bash`,
  `skill_list/skill_read`, `job_*`, `agent_start`.

## Длинные ходы (RESUMABLE) и привязка чата

- Google отдаёт длинный Task-ход сегментами: HTTP-подписка может закрыться с
  `phase=RESUMABLE` и `resumeToken`, хотя задача всё ещё выполняется
  (`oxygenTurn.phase=STREAMING`). Мост продолжает ту же подписку с тем же
  `clientTurnId` и `resumeToken` (без повторной отправки промпта/инструментов)
  до финального состояния (`COMPLETED`/ошибка) или до бюджета 64 продолжений /
  4 часов. Лог: `Task segment RESUMABLE; continuing`.
- Если новый чат Task был создан, но первый ход упал после получения снимка с
  `conversationId`, мост сохраняет provisional-привязку (с `fpHistoryVersion` из
  снимка или `response_committed`) — следующая реплика Pi продолжит тот же чат,
  а не создаст дубликат с `[Prior conversation context]`.
- Ошибка `incomplete, empty or non-Task reply` классифицируется как
  `ModelFailed`, а не транзиентный `Upstream`: она не парковит аккаунт в
  120-секундный cooldown (иначе при одном рабочем аккаунте следующий запрос
  получает 429 `all accounts cooling down`).

## Google code 14 и неопределённый исход

- `data.generate.error` с `code=14` / `The service is currently unavailable`
  (и `errors` с code 14) — это обрыв/недоступность подписки, а не лимит resume и
  не признак завершения удалённого Task: Google может продолжать выполнять ход и
  вызывать Dev MCP после ошибки потока. Мост НЕ повторяет промпт: он пытается
  переподписаться на тот же живой ход тем же `resumeToken` + исходным
  `clientTurnId` (без `request`/`query`, до 6 попыток с backoff 1–30 с, общий
  предел 120 с), сохраняя накопленный `TaskVisible`.
- Если переподписка невозможна (нет токена, отклонена, исчерпан бюджет),
  возвращается `TaskIndeterminate`: HTTP 504, code
  `task_outcome_indeterminate`, текст «outcome unknown, do not replay the
  prompt». Аккаунт при этом **не** паркуется в cooldown (иначе единственный
  ready-аккаунт даёт degraded/429, хотя Task/фоновые процессы ещё живы).
- Для той же сессии и того же текста последнего user-промпта на 24 часа
  сохраняется latch (`task-uncertain.json`): повторная отправка того же
  промпта блокируется с тем же явным сообщением, чтобы исключить слепой replay;
  другой follow-up промпт разрешён и продолжает ту же привязку. Перед ручным
  повтором/рестартом проверяйте реально активные Task и фоновые процессы
  (`job_status`/`job_log`/процессы), а не только `inflight`.

## T3 Code MCP из Task

Если запрос пришёл от Pi-процесса, запущенного T3 Code, bridge находит этого
клиента по точному loopback-сокету (`ConnectInfo` + `/proc/net/tcp` + fd inode),
читает его `T3_MCP_URL`, `T3_MCP_BEARER_TOKEN`, `T3CODE_THREAD_ID` и
`T3_PI_RUNTIME_MODE`, проверяет loopback-endpoint и отправляет контекст в память
Dev gateway по Unix-сокету `~/.local/state/gemini-task-mcp/bridge-control.sock`
(peer credentials сверяются с MainPID моста). Токен **не пишется на диск**, не
попадает в промпт, Dev MCP-события и ответы модели; после хода контекст удаляется
из памяти.

Dev MCP отдаёт модели ограниченный набор T3-инструментов:
`orchestrator_capabilities`, `t3_thread_read`, `t3_queue` (только `list`/`read`),
`delegate_task`, `task_status`, `task_wait`. Они работают только в рамках
исходного T3-треда: чужие `threadId`, project/environment и задачи отклоняются,
`delegate_task` запрещён для делегированных дочерних тредов (рекурсия) и требует
`full-access` у исходного треда. Повторный вызов `delegate_task` с тем же
`clientRequestId`/аргументами при resume возвращает сохранённый результат и не
создаёт второго T3-ребёнка. `agent_start` остаётся локальным Dev MCP-джобом и
не считается T3-сабом; T3-дочерние ходы получают `turn_id` с префиксом `c`, а
повторный `agent_start` с теми же аргументами не запускает второго ребёнка даже
после вытеснения job из памяти. Привязки Gemini-чатов дополнительно ограничены
`t3_thread_id`, чтобы треды с совпавшим session key не делили историю.

## Остановка (abort)

- Когда HTTP-клиент (обычный `pi`) обрывает поток, мост выставляет `cancel`,
  создаёт `~/.local/state/gemini-task-mcp/events/<turn_id>.cancel` и отправляет
  веб-мутацию остановки Task:
  `graphqlSubscriptionChatTransportStopMutation` через
  `POST /_/BardChatUi/graphql/schemas/GEMINI_WEB_GRAPHQL/executeQuery`
  (`querySignature: 2/JhL8GIbdRGuC0vQBPDR5QO8bf0j8tbEVB0TOzsiOOFU=`,
  `input: {resumeToken, partialResponseAlreadyPresented: true}`).
- Опрос отмены в Dev MCP убивает активный `bash`/`grep` этого `turn_id`
  (фоновые `job_start`/`agent_start` не отменяются, для них есть `job_stop`).
- Финальный снапшот остановленного Task приходит как `COMPLETED` с пустым
  текстом (без `responseAborted`). Мост считает это штатной остановкой,
  сохраняет привязку с тем же `conversationId`, поэтому следующее сообщение
  продолжает тот же чат Gemini Task с сохранённым контекстом.
- Обнаружение обрыва клиента занимает до ~2–4 с: поток шлёт SSE-комментарии
  `: keepalive`, чтобы ошибка записи случилась быстрее.
