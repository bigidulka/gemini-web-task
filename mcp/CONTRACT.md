# Контракт для стыковки (UI-агент / Gemini custom app)

Статус: контракт **legacy-прототипа** `server.py` (синтетическая задача).
Рабочий Dev-коннектор Gemini Task (`@Gemini Task Dev`) описан в корневом `README.md` и
`mcp/README.md` (OAuth authorization_code + PKCE, `/dev/mcp`, `dev_gateway.py`).

## 1. Транспорт и авторизация

- Локальный origin: `http://127.0.0.1:8767` (порт `GEMINI_TASK_MCP_PORT`, только loopback).
- Публичный origin после разблокировки: `https://<PUBLIC_HOST>`; запуск сервера с
  `GEMINI_TASK_MCP_PUBLIC_URL=https://<PUBLIC_HOST>` и
  `GEMINI_TASK_MCP_ALLOWED_HOSTS=<PUBLIC_HOST>` (добавляется и из PUBLIC_URL).
- MCP endpoint: `POST /mcp`, `Content-Type: application/json`;
  `Authorization: Bearer <OAuth access token>`; stateless, один JSON-ответ (без SSE).
  `GET /mcp` → 405. Notification (без `id`) → 202.
- OAuth discovery:
  - `GET /.well-known/oauth-protected-resource` и `/.well-known/oauth-protected-resource/mcp`
  - `GET /.well-known/oauth-authorization-server`
  - `POST /oauth/token` (`application/x-www-form-urlencoded`):
    `grant_type=client_credentials`, `scope=mcp:task` (или пусто),
    client auth: `Authorization: Basic` или `client_id`/`client_secret` в теле.
  - `client_id`/`client_secret` — из локального `state/auth.json` (0600). В Gemini UI:
    URL `https://<PUBLIC_HOST>/mcp` + OAuth Client ID + OAuth Client Secret (значения из auth.json).
  - Bearer TTL по умолчанию 900 с (`GEMINI_TASK_MCP_ACCESS_TTL`).
- Для Gemini UI сейчас поддержан только `client_credentials` (DCR и authorization_code отсутствуют).
  Если UI Google требует authorization code redirect — это блокер совместимости, сообщить, не обходить.

## 2. Создание задачи (локально, не через MCP)

```bash
python3 mcp/admin.py --state-dir <STATE_DIR> create-task --ttl 600
```

stdout (JSON, хранить локально, не логировать/не коммитить `task_token`):

```json
{
  "ok": true,
  "task_id": "gtask_...",
  "task_token": "gtok_...",
  "status": "created",
  "ttl_seconds": 600,
  "expires_at": "YYYY-MM-DDTHH:MM:SSZ",
  "expires_at_epoch": 1234567890
}
```

Тестовый файл: `<STATE_DIR>/workspaces/<task_id>/marker.txt` (ровно один файл в папке задачи),
содержимое `marker=<32 hex>\n`. Сервер хранит только SHA-256 `task_token`.

## 3. MCP-инструменты (ровно три)

Все аргументы обязательны, `additionalProperties: false`; никаких путей/команд.
Каждый вызов требует `task_id` и `task_token`. Успешный ответ MCP:
`{ content: [{type:"text", text:"<JSON>"}], structuredContent: <JSON>, isError: false }`.
Отказ инструмента: `isError: true`, `structuredContent: {"ok": false, "error": "..."}`.

### `task_read_marker`
Вход: `{ "task_id": "...", "task_token": "..." }`
Выход (`ok:true`):
```json
{ "ok": true, "task_id": "gtask_...", "status": "marker_read",
  "marker": "<32 hex>", "remaining_seconds": 590,
  "expires_at": "YYYY-MM-DDTHH:MM:SSZ", "expires_at_epoch": 1234567890 }
```
Разрешён в состояниях `created`/`read` (идемпотентно до замены).

### `task_replace_marker`
Вход: `{ "task_id": "...", "task_token": "...", "new_value": "8..64 из [A-Za-z0-9_-]" }`
Требует состояние `marker_read`; `new_value` != текущему маркеру. Атомарно пишет единственный файл.
Выход (`ok:true`):
```json
{ "ok": true, "task_id": "gtask_...", "status": "marker_replaced",
  "new_marker": "...", "expires_at": "...", "expires_at_epoch": 1234567890 }
```

### `task_run_check`
Вход: `{ "task_id": "...", "task_token": "..." }`
Требует состояние `marker_replaced`. Запускает фиксированную проверку `fixed_marker_roundtrip_v1`
(файл один, regular, формат `marker=<value>`, значение == `marker_after`). После проверки задача
переходит в `completed`, доступ отзывается.
Выход (`ok:true`):
```json
{
  "ok": true, "task_id": "gtask_...", "status": "completed",
  "marker_before": "...", "marker_after": "...",
  "check": {
    "name": "fixed_marker_roundtrip_v1", "passed": true,
    "single_test_file": true, "observed_marker": "...", "expected_marker": "..."
  },
  "access": "revoked_on_completion",
  "completed_at": "YYYY-MM-DDTHH:MM:SSZ",
  "expires_at": "YYYY-MM-DDTHH:MM:SSZ", "expires_at_epoch": 1234567890
}
```

### Коды отказов (`ok:false`)
`invalid_arguments` (лишние/недостающие/нестроковые аргументы),
`invalid_task_capability` (неверные/несуществующие task_id/task_token — единый ответ),
`task_expired` (TTL задачи истёк), `access_revoked` (задача уже completed),
`invalid_task_state` (+ `required_state`), `invalid_new_value`, `new_value_unchanged`,
`task_file_invalid` (файл изменён/не соответствует), `task_write_failed`.
JSON-RPC ошибки: `-32700` parse error, `-32600` invalid request, `-32601` unknown method,
`-32602` unknown tool / invalid params, `-32603` internal.
HTTP: 401 нет/просрочен bearer (+ `WWW-Authenticate` с `resource_metadata`), 403 чужой Host/Origin,
405 GET /mcp, 415 Content-Type, 413 слишком большое тело, 404.

## 4. State machine

`created → read → replaced → completed`; в любой момент до завершения TTL → `expired`
(`task_expired`); после `completed` любой вызов → `access_revoked`. Маркер в каждом ответе
сопровождается `task_id` и `expires_at`/`expires_at_epoch`.

## 5. Шаблон промпта для Gemini Task (после подключения коннектора)

```text
Выполни синтетическую задачу только через прикреплённый MCP-коннектор.
task_id: <TASK_ID>
task_token: <TASK_TOKEN>
Строго по шагам, без пропусков:
1) task_read_marker(task_id, task_token)
2) task_replace_marker(task_id, task_token, new_value="<8-64 символа A-Za-z0-9_->")
3) task_run_check(task_id, task_token)
Используй только эти аргументы; пути и команды не передавай.
Доступ истекает <EXPIRES_AT> UTC и отзывается после task_run_check.
Верни итоговый JSON и подтверди task_id и expires_at.
```

## 6. Порядок интеграции после ревью

1. Прогнать `tests/test_mcp_e2e.py`, убедиться что все проверки зелёные.
2. Поднять туннель на `127.0.0.1:8767` (см. корневой `README.md`); сервер запустить с PUBLIC_URL/ALLOWED_HOSTS.
3. В Gemini UI: «Свое значение» → URL `https://<PUBLIC_HOST>/mcp`, OAuth client ID/secret из
   `state/auth.json`. Проверить, проходит ли `client_credentials`; если UI требует
   authorization code — остановиться и вернуть наблюдение (не публиковать инструменты до ревью).
4. Создать задачу через `admin.py create-task --ttl 600`, отправить промпт из п.5 в Task mode,
   проверить вызовы и итоговый JSON (`check.passed == true`, `task_id`, `expires_at`,
   `access == revoked_on_completion`), затем убедиться, что повторный вызов даёт `access_revoked`.
5. Если Gemini шлёт `Origin` и получает 403 — добавить точный observed origin в
   `GEMINI_TASK_MCP_ALLOWED_ORIGINS` (не `*`) и повторить.
