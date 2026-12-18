# `mcp/` — локальный Dev MCP-шлюз для Gemini Task Dev

Python-часть связки: принимает вызовы инструментов от `@Gemini Task Dev` (через Cloudflare-туннель)
и выполняет их на локальной машине пользователя.

## Файлы

| Файл | Назначение |
|---|---|
| `dev_gateway.py` | OAuth-шлюз `127.0.0.1:8767`: `/dev/mcp` (MCP JSON-RPC), `/.well-known/*`, `/authorize`, `/register`, `/token`; pairing через `approve <fingerprint>`, отзыв `revoke`. |
| `dev_mcp.py` | Реализация Dev-инструментов (`DevHandler`, `make_server`, `call_tool`, схемы): `list`, `read`, `grep`, `write`, `edit`, `bash`, `skill_list`, `skill_read`, `job_start/status/log/stop`, `agent_start`. |
| `dev_jobs.py` | Фоновые задания (`job_*`): до 32 записей, до 8 одновременных процессов, последние 256 KiB лога на задание. |
| `dev_skills.py` | Навыки из `.pi/skills` и `.agents/skills` (проектный приоритет), запуск дочерних `agent_start` с дедупликацией повторов при resume. |
| `dev_t3.py` | Ограниченный доступ к T3 Code MCP для T3-запущенного Task-хода: `orchestrator_capabilities`, `t3_thread_read`, `t3_queue` (list/read), `delegate_task`, `task_status`, `task_wait`. Контекст T3 передаётся bridge в память gateway по Unix-сокету с проверкой peer credentials; токены не пишутся на диск. Проверки source thread, запрет рекурсии/чужих тредов и idempotency `clientRequestId`. |
| `dev_events.py` | События инструментов для UI Pi (`~/.local/state/gemini-task-mcp/events/<turn_id>.jsonl`), отмена активных команд по `turn_id`. |
| `cloudflare/us_probe.py` | Запуск `dev_gateway.py serve` (или `probe.py`) на хостовой сети + `cloudflared tunnel --token-file ~/.config/gemini-task-mcp/tunnel.token` на `127.0.0.1:8767`. |
| `probe.py` | Синтетический MCP-проба (3 инструмента вокруг `marker.txt`) для `--probe`/`--cycle-app`. |
| `run_probe.py` | stdio-транспорт для `pi-task`/extension (запускает `bridge/target/debug/examples/task_probe`). |
| `server.py`, `task_store.py`, `admin.py` | Legacy-прототип синтетического MCP с OAuth `client_credentials` и capability-токенами (`CONTRACT.md`). |
| `pi-task`, `print_stream.py` | Обёртка запуска Pi (`--offline --no-mcp --no-tools`) с `bridge/examples/pi-task.ts`. |
| `tests/` | `test_dev_jobs.py`, `test_dev_mcp.py`, `test_dev_gateway.py`, `test_pi_init.py`, `test_mcp_e2e.py`. |
| `CONTRACT.md` | Контракт legacy-прототипа `server.py`. |

## Переменные окружения

- `GEMINI_TASK_PUBLIC_ORIGIN` — публичный HTTPS-origin туннеля (по умолчанию
  `https://gemini-task-lab.ternavoai.com`); используется в OAuth-метаданных `dev_gateway.py` и
  в `run_probe.py` для `GEMINI_TASK_VERIFIED_URL`.
- `GEMINI_DEV_TOKEN_FILE`, `GEMINI_DEV_CWD` — автономный запуск `dev_mcp.py` (bearer-токен в
  приватном файле `0600` и рабочий каталог по умолчанию).
- `GEMINI_TASK_MCP_PUBLIC_URL`, `GEMINI_TASK_MCP_ALLOWED_HOSTS`, `GEMINI_TASK_MCP_ALLOWED_ORIGINS`,
  `GEMINI_TASK_MCP_STATE_DIR`, `GEMINI_TASK_MCP_ACCESS_TTL` — настройки legacy `server.py`.
- `GEMINI_TASK_PROBE_BIN` — путь к `task_probe` для `run_probe.py` (по умолчанию
  `<repo>/bridge/target/debug/examples/task_probe`).
- `GEMINI_TASK_PROBE_SCRIPT` — путь к `run_probe.py` для `bridge/examples/pi-task.ts`
  (по умолчанию `<repo>/mcp/run_probe.py`).
- `GEMINI_TASK_TIMEOUT_MS` — клиентский таймаут Task-хода (по умолчанию 10–15 мин, максимум 2 ч).

## Запуск и сопряжение

```bash
# 1) включить Dev-режим и положить токен туннеля (0600)
mkdir -p ~/.config/gemini-task-mcp/dev && chmod 700 ~/.config/gemini-task-mcp ~/.config/gemini-task-mcp/dev
touch ~/.config/gemini-task-mcp/dev.enabled
# tunnel.token — токен именованного Cloudflare Tunnel, chmod 600

# 2) запустить (обычно через gemini-task-probe.service из deploy/)
systemctl --user start gemini-task-probe.service

# 3) сопряжение: в Gemini добавить https://<PUBLIC_HOST>/dev/mcp, затем на хосте:
python3 dev_gateway.py approve <pairing-fingerprint>

# 4) отзыв/закрытие:
python3 dev_gateway.py revoke && rm -f ~/.config/gemini-task-mcp/dev.enabled
```

`dev_gateway.py serve` — хостовая сеть, слушает только `127.0.0.1:8767`; `/dev/mcp` требует
Bearer access token (OAuth `authorization_code` + PKCE), `Origin` допускается только
`https://gemini.google.com` или отсутствует. `dev/grant.json` хранит только SHA-256 хеши.

## Ограничения инструментов

- `bash`: неинтерактивный `/bin/bash --noprofile --norc -c`, `timeout` 1–300 с (по умолчанию 30),
  окружение урезано (`PATH`, `HOME`, `USER`, `LANG`, `LC_ALL`, `XDG_RUNTIME_DIR`), вывод ограничен
  64 KiB (`[Output truncated at 64 KiB]`).
- `read`/`list`: `offset` ≥ 1, `limit` ≤ 2000; `edit` заменяет единственное вхождение в файле
  ≤ 8 MiB; `write` создаёт родительские каталоги.
- Доступ не ограничен `cwd` (передаётся абсолютный путь проекта); запуск от вашего пользователя,
  без root-прав.
- `job_*`: перезапуск Pi сохраняет процессы, перезапуск сервиса завершает и очищает журнал.
- `agent_start`: дочерний `pi-task --no-session -p` (модель Hydrogen, правила своей папки, без
  дальнейшего делегирования). Дочерний probe запускается через `systemd-run --user` от
  корректного host UID (`/run/user/<uid>`), а stderr probe попадает в диагностику ошибок
  (`Task probe exited before final reply (...)`). Повторный тот же вызов в том же `turn_id`
  возвращает существующий job, а не запускает второго ребёнка; соответствие хранится в
  `~/.local/state/gemini-task-mcp/agent-starts.json`, переживает вытеснение job из памяти.
- T3-инструменты доступны только если Task-ход пришёл от Pi-процесса, запущенного T3 Code
  (bridge находит клиента по loopback-сокету и читает его T3 env, не передавая токены модели).
  `t3_thread_read`/`t3_queue` работают только с исходным тредом; `delegate_task` требует
  `full-access`, запрещает рекурсию и чужие project/environment, дедуплицируется по
  `clientRequestId`; `task_status`/`task_wait` видят только задачи, делегированные этим тредом.
  T3-дочерние ходы получают `turn_id` с префиксом `c`, поэтому локальный `agent_start` для них
  закрыт даже при потере контекста.

## Проверки

```bash
python3 -B tests/test_dev_jobs.py
python3 -B tests/test_dev_mcp.py
python3 -B tests/test_dev_gateway.py
python3 -B tests/test_pi_init.py
PYTHONDONTWRITEBYTECODE=1 python3 tests/test_mcp_e2e.py
```
