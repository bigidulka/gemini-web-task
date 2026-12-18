# Gemini Web Task: unified bridge + Dev MCP

Один репозиторий для связки **Pi → Gemini Web Task → локальные инструменты**:

- **`bridge/`** — Rust-мост `gemini-unified-bridge`: OpenAI-совместимый `http://127.0.0.1:8082/v1`
  поверх Gemini Web (режим Task/`Remy`, модели `gemini-task-hydrogen|neon|carbon`).
  Исходящий трафик к Gemini идёт через `GEMINI_BRIDGE_PROXY` (US HTTP-прокси).
- **`mcp/`** — Python MCP Dev-шлюз (`dev_gateway.py`, `dev_mcp.py`, `dev_jobs.py`, `dev_skills.py`,
  `dev_events.py`) для приложения `@Gemini Task Dev`: `list/read/grep/write/edit/bash`, `skill_*`,
  `job_*`, `agent_start`. Здесь же синтетический `probe.py` и legacy `server.py`.
- **`deploy/`** — user-systemd юниты, шаблон `bridge.env`, установщик `install.sh`, пример CF-туннеля.

Схема:

```text
 Pi (OpenAI API client) ──> 127.0.0.1:8082 gemini-unified-bridge ──(US HTTP proxy)──> Gemini Web Task
                                                                                         │
                                                       @Gemini Task Dev MCP calls       ▼
 local files / bash <── host-network Dev gateway 127.0.0.1:8767 <── cloudflared tunnel <─┘
```

Dev gateway работает **на хостовой сети** (видит `127.0.0.1` и локальные сервисы), а US-egress
применяется только к запросам моста в Gemini Web (`GEMINI_BRIDGE_PROXY`), поэтому изоляция
отдельного netns для MCP не нужна.

Если Task-ход запущен из T3 Code, bridge привязывает его к исходному T3-треду (через loopback
клиент Pi и его T3 env) и передаёт контекст в память Dev gateway по Unix-сокету; Dev MCP отдаёт
ограниченные T3-инструменты: `orchestrator_capabilities`, `t3_thread_read`, `t3_queue`,
`delegate_task`, `task_status`, `task_wait`. Токены и endpoint не пишутся на диск и не попадают
модели; чужие треды/проекты/окружения и рекурсия запрещены, привязки чатов ограничены
`t3_thread_id`, `delegate_task` и `agent_start` дедуплицируются при resume.

---

## Как правила и контекст передаются из Pi (харнесса) в Gemini Web Task

Проверено по исходникам (`bridge/src/openai.rs`, `bridge/src/web/task.rs`, `bridge/examples/pi-task.ts`).

1. **Сборка на стороне Pi.** Перед `POST /v1/chat/completions` харнесс собирает единый `system`:
   иерархия файлов правил (`AGENTS.md`/`CLAUDE.md`, `<preamble>`, `<addendum>`, `<project_context>`,
   `<cwd>`), каталог скиллов (имена/описания), системные инструкции Pi. История и текущая реплика
   идут массивом `messages`.
2. **Трансляция в мосте (`bridge/src/openai.rs` → `bridge/src/web/task.rs`).**
   - `parse_messages` склеивает все `system`/`developer` сообщения в одну строку `system`.
   - `instructions_from_system(system)` вытаскивает `<preamble>` (кроме стандартной преамбулы Pi
     «You are a coding assistant running inside pi…»), `<addendum>`, `<project_context>`, `<cwd>`
     и добавляет фиксированные `task_rules(cwd)` (локальные пути, `@Gemini Task Dev`, `job_*`,
     `agent_start`, запрет подмены инструментов и т.п.).
   - **Жёсткого обрезания длины system prompt в мосте нет:** `instructions_from_system` просто
     склеивает части через `parts.join("\n\n")`; `run_task` добавляет только строку
     `[Pass turn_id="…" to every Dev MCP call this turn. Do not print it.]`.
   - **Первый ход новой сессии:** `include_init = binding.is_none() || binding.init != TASK_INIT_VERSION`;
     при `true` в промпт кладётся `instructions_from_system(system) + "\n\n[User message]\n" + prompt`
     (и `cursor` только если привязка уже была). После ответа сохраняется привязка
     `{conversation_id, fp_history_version, init, mode, actual, effort}`.
   - **Последующие ходы (`-c`, тот же чат):** `include_init = false`, в Gemini уходит только текст
     новой реплики — контекст и правила живут в чате Gemini Task. Привязка хранится в
     `~/.local/state/gemini-unified-bridge/task-sessions.json`.
   - **Если `task_id`/привязка сброшена** (новый ключ сессии, очистка/удаление файла привязки,
     новый `prompt_cache_key`/`session_id`/`x-session-affinity`): `load_binding` вернёт `None` →
     `include_init = true` → правила и `cwd` отправляются заново. При смене `TASK_INIT_VERSION`
     инструкции переотправляются в существующий чат.
   - Ключ сессии выбирается так: `session_id` → `x-session-affinity` → `prompt_cache_key` →
     fallback-хэш от `system + first_user`.
   - Если в Gemini чат-конversation истёк/удалён на стороне Google, мост вернёт ошибку продолжения
     и **не** сотрёт привязку сам: удалите запись из `task-sessions.json` (или начните новую
     сессию) — следующий запрос создаст новый чат с повторной отправкой правил.
   - Длинный ход, разбитый Google на сегменты `RESUMABLE`, мост продолжает автоматически (до 64
     продолжений / 4 часов) без повтора промпта. Если новый чат упал уже после получения
     `conversationId`, provisional-привязка сохраняется, и следующая реплика остаётся в том же чате.
3. **Вызовы Pi.** В потоковом режиме мост регистрирует схемы разрешённых инструментов
   текущего запроса на срок жизни хода. Gemini Task вызывает `pi_tools` и `pi_call` через
   Dev MCP. Исходный процесс Pi выполняет вызов и возвращает результат в тот же Task.
   Обычный блок `<tools>` не копируется в промпт. Установка требует Python `jsonschema`
   с `referencing`. Подробности и привязка маршрутов описаны в
   [руководстве Task](bridge/docs/gemini-task.md).

---

## Требования

- Linux x86_64 с **user systemd** (сервисы работают от обычного пользователя).
- Rust **1.85+**, `cargo`, C++20-компилятор (`g++`), `libstdc++`.
- Python **3.11+**, `cloudflared` **2026.12+** (в `/usr/bin/cloudflared`), `ss` (`iproute2`),
  `libsecret-tools` (`secret-tool`) для чтения OAuth-токена из keyring Chrome.
- Chrome/Chromium-профиль с выполненным входом в Google-аккаунт(ы) Gemini Web.
- US HTTP(S)-прокси для `GEMINI_BRIDGE_PROXY` (мост собран с `reqwest` без `socks` —
  используйте `http://host:port`).
- Статический **SpiderMonkey** (заголовки + `lib/libjs_static.a`): положить в
  `bridge/vendor/spidermonkey/` (каталог в `.gitignore`) или задать `SPIDERMONKEY_DIR`.
  `vendor-patched/libjsrust.a` уже в репозитории.
- `pi` (Pi coding agent) с расширением/провайдером `gemini-bridge` — для клиентской части.

---

## Пошаговая развёртка

### 1. Репозиторий

```bash
git clone <REPO_URL> ~/Projects/services/gemini-web-task   # или скопировать каталог
cd ~/Projects/services/gemini-web-task
```

Systemd-юниты используют `@@REPO@@` как плейсхолдер; `deploy/install.sh` подставит фактический путь.

### 2. Сборка моста и probe-бинарника

SpiderMonkey: положите `include/` и `lib/libjs_static.a` в `bridge/vendor/spidermonkey/`
или экспортируйте `SPIDERMONKEY_DIR=/path/to/spidermonkey`.

```bash
cd bridge
cargo build --release                    # соберёт target/release/gemini-unified-bridge
cargo build --example task_probe         # нужен для pi-task --probe/legacy stdio (debug)
# при ограниченных ресурсах: nice -n 10 ionice -c 3 env OMP_NUM_THREADS=4 OPENBLAS_NUM_THREADS=4 cargo build --offline --release
cd ..
```

### 3. Окружение и Chrome-профиль моста

```bash
mkdir -p ~/.config/gemini-unified-bridge
cp deploy/bridge.env.example ~/.config/gemini-unified-bridge/bridge.env
chmod 600 ~/.config/gemini-unified-bridge/bridge.env
$EDITOR ~/.config/gemini-unified-bridge/bridge.env
```

Заполните `GEMINI_BRIDGE_ACCOUNTS` (через запятую), `GEMINI_BRIDGE_CHROME_PROFILE`
(профиль Chrome с входом в эти аккаунты) и `GEMINI_BRIDGE_PROXY` (US HTTP-прокси).
`GEMINI_BRIDGE_BACKEND=web` и `GEMINI_BRIDGE_WEB_ENGINE=webchannel` нужны для Task-моделей.
Мост берёт OAuth refresh-token из Chrome (`Web Data` → `token_service`), ключ дешифровки — из
keyring (`secret-tool`), поэтому Chrome-профиль должен быть доступен пользователю сервиса.

### 4. Systemd-юниты

```bash
./deploy/install.sh
```

Скрипт подставит `@@REPO@@` в `~/.config/systemd/user/{gemini-unified-bridge,gemini-task-probe}.service`,
сделает `~/.local/bin/pi-task → <repo>/mcp/pi-task` и выполнит `daemon-reload`.

```bash
systemctl --user enable --now gemini-unified-bridge.service
systemctl --user status gemini-unified-bridge.service
curl -s http://127.0.0.1:8082/health
curl -s http://127.0.0.1:8082/v1/models
```

`/health` должен вернуть `"status":"ok"` и аккаунты с `"ready":true`; в `/v1/models` должны быть
`gemini-task-hydrogen`, `gemini-task-neon`, `gemini-task-carbon`.

### 5. Dev MCP-шлюз и Cloudflare-туннель

```bash
mkdir -p ~/.config/gemini-task-mcp/dev
chmod 700 ~/.config/gemini-task-mcp ~/.config/gemini-task-mcp/dev
touch ~/.config/gemini-task-mcp/dev.enabled
# токен именованного Cloudflare Tunnel (из dashboard, без пробелов/переносов):
install -m 600 /dev/null ~/.config/gemini-task-mcp/tunnel.token
$EDITOR ~/.config/gemini-task-mcp/tunnel.token
mkdir -p ~/Projects/_tmp   # us_probe.py кладёт временные конфиги в ~/Projects/_tmp/gem-task-us
systemctl --user start gemini-task-probe.service
systemctl --user status gemini-task-probe.service
```

`gemini-task-probe.service` запускает `mcp/cloudflare/us_probe.py`: он поднимает
`dev_gateway.py serve` на **`127.0.0.1:8767`** (хостовая сеть) и `cloudflared tunnel run` с
`--token-file ~/.config/gemini-task-mcp/tunnel.token` (протокол `http2`, IPv4 edge).
В Cloudflare dashboard у именованного туннеля должен быть public hostname (например
`gemini-task-lab.ternavoai.com`) → `http://127.0.0.1:8767`.

Если публичный origin отличается от `https://gemini-task-lab.ternavoai.com`:
- добавьте в `gemini-task-probe.service` `Environment=GEMINI_TASK_PUBLIC_ORIGIN=https://<PUBLIC_HOST>`
  (и перезапустите юнит);
- для `pi-task`/`run_probe.py` экспортируйте ту же переменную (или задайте в окружении запуска).

### 6. Подключение коннектора в Gemini

1. В Gemini откройте настройки приложений/коннекторов → добавьте custom MCP app с URL
   `https://gemini-task-lab.ternavoai.com/dev/mcp` (или `https://<PUBLIC_HOST>/dev/mcp`).
2. Google откроет OAuth-страницу на вашем origin (`/authorize`); на ней показывается pairing
   fingerprint. На хосте выполните в течение 3 минут:
   ```bash
   python3 mcp/dev_gateway.py approve <pairing-fingerprint>
   ```
   и обновите страницу. После подтверждения `dev_gateway.py` сохранит отдельный файл разрешения (только хеши).
3. В карточке приложения `@Gemini Task Dev` выдайте инструментам разрешение «Разрешать всегда»
   (Dev-инструменты: `list, read, grep, write, edit, bash, skill_list, skill_read, job_start,
   job_status, job_log, job_stop, agent_start`).
4. Отозвать доступ / закрыть вход: `python3 mcp/dev_gateway.py revoke`, удалить
   `~/.config/gemini-task-mcp/dev.enabled` и перезапустить `gemini-task-probe.service`.

### 7. Настройка Pi

Провайдер `gemini-bridge` в `~/.pi/agent/models.json`:

```json
{
  "providers": {
    "gemini-bridge": {
      "baseUrl": "http://127.0.0.1:8082/v1",
      "api": "openai-completions",
      "models": [
        {
          "id": "gemini-task-hydrogen",
          "name": "Gemini Task · Hydrogen (Bridge)",
          "api": "openai-completions",
          "input": ["text"],
          "contextWindow": 131072,
          "maxTokens": 65536,
          "reasoning": true,
          "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
          "compat": {
            "supportsDeveloperRole": true,
            "supportsReasoningEffort": true,
            "supportsUsageInStreaming": true,
            "maxTokensField": "max_tokens",
            "promptCacheKeyMode": "enabled",
            "sendSessionAffinityHeaders": true,
            "sessionAffinityFormat": "openai"
          },
          "thinkingLevelMap": {
            "off": "standard", "minimal": null, "low": null,
            "medium": "medium", "high": "extended", "xhigh": null, "max": null
          }
        },
        {"id": "gemini-task-neon", "name": "Gemini Task · Neon (Bridge)"},
        {"id": "gemini-task-carbon", "name": "Gemini Task · Carbon (Bridge)"}
      ]
    }
  }
}
```

*(поля `gemini-task-neon`/`gemini-task-carbon` — такие же, как у `hydrogen`)*.

Запуск (обычный путь, без отдельного расширения):

```bash
pi --model gemini-bridge/gemini-task-hydrogen --thinking high
pi -c    # продолжить тот же чат Gemini Task
```

Опционально `pi-task` (`~/.local/bin/pi-task` из `deploy/install.sh`) — обёртка с изолированным
профилем Pi (`--offline --no-mcp --no-tools`, расширение `bridge/examples/pi-task.ts`).
`pi-task --model hydrogen|neon|carbon`, `pi-task -c`, `pi-task --probe` (синтетический probe).
Для `pi-task` нужны собранный `bridge/target/debug/examples/task_probe` и активный
`gemini-unified-bridge.service`.

---

## Проверка

```bash
# 1) мост
curl -sS http://127.0.0.1:8082/health
curl -sS http://127.0.0.1:8082/v1/models

# 2) Python-тесты (из каталога mcp)
cd mcp
python3 -B tests/test_dev_jobs.py
python3 -B tests/test_dev_mcp.py
python3 -B tests/test_dev_pi.py
python3 -B tests/test_dev_t3.py
python3 -B tests/test_dev_gateway.py
python3 -B tests/test_pi_init.py
PYTHONDONTWRITEBYTECODE=1 python3 tests/test_mcp_e2e.py   # legacy synthetic server.py
```

Тесты используют временные каталоги в `~/Projects/_tmp/gem-task-*`. Rust-тесты:

```bash
cd bridge && cargo test --lib
```

Smoke-проверка в Pi: запустите `pi --model gemini-bridge/gemini-task-hydrogen`, попросите
`list` / `read` файл в текущем проекте; затем прервите ход (Ctrl+C) и `pi -c` — должен
продолжиться тот же чат Gemini Task без повторной отправки правил.

---

## Безопасность и эксплуатация

- **Секреты не коммитятся**: `bridge.env`, `tunnel.token`, `dev/grant.json`, `task-sessions.json`
  создаются только локально с правами `0600`/`0700`. В репозитории — только `.example`-шаблоны.
- Dev MCP даёт **полный доступ к файлам и shell от вашего пользователя** (не root; изолированный
  env, без systemd-прав). Подключайте только собственный Gemini-аккаунт, не публикуйте URL без
  OAuth-привязки. `/dev/mcp` требует Bearer access token; pairing подтверждается локально
  (`approve`), `grant.json` хранит только SHA-256.
- `Origin` на `/dev/mcp` разрешён только `None` или `https://gemini.google.com`; чужие — `403`.
- `us_probe.py` запускает gateway на хостовой сети намеренно; если нужна обратная изоляция —
  не используйте `dev.enabled` и остановите `gemini-task-probe.service`.
- `run_probe.py`/`pi-task` читают `/proc/<MainPID моста>/environ` (`GEMINI_BRIDGE_ACCOUNTS`,
  `GEMINI_BRIDGE_PROXY`) — мост должен работать как user-сервис под тем же UID.
- Логи и события: `~/.local/state/gemini-task-mcp/events/<turn_id>.jsonl` (создаются с `0600`
  при ходе, удаляются по завершении); `journalctl --user -u gemini-unified-bridge -u gemini-task-probe`.

### Частые проблемы

| Симптом | Причина / решение |
|---|---|
| `accounts[].needs_reauth=true` | Chrome-профиль не залогинен в этот аккаунт: откройте Chrome с `--user-data-dir=<profile>` и войдите заново. |
| `Gemini Task Dev is disabled or unpaired` | Нет `~/.config/gemini-task-mcp/dev.enabled` или `dev/grant.json` — пройдите шаг 6. |
| `MCP offline. Run systemctl --user start gemini-task-probe.service` | Поднимите юнит probe. |
| `test endpoint not connected` / `Task connector disabled` | В Gemini не подключено/отключено приложение MCP — проверьте коннектор. |
| Застрял старый чат Gemini Task | Удалите соответствующую запись в `~/.local/state/gemini-unified-bridge/task-sessions.json` (или новую сессию Pi) — правила уйдут заново. |
| `invalid GEMINI_BRIDGE_PROXY URL` | Убедитесь, что прокси HTTP(S) (`http://...`), не `socks5://`. |
