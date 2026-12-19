# Gemini Web Task для Pi и T3

Одна сессия Pi продолжает один чат Gemini Task (Remy). Gemini хранит контекст,
а Pi выполняет разрешённые вызовы инструментов. Результат возвращается в тот же ход Task.

```text
Pi / T3  ←── OpenAI API ──→  Rust bridge  ←──→  Gemini Task
                                 ↕                  │
                              Dev MCP  ←── HTTPS / OAuth
```

- [Rust-мост](bridge/) принимает запросы на `http://127.0.0.1:8082/v1`. Он поддерживает
  `gemini-task-hydrogen`, `gemini-task-neon` и `gemini-task-carbon`.
- [Dev MCP](mcp/) передаёт каталог и вызовы Pi через `pi_tools` и `pi_call`.
  Для самостоятельных задач доступны файлы, Bash, навыки и фоновые процессы.
- [Развёртывание](deploy/) включает пользовательские службы systemd и Cloudflare Tunnel.
  Шлюз слушает `127.0.0.1:8767` в сети хоста. Прямые подключения моста используют
  `GEMINI_BRIDGE_PROXY`. [Изолированные профили](bridge/docs/gemini-task.md#профили-task)
  используют собственные маршруты.

При запуске из T3 Code мост привязывает чат к исходному треду по `t3_thread_id`
и передаёт контекст в память Dev MCP через локальный Unix-сокет. Шлюз предоставляет
`orchestrator_capabilities`, `t3_thread_read`, `t3_queue`, `delegate_task`, `task_status`
и `task_wait` в пределах разрешённого контекста T3. При возобновлении хода он
проверяет повторы `delegate_task` и `agent_start`. Токены T3 остаются в памяти
и не попадают в запрос модели.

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
   - **Последующие ходы (`-c`, тот же чат).** При `include_init = false` мост передаёт новую
     реплику, идентификатор хода и применимые правила вызова инструментов.
     История и проектные инструкции остаются в чате Gemini Task. Привязка хранится в
     `~/.local/state/gemini-unified-bridge/task-sessions.json`.
   - **Если `task_id`/привязка сброшена** (новый ключ сессии, очистка/удаление файла привязки,
     новый `prompt_cache_key`/`session_id`/`x-session-affinity`): `load_binding` вернёт `None` →
     `include_init = true` → правила и `cwd` отправляются заново. При смене `TASK_INIT_VERSION`
     инструкции переотправляются в существующий чат.
   - Ключ сессии выбирается так: `session_id` → `x-session-affinity` → `prompt_cache_key` →
     fallback-хэш от `system + first_user`.
   - Если в Gemini чат истёк/удалён на стороне Google, мост вернёт ошибку продолжения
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
- Python **3.11+** с пакетами `jsonschema` и `referencing` для `/usr/bin/python3`,
  `cloudflared` **2026.12+** (в `/usr/bin/cloudflared`), `ss` (`iproute2`),
  `libsecret-tools` (`secret-tool`) для доступа к keyring Chrome в прямом режиме.
- `jq` для диагностических команд.
- Chrome/Chromium-профиль с выполненным входом в Google-аккаунт(ы) Gemini Web.
- HTTP(S)-прокси для прямого подключения через `GEMINI_BRIDGE_PROXY` (мост собран с `reqwest` без `socks` —
  используйте `http://host:port`).
- Статический **SpiderMonkey** (заголовки + `lib/libjs_static.a`): положить в
  `bridge/vendor/spidermonkey/` (каталог в `.gitignore`) или задать `SPIDERMONKEY_DIR`.
  `vendor-patched/libjsrust.a` уже в репозитории.
- `pi` (Pi coding agent) с расширением/провайдером `gemini-bridge` — для клиентской части.

---

## Пошаговая развёртка

### 1. Репозиторий

```bash
git clone https://github.com/bigidulka/gemini-web-task.git ~/Projects/services/gemini-web-task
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
cp -n deploy/bridge.env.example ~/.config/gemini-unified-bridge/bridge.env
chmod 600 ~/.config/gemini-unified-bridge/bridge.env
$EDITOR ~/.config/gemini-unified-bridge/bridge.env
```

В `GEMINI_BRIDGE_ACCOUNTS` перечислите аккаунты через запятую. Укажите
`GEMINI_BRIDGE_BACKEND=web`. Для прямых подключений настройте
`GEMINI_BRIDGE_CHROME_PROFILE` и `GEMINI_BRIDGE_PROXY`. Для изолированного профиля
вход остаётся в Proteus. Если все аккаунты изолированы, установите юниты на шаге 4,
подключите Dev по шагам 5–6 и запустите мост после настройки профилей.

### 4. Systemd-юниты

```bash
./deploy/install.sh
```

Скрипт запишет путь к проекту в `~/.config/systemd/user/{gemini-unified-bridge,gemini-task-probe}.service`,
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
touch ~/.config/gemini-task-mcp/tunnel.token
chmod 600 ~/.config/gemini-task-mcp/tunnel.token
$EDITOR ~/.config/gemini-task-mcp/tunnel.token
mkdir -p ~/Projects/_tmp   # us_probe.py кладёт временные конфиги в ~/Projects/_tmp/gem-task-us
systemctl --user start gemini-task-probe.service
systemctl --user status gemini-task-probe.service
```

`gemini-task-probe.service` запускает `mcp/cloudflare/us_probe.py`: он поднимает
`dev_gateway.py serve` на **`127.0.0.1:8767`** (хостовая сеть) и `cloudflared tunnel run` с
`--token-file ~/.config/gemini-task-mcp/tunnel.token` (протокол `http2`, IPv4 edge).
В Cloudflare направьте свой публичный HTTPS-домен на `http://127.0.0.1:8767`.
Подставьте один и тот же домен в настройки обеих служб.

| Где настроить | Значение для примера |
|---|---|
| `systemctl --user edit gemini-task-probe.service`, секция `[Service]` | `Environment=GEMINI_TASK_PUBLIC_ORIGIN=https://task.example.com` |
| `~/.config/gemini-unified-bridge/bridge.env` | `GEMINI_TASK_VERIFIED_URL=https://task.example.com/dev/mcp` |

После изменения настроек перезапустите шлюз. Если мост уже работает,
перезапустите его между ходами.
Для запуска `run_probe.py` вручную также экспортируйте `GEMINI_TASK_PUBLIC_ORIGIN`.

### 6. Подключение коннектора в Gemini

1. В настройках коннекторов Gemini добавьте пользовательское приложение с адресом
   из `GEMINI_TASK_VERIFIED_URL`, включая `/dev/mcp`. Проверьте выбранный аккаунт.
2. На странице `/authorize` сверьте свой домен и подтвердите показанный отпечаток
   на машине со шлюзом. После выполнения команды обновите страницу в течение трёх минут.

   ```bash
   read -r -p "Отпечаток со страницы Dev: " fingerprint
   python3 mcp/dev_gateway.py approve "$fingerprint"
   ```

3. Сохраните приложение `Gemini Task Dev` в Gemini. Для работы без ручного подтверждения
   выберите **Always allow** для `pi_call` в доверенном аккаунте. Правила разрешений Pi
   остаются в силе. Настройка выполняется отдельно для каждого аккаунта.
   Google может отдельно запросить разовое согласие на передачу данных.
   Для ответа из Pi см. раздел 7.
4. Команда `python3 mcp/dev_gateway.py revoke` отзывает **все** локальные привязки Dev.
   Чтобы выключить Dev, удалите `~/.config/gemini-task-mcp/dev.enabled` и перезапустите шлюз.

### 6.1. Изолированный профиль для Neon

1. Запустите нужный профиль Proteus в headless-режиме. Проверьте его назначенный
   маршрут, вход, подписку и доступность Neon. Мост использует Python из
   `~/Projects/proteus-browser/.venv/bin/python`.
2. Вне репозитория создайте файл `task-profiles.json` с правами `0600`.
   Укажите его **абсолютный путь** в `GEMINI_TASK_PROFILES` в `bridge.env`.
   Замените все демонстрационные значения данными проверенного процесса. Хеш вычисляйте по логину
   из `GEMINI_BRIDGE_ACCOUNTS` без пробелов по краям и без перевода строки.

```json
[
  {
    "account": "<SHA-256 логина в нижнем регистре, 64 hex-символа>",
    "profile": "<ID профиля Proteus>",
    "proxy": "<ID назначенного прокси>",
    "pid": 12345,
    "started": "<точное значение started_at из Proteus>"
  }
]
```

3. Запустите мост по шагу 4. Если он уже работает, дождитесь окончания текущих
   ходов и выполните `systemctl --user restart gemini-unified-bridge.service`.
   После перезапуска Proteus заново проверьте маршрут, обновите `pid` и `started`
   и перезапустите мост.
   Для автоматического восстановления включите службу
   `systemctl --user enable --now gemini-task-profile-watch.service`. Она каждые
   45 секунд перезапускает остановленный headless-профиль, сверяет аккаунт и
   коннектор `Gemini Task Dev` перед обновлением `pid`/`started` и перезапускает
   мост только при нулевой нагрузке, если слот Task не готов. После двух подряд
   неудачных проверок каталога при нулевой нагрузке служба перезапускает зависший
   профиль, а в простое закрывает оставшиеся вкладки Task.

Если в файле есть профили, новые сессии Neon идут только через них. Продолжение
существующей сессии остаётся на исходном аккаунте. Мост не проверяет подписку
автоматически. Для пула Ultra добавляйте только профили с подтверждённым тарифом
и проверяйте фактическую модель ответа.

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
          "id": "gemini-task-neon",
          "name": "Gemini Task · Neon (Bridge)",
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
        }
      ]
    }
  }
}
```

Для Hydrogen или Carbon скопируйте объект модели, заменив `id` и `name`.
Поля `contextWindow` и `maxTokens` задают лимиты клиента. Они не показывают,
когда Gemini сжимает контекст.

**Автосжатие Pi.** После каждого ответа Task мост оценивает `usage.prompt_tokens`
по присланной истории, инструментам и их результатам. Для этого он использует
приближение Pi в четыре единицы UTF-16 на токен. Такой счётчик нужен клиенту
для запуска сжатия. По нему нельзя определить расход квоты или длину чата Google.

Мост распознаёт служебные запросы Pi 1.10 на создание и обновление сводки,
включая разбиение длинного хода. Он локально выбирает фрагменты предыдущей
сводки, сообщений пользователя и ответов агента. У длинных фрагментов сохраняются
начало и конец. Вывод и аргументы инструментов пропускаются. Часть деталей может
потеряться. Сжатие не создаёт чат Gemini, не вызывает MCP и не меняет привязку.
Следующий ход продолжает исходный Task.

**Разовые подтверждения в Pi и T3.** `deploy/install.sh` подключает
`bridge/examples/gemini-task-confirm.ts` в каталоге расширений Pi.
Уже запущенный Pi подхватит расширение при `/reload` или следующем запуске.
В интерактивной сессии запрос Gemini Task Dev для `pi_call` показывает имя
инструмента и JSON с аргументами. Проверьте адресата и содержимое перед выбором
«Разрешить один раз». Запросы и параметры могут сохраниться в истории Pi.

Выбор «Отклонить», отмена диалога, отсутствие интерфейса и таймаут в три минуты
не дают разрешения. Мост передаёт выбор в тот же чат, сохраняя подключение Pi.
После разрешения следующий вызов должен совпасть с показанным действием.
Штатные проверки прав Pi и T3 по-прежнему действуют.

Для других видов карточек, при отключённом расширении или разрыве связи
мост не выдаёт согласие. Если ход уже закрыт, подтвердить его задним числом
через Pi нельзя. Перед продолжением проверьте результаты предыдущих операций.

Обычный запуск

```bash
pi --model gemini-bridge/gemini-task-neon --thinking high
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
cd ..
```

Тесты используют временные каталоги в `~/Projects/_tmp/gem-task-*`. Rust-тесты:

```bash
(cd bridge && cargo test --lib)
```

### Проверка реального ответа

```bash
curl -fsS http://127.0.0.1:8082/health |
  jq '.accounts[] | {task_profile, ready, needs_reauth, inflight, cooldown_secs, model_cooldowns}'
```

Для изолированного слота ожидаются `task_profile=true`, `ready=true` и
`needs_reauth=false`. Общий статус `ok` возможен, даже если доступен лишь один слот.

По умолчанию на аккаунт допускается **8** одновременных ходов (`MAX_INFLIGHT_PER_ACCOUNT`),
с плавным pacing старта (`GEMINI_TASK_DISPATCH_PACING_MS`, по умолчанию `350` мс)
и переиспользованием одной вкладки `customize/connectors` в Proteus (HTTP/2 мультиплексирование
без N параллельных загрузок HTML). Лимит можно задать в `GEMINI_TASK_MAX_INFLIGHT` (1..64;
рабочий диапазон 8–16, при 16 возможен редкий `1095` на тяжёлом бурсте). При заполнении
всех мест аккаунта новый ход Task ждёт освобождения места до 180 секунд. После таймаута
мост возвращает 429 с сообщением `Task concurrency limit reached`. Такой запрос
ещё не отправлялся в Gemini. Привязанная сессия ждёт свой аккаунт. Ответы Pi
на вызовы инструментов проходят без нового места. Ограничения аккаунта и модели
отражаются отдельно в `cooldown_secs` и `model_cooldowns`.

Запустите Pi с Neon из шага 7. Попросите вызвать только `pi_tools` и назвать один
доступный инструмент. Завершите Pi, выполните `pi -c` из того же каталога и попросите
повторить имя без инструментов. Сверьте оба ответа и запись сессии по её ID.

```bash
jq --arg id '<ID сессии Pi>' '.[$id] | {mode, actual, effort}' \
  ~/.local/state/gemini-unified-bridge/task-sessions.json
```

`mode` отражает запрос, а `actual` и `effort` показывают ответ Google.
Например, для Neon High проверяйте `actual="Neon High"` и `effort="extended"`.
Само присутствие Neon в `/v1/models` не подтверждает доступ к нему.

---

## Безопасность и эксплуатация

- **Секреты не коммитятся**: `bridge.env`, `tunnel.token`, `dev/grant*.json`,
  `task-profiles.json`, `task-sessions.json`
  создаются только локально с правами `0600`/`0700`. В репозитории — только `.example`-шаблоны.
- Dev MCP даёт **доступ к файлам и Bash с правами пользователя службы**.
  Подключайте только собственный Gemini-аккаунт. Для `/dev/mcp` нужен токен OAuth.
  Подтвердите привязку локально командой `approve`. Для каждой новой привязки шлюз хранит хеши и сроки действия
  в отдельном файле `dev/grant-*.json`. Старый `dev/grant.json` тоже поддерживается.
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
| `accounts[].needs_reauth=true` | Проверьте вход в нужный аккаунт. Для Proteus также сверьте маршрут, процесс и состояние Dev. |
| `Gemini Task Dev is disabled or unpaired` | Старый `run_probe.py` проверяет только `dev/grant.json`. Для новых привязок используйте обычный Pi из шага 7. |
| `MCP offline. Run systemctl --user start gemini-task-probe.service` | Поднимите юнит probe. |
| `test endpoint not connected` / `Task connector disabled` | В Gemini не подключено/отключено приложение MCP — проверьте коннектор. |
| Застрял старый чат Gemini Task | Удалите соответствующую запись в `~/.local/state/gemini-unified-bridge/task-sessions.json` (или новую сессию Pi) — правила уйдут заново. |
| `invalid GEMINI_BRIDGE_PROXY URL` | Убедитесь, что прокси HTTP(S) (`http://...`), не `socks5://`. |
