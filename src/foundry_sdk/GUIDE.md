# Foundry SDK · памятка для интеграции

Клиент для Python 3.12+. Установите в сервис колесо `foundry_sdk` из того же выпуска, что и Gateway. При использовании uv сохраните колесо в проекте и выполните `uv add ./vendor/foundry_sdk-0.7.0-py3-none-any.whl`. В проекте uv добавляйте `uv run` перед командами Python.

## Справка без сервера

- `python -m foundry_sdk list` — классы и методы.
- `python -m foundry_sdk list_accounts` — точная сигнатура и описание метода.
- `python -m foundry_sdk ChannelPostSpec` — поля модели, значения по умолчанию и методы.
- `python -m foundry_sdk AccountStatus` — допустимые значения перечисления.
- `python -m foundry_sdk api` — [полный справочник](API.md).
- `python -m foundry_sdk guide` — эта памятка.

Импортируйте публичные типы из `foundry_sdk`. Для долгоживущего сервиса создавайте клиент при старте и закрывайте при остановке через `await client.close()`. Для короткой задачи используйте `async with`. URL — корень Gateway без суффикса `/v1`. В `token` передавайте только значение секрета. SDK добавляет Bearer. Переменные окружения читает код приложения.

## Проверить подключение и прочитать аккаунты

Этот пример только читает данные. Он не выводит номера телефонов, сессии и токены. `health_ping()` проверяет доступность процесса. Запрос списка аккаунтов проверяет и авторизацию. Для готовности сервера есть отдельный HTTP-маршрут `GET /ready` с токеном, который может вернуть 503.

```python
import asyncio
import os
from foundry_sdk import AccountStatus, FoundryClient

async def main():
    async with FoundryClient.from_env(project="demo",timeout=15.0) as client:
        await client.ready()
        print((await client.health_ping())["status"])
        total = 0
        async for account in client.accounts.iter(status=AccountStatus.ACTIVE):
            total += 1
        print(total)

if __name__ == "__main__":
    asyncio.run(main())
```

- `list_accounts` возвращает список словарей. Ключи включают `id`, `user_id`, `status`, `spam_status`, `batch_id`, `project`, `proxy_id`, `tags` и `guard_state`. Фильтры статуса принимают перечисления, в ответе статусы представлены строками. Размер страницы от 1 до 500.
- `client.account(row["id"])` синхронно создаёт объект RemoteAccountClient. Само создание не проверяет наличие записи. `await client.get_account(row["id"])` читает запись в Foundry. `await account.get_me()` обращается к Telegram через Gateway. Для выбора подходящего аккаунта есть `await client.pick_account()`. Выбор не гарантирует длительную эксклюзивную аренду.
- Целое число SDK преобразует в локальный ID. Строка из цифр может совпасть с телефоном. Для однозначного выбора передавайте явный идентификатор, например `client.account("id:42")`. Поддерживаются `id:42`, `user_id:123`, `phone:+...`, `username:...` или `key:...`. Параметр `peer` методов сообщений относится к собеседнику в Telegram.
- `client.with_project("demo")` создаёт представление с тем же пулом HTTP. Закрывайте исходный клиент после всех его представлений. Опущенный аргумент проекта наследует фильтр. `include_shared=True` добавляет общие записи в поддерживающих этот флаг выборках. `unscoped()` и `all_projects=True` снимают фильтр.
- **Токен предоставляет полный административный доступ.** Заголовок проекта ограничивает адресацию аккаунтов, заданий, flows и receipts. Для независимых границ доступа разделяйте серверы и наборы аккаунтов. Для независимых границ доступа разделяйте серверы и наборы аккаунтов. Используйте закрытую сеть и HTTPS.

## События без отправки сообщений

Пример создаёт одно событие приложения в проекте demo. Запускайте на тестовом Gateway. Поток открывается после публикации и получает событие из истории. `subscribe` использует WebSocket, `subscribe_sse` — HTTP. Для тестового ASGI-транспорта `subscribe` выбирает SSE.

```python
import asyncio
import os
from contextlib import aclosing
from foundry_sdk import FoundryClient

async def main():
    async with FoundryClient(
        os.environ["FOUNDRY_URL"], token=os.environ["FOUNDRY_API_TOKEN"], project="demo"
    ) as client:
        event = await client.emit_event("custom.example", data={"ok": True})
        for subscribe in (client.subscribe, client.subscribe_sse):
            async with asyncio.timeout(10), aclosing(
                subscribe("custom.example", since_id=event.id - 1)
            ) as stream:
                received = await anext(stream)
                assert received.id == event.id
                print(received.type)

if __name__ == "__main__":
    asyncio.run(main())
```

Для постоянного потребителя сохраняйте ID после успешной обработки. При переподключении передайте его как `since_id`. Обрабатывайте дубликаты. История ограничена и хранится в памяти процесса. При `stream.resync_required` перечитайте актуальные данные, затем продолжите с `event.data["resume_after_snapshot"]`. Не сравнивайте курсоры разных запусков Gateway. При вызове `event_history` передавайте кортеж, например `patterns=("custom.*",)`.

Подписка на шину событий и сбор обновлений Telegram — отдельные операции. Сначала проверьте `await client.list_listening()`. Включайте `start_listening` только по задаче. Остановка общего слушателя влияет на другие сервисы.

## Сценарии для Telegram-ботов

Используйте обычный аккаунт, уже подключённый к Gateway. Для SDK достаточно токена Foundry. Обновите SDK и Gateway до 0.7.0 вместе.

| Когда использовать | Метод |
|---|---|
| Посмотреть историю без отправки команд | `await account.inspect_bot("my_bot")` |
| Посмотреть последнее входящее меню | `await account.explore_bot("my_bot")` |
| Вести диалог с произвольным Python-кодом | `async with account.conversation("my_bot", auto_start=False) as bot` |
| Пройти короткий сценарий в текущем процессе | `await account.run_flow("my_bot", flow)` |
| Пережить закрытие SDK и перезапуск Gateway | `await account.start_flow("my_bot", flow, run_id=run_id)` |
| Передать запуск планировщику | `await account.schedule_flow("my_bot", flow, run_at, run_id=run_id)` |

### Долгий сценарий в Gateway

Пример при обычном запуске только проверяет сценарий локально. Функция `submit` инициирует реальные действия при вызове с подключённым клиентом. Сначала сверьте имя бота, аккаунт и кнопки. Сохраните уникальный `run_id` в своём сервисе до запроса.

```python
import asyncio
from foundry_sdk import (
    BotFlow, Branch, ClickButton, Start, Stop, WaitButton, WaitMessage,
)

flow = BotFlow([
    Start(),
    WaitMessage(text_regex=r"^(choose|finished)$", timeout=15),
    Branch(text="choose", then=[
        WaitButton(label="Open", button_type="callback", timeout=10),
        ClickButton(label="Open", button_type="callback"),
        WaitMessage(text="finished", timeout=30),
    ], otherwise=[Stop()]),
])

async def submit(client, account_id, bot, run_id):
    account = client.account(account_id)
    run = await account.start_flow(bot, flow, run_id=run_id)
    try:
        return await client.wait_for_flow(run["id"], timeout=60)
    except TimeoutError:
        return await client.get_flow(run["id"])

async def main():
    assert flow.to_dict()["steps"][0] == {"type": "start"}

if __name__ == "__main__":
    asyncio.run(main())
```

- `run_id` содержит 8–64 буквы ASCII, цифры, дефисы или подчёркивания. Подойдёт `uuid.uuid4().hex`. При потере ответа запросите `await client.get_flow(run_id)`. Повтор с тем же ID, аккаунтом, ботом и сценарием возвращает существующий запуск. Другие параметры приводят к HTTP 409.
- `pending` означает готовность выполнить следующий шаг, `waiting` — ожидание ответа, паузу или отсрочку после FloodWait, `running` — выполнение действия в Telegram. `current_step` показывает число пройденных шагов, `step_type` — текущий шаг. `deadline` и `retry_at` указаны в секундах Unix. Gateway восстанавливает ожидания с исходным сроком и проверяет историю сообщений, включая правки меню. При разрыве более 1000 сообщений восстановление может завершиться ошибкой.
- Конечные состояния — `done`, `failed`, `cancelled`, `unconfirmed`. Всегда проверяйте `status` результата. Если действие прервано и его исход неизвестен, Gateway ставит `unconfirmed`. Сверьте историю с ботом перед дальнейшими операциями. Автоматический повтор возможен при явном FloodWait, до трёх попыток на шаг.
- Таймаут `wait_for_flow` завершает ожидание в SDK. Для остановки вызовите `await client.cancel_bot_flow(run_id)` и проверьте возвращённый `status`. Выполненные действия сохраняются. Избегайте других действий в том же диалоге во время сценария. Одновременно в Gateway с одной парой аккаунт–бот работает один сценарий.
- `await client.list_bot_flows(status="waiting")` показывает ожидающие запуски. `await client.flow_events(run_id)` возвращает сохранённую историю переходов. Для оперативных уведомлений подписывайтесь на `bot_flow.*`. Состояние и переходы скрывают содержимое сообщений, параметры и данные кнопок. Для успешного запуска в `result` есть `message_id` и `click_kind`. Не используйте персональные данные в ID и названиях проектов.
- Для отложенного старта передайте `run_at` с часовым поясом. Планировщик должен быть включён. До запуска используйте `client.get_job(job["id"])` и `client.cancel_job(job["id"])` с `await`. Статус задания `done` подтверждает передачу сценария. Дальнейший ход отслеживайте по `run_id`.
- Для HTTP отправьте POST на `/v1/bot-flows` с полями `account`, `bot`, `flow` (результат `flow.to_dict()`) и `run_id`. GET на тот же путь возвращает список. Для одного запуска используйте GET `/v1/bot-flows/{run_id}`, GET `/v1/bot-flows/{run_id}/events` и POST `/v1/bot-flows/{run_id}/cancel`.

### Шаги и выбор кнопок

В `BotFlow` команда `/start` отправляется только при явном первом шаге `Start()`. Параметр deep link передаётся как `Start(payload="demo")`. В интерактивном `conversation` по умолчанию `auto_start=False`. Вызовите `await bot.start()` явно, если требуется /start. Диалог сам подключает слушатель и освобождает свою подписку при выходе.

`WaitMessage` ждёт новый ответ или правку отслеживаемого сообщения. `WaitButton` также проверяет уже полученное меню. `ClickButton` работает с последним полученным сообщением. Выберите один селектор — `label`, `label_regex`, `index`, пару `row` и `col` с нуля, `data` (байты или строка UTF-8) либо `data_b64`. Дополнительно можно указать `button_type` со значением `callback`, `reply` или `url`. Дубликаты вызывают `AmbiguousButton`. Перед нажатием Gateway повторно сверяет отправителя, текст и клавиатуру. Если меню изменилось, получите его заново.

Используйте `SendText` для ответа, `AssertMessage` для проверки, `Branch` для выбора ветки, `Repeat(2, [Sleep(1), SendText("status")])` для ограниченного повтора и `Stop()` для досрочного завершения. Проверяются все ветки до запуска. Лимиты — 100 шагов с учётом разворачивания повторов и обеих веток, 8 уровней вложенности, до суток на отдельное ожидание или паузу. По умолчанию ожидание в Gateway длится 30 секунд. Регулярные выражения используют движок Pydantic без обратных ссылок и опережающих проверок. Произвольные Python-предикаты доступны локально через `bot.wait_for_message(predicate=...)`.

### Неизвестное меню

Сначала изучите `snapshot = await account.inspect_bot("my_bot")`, затем `snapshot.messages` и `snapshot.buttons`. Вызов `explore_bot` без политики читает историю без `/start` и нажатий. Активный обход начинается с `/start` и может повторить команду и переходы для другой ветки. Задайте список разрешённых кнопок и тип действия, например `ExplorationPolicy(allowed_labels=("Помощь",), allow_callback=True, max_depth=2, max_nodes=5, max_actions=6)`. При заданном `allowed_data=(b"help",)` для callback также должны совпасть данные. Для reply-кнопок требуется `allow_reply=True` и список подписей. URL при `allow_urls=True` можно получить без открытия сайта. Запросы контакта, геопозиции и другие специальные кнопки пропускаются.

Результат содержит `nodes`, `edges` и `actions`. Бюджет действий учитывает команды запуска и повторение маршрутов. При изменении пути или неполучении подтверждения обход прекращается. Проверяйте `edge.confirmed` и `edge.outcome`. Содержимое графа и история Telegram могут включать личные данные.

## Проверить отправку без сети

Пример использует HTTPX MockTransport. Он проверяет путь и тело запроса к Gateway. Реальных сообщений и публикаций нет. В рабочей интеграции выполняйте запись только при наличии соответствующего поручения.

```python
import asyncio
import json
import httpx
from foundry_sdk import ChannelPostSpec, FoundryClient

async def main():
    def handle(request):
        body = json.loads(request.content)
        assert request.method == "POST"
        if request.url.path == "/v1/accounts/id:42/ops/send_message":
            assert body["peer"] == "me" and body["message"] == "demo"
        else:
            assert request.url.path == "/v1/accounts/id:42/channels/demo/posts"
            assert body["operation_id"] == "example_001"
        return httpx.Response(200, json={"mock": True})

    async with FoundryClient(transport=httpx.MockTransport(handle)) as client:
        account = client.account(42)
        message = await account.send_message("me", "demo")
        post = await account.publish_post(
            "demo", ChannelPostSpec(text="demo", operation_id="example_001")
        )
        assert message["mock"] and post["mock"]

if __name__ == "__main__":
    asyncio.run(main())
```

`FlowHandle` можно восстановить через `client.flows.handle(run_id)` после перезапуска процесса. Для нового API используйте `bot = client.account(42).bot("SpamBot")`, затем `run = await bot.start_flow(flow)` и `result = await run.wait()`.

## Выбор метода и обработка ошибок

| Задача | Контракт |
|---|---|
| Отправить сообщение | `send_message(peer, message)`. Для правки используйте `edit_message(peer, message_id, text)`. |
| Отправить файл | `send_file` принимает локальный путь или байты. `download_media` возвращает тройку из байтов, имени и MIME-типа. Выбирайте безопасный каталог назначения. |
| Опубликовать пост | `publish_post(channel, ChannelPostSpec(...))`. Передавайте `operation_id` внутри модели. Дата публикации должна включать часовой пояс. Для отложенного поста закрепление выполняется после публикации. |
| Передать медиа | Суммарный лимит вложений одного запроса Uploads составляет 64 МиБ. Альбом содержит 1–10 элементов. HTML — режим по умолчанию для постов. При явной разметке используйте позиции UTF-16. |
| Настроить профиль | `await client.setup_profile(identifier, ProfileSpec(...))`. Вложения читаются на стороне клиента. |
| Запланировать работу | `schedule_job` создаёт серверную задачу. Запрашивайте статус через `get_job`. Внешнее представление скрывает payload, result и last_error. |
| Вызвать TL | Для `await account(request)`, `get_input_entity`, `upload_file` и нативных сущностей требуется совместимое колесо Legithon из комплекта. Для стандартного SDK используйте JSON-словари сущностей. |

1. Проверяйте параметры до запроса. Для неверных данных возможны ValueError и MediaConversionError. При 401 проверьте токен, при 422 — поля запроса, при 413 — размер вложений.
2. Без Legithon ловите `RemoteRPCError` раньше `GatewayError`. Доступны `error_type`, `code`, `seconds` и `attributes`. С Legithon известные ошибки могут приходить как нативные RPCError. Для HTTP возможны также `httpx.TransportError`, для WebSocket — исключения websockets. Не пишите в логи тела ответов с персональными данными.
3. Таймаут не сообщает, произошло ли изменение. Для отправки и правки сообщения можно передать стабильный `operation_id`. При `OutcomeUnknown` сначала прочитайте квитанцию. Для создания канала, обсуждения, публикации или кампании сохраняйте стабильный operation_id из 8–64 букв ASCII, цифр, символов подчёркивания или дефиса до отправки. Повтор той же операции должен сохранить ID и параметры. При partial или unconfirmed проверьте фактический результат.
4. Ограничивайте время ожидания и число повторов. Для кампаний можно запросить `background=True` и читать `get_join_campaign(operation_id)`. Отмена операции не откатывает уже выполненные действия.


## Ресурсы и диагностика

Используйте client.accounts, client.batches, client.projects, client.jobs, client.flows, client.proxies, client.operations и client.events. Метод iter() постранично читает аккаунты, задания, сценарии и прокси. Представление with_project ограничивает прямую адресацию аккаунтов. Для административного доступа к другим проектам создайте unscoped().

Перед импортом вызовите await client.accounts.preview(source). Передавайте путь как pathlib.Path. Импорт через await client.accounts.import_sessions(source, duplicates="skip") пропускает повторы. Политика update обновляет их, error отменяет всю транзакцию. Для прогресса используйте async for item in client.accounts.import_many(sources). Прерывание обхода оставляет уже импортированные элементы. Проверка client.accounts.health(id) по умолчанию не отправляет команд.

Для send_message, click_button и других стандартных записей передавайте заранее сохранённый operation_id. Если возникла OutcomeUnknown, запросите await client.operations.get(exc.operation_id). Статус unconfirmed требует сверки. Ошибки Gateway содержат code, status, request_id, retry_after и details. При FloodWait соблюдайте retry_after. client.events.watch() переподключается после сетевых ошибок. При resync_required перечитайте актуальное состояние перед переходом к следующему событию.
