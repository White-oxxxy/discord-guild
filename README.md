# Discord Guild Directory

Сервис ведёт каталог серверов и участников. Доменная модель описывает профили, членство, роли и покрытие истории. Event Store, Inbox и Outbox используют общую транзакцию CockroachDB. Приём наблюдений из Kafka и публикация в Kafka находятся в плане разработки.

## Доменная модель

[GuildMemberAggregate](src/domain/aggregates/member/base.py) ведёт один поток на пару сервера и пользователя. Вступление или первое обнаружение открывает период. При выходе период закрывается вместе с активными назначениями. Для возвращения создаётся новый идентификатор периода.

Метод `observe(event)` принимает одно событие участника. [Фабрика](src/domain/factories/member.py) готовит события по наблюдению Collector. Передавайте их в порядке создания. Одно наблюдение может включать несколько изменений ролей. Вызов `from_observation` различает неизвестный набор ролей (`None`) и подтверждённое отсутствие ролей (пустой `MemberRoles`).

```python
for event in MemberEventFactory.from_observation(member, observation, joined=True, roles=roles):
    member.observe(event)
```

[GuildHistoryCoverageAggregate](src/domain/aggregates/coverage/base.py) ведёт проверенное окно и разрывы отдельно по серверу и виду истории. Передайте в `observe(event)` готовое [событие изменения покрытия](src/domain/event/coverage.py). Свойство `gaps` даёт доступ к разрывам только для чтения. Для проверки полуоткрытого интервала используйте [HistoryCoveragePolicy](src/domain/policies/coverage.py) и вызов `HistoryCoveragePolicy.covers(coverage, start_at=start, end_at=end)`. Частичное восстановление может оставить несколько пробелов. Готовность проекции в Analytics проверяется отдельно.

[Базовый агрегат](src/domain/aggregates/base.py) наследует `TimestampEntity`. Для создания потока передайте `id` типа `EntityIdValue`. Ключ участника или покрытия устанавливается при применении первого события. Агрегат назначает `AggregateVersion` и проверяет переход через валидатор [участника](src/domain/validators/member.py) или [покрытия](src/domain/validators/coverage.py). Уточнения времени записываются отдельно от исходного события и сохраняют связь с [фактом](src/domain/entities/member.py).

Агрегаты возвращают новые события через `pull_events()`. Метод `rehydrate(events)` сортирует историю по версии и восстанавливает ключ по первому событию. Новые события потока начинаются с версии 1. При чтении допустимо начало с 0 или 1. После восстановления очередь новых событий пуста. Для проверки связей уточнений с исходными фактами в полном журнале вызовите `MemberHistoryValidator.validate_references(events)` перед `rehydrate(events)`.

### История ролей

[GuildRoleAggregate](src/domain/aggregates/role/base.py) хранит историю роли на одном сервере. Передайте [фабрике](src/domain/factories/role.py) наблюдение и `RoleDetails`. Для явного создания передайте `created=True`. Первое обновление или снимок создаёт событие обнаружения. Для удаления передайте в `observe` событие `GuildRoleDeletedDomainEvent` с идентификатором потока и наблюдением.

В `RoleDetails` нулевая позиция допустима. Пропущенные цвет и разрешения сохраняют известные значения, ноль сбрасывает их. После удаления поток закрыт. Event Store сохраняет [четыре события роли](src/domain/event/role.py). При удалении роли [RoleAssignmentCloser](src/application/command/member/role_deletion.py) закрывает активные назначения в потоках участников и отправляет обновлённые карточки в Outbox. Участники других серверов и завершённые назначения сохраняют прежнюю историю.

### История профилей

[DiscordProfileAggregate](src/domain/aggregates/profile/base.py) ведёт один поток на пользователя. Передайте [фабрике](src/domain/factories/profile.py) наблюдение и поля глобального профиля. Для серверного профиля передавайте `MemberProfile` в `MemberEventFactory.from_observation` вместе с другими данными участника.

```python
update = DiscordProfile(global_name="Алиса", avatar_hash=None)
event = DiscordProfileEventFactory.from_observation(profile, observation, update)
profile.observe(event)
```

Этот пример обновляет глобальное имя и снимает аватар. Пропущенные поля сохраняют прежние значения. До первого наблюдения поле имеет значение `UNSET`. Ник, аватар и баннер сервера действуют в пределах одного периода членства. После выхода прежние данные доступны при восстановлении соответствующей версии потока.

[Политика обновления](src/domain/policies/profile.py) учитывает время каждого поля отдельно. При отсутствии точного времени изменения используется время наблюдения. В журнале сохраняются хэши изображений. Хранение самих файлов пока не подключено.

## Конфигурация и логирование

[Загрузчик](src/infra/config_loader.py) читает TOML по явному пути, затем по переменной `CONFIG_PATH`. По умолчанию используется [config/config.toml](config/config.toml). В секции `[logging]` укажите уровень `level` и формат `format` (`json` или `console`). [Провайдер Dishka](src/bootstrap/ioc/providers/config.py) выдаёт один экземпляр настроек на контейнер приложения.

Для проверки запуска из корня репозитория выполните одну из команд.

```sh
uv run --locked python -m src.main
CONFIG_PATH=config/docker.toml uv run --locked python -m src.main
```

При настройках по умолчанию процесс печатает одну JSON-запись с `service="guild"` в stdout и завершается.

### Доставка логов через Vector

Для проверки нужны Docker Compose и [discord-infrastructure](../discord-infrastructure/README.md) рядом с Guild. Если инфраструктура находится в другом каталоге, укажите путь в `DISCORD_INFRASTRUCTURE`. Оставьте `format = "json"` для обоих вариантов запуска.

| Команда из корня Guild | Маршрут |
|---|---|
| `just run-logs` | Локальный процесс с `config/config.toml` → stdin Vector → Kafka |
| `just run-logs-docker` | [Контейнер Guild](docker_compose/app.yaml) с `config/docker.toml` → драйвер Docker Fluentd с тегом `guild` → Vector → Kafka |

Команды сами запускают необходимые сервисы. По умолчанию используется общий топик `analytics.logs.v1`, ключ записи равен `log_id`. Для смены порта Fluent укажите одинаковый `VECTOR_PORT` в локальных `.env` Guild и инфраструктуры. Путь к конфигу контейнера задаётся через `GUILD_CONFIG_FILE` относительно `docker_compose/`. Пример есть в [.env.example](.env.example).

Контейнер приложения завершается после отправки записи. Для остановки Vector выполните `just vector-down` в репозитории инфраструктуры. Там же можно остановить Kafka командой `just kafka-down`, если брокер больше никому не нужен.

## CockroachDB

Для разработки Guild использует [отдельный контейнер CockroachDB](docker_compose/cockroach.yaml). Запустите его командой `just cockroach`. После проверки готовности откройте SQL-консоль через `just sql`. Веб-интерфейс доступен по адресу [127.0.0.1:8082](http://127.0.0.1:8082).

| Где запущен Guild | Конфигурация | Адрес SQL |
|---|---|---|
| На хосте | [config/config.toml](config/config.toml) | `127.0.0.1:26258` |
| В Docker Compose | [config/docker.toml](config/docker.toml) | `cockroach:26257` |

Локальный узел использует `defaultdb` и пользователя `root` без пароля. Он работает в режиме `--insecure` и хранит данные в памяти. **При остановке через `just cockroach-down` данные удаляются.** Порты опубликованы только на локальном интерфейсе. Если меняете `COCKROACH_PORT` в `.env`, обновите и `cockroach.port` в конфигурации для хоста.

Для подключения к другой БД укажите параметры в секции `[cockroach]`. Пароль передайте через переменную окружения `COCKROACH_PASSWORD`. Docker Compose берёт её из окружения или файла `.env`. Загрузчик отклоняет поле `password` в TOML.

[Провайдер Dishka](src/bootstrap/ioc/providers/infra/database.py) создаёт движок и фабрику сессий на время жизни приложения. Каждый запрос получает свою `AsyncSession`. Для запуска проверки логирования база не требуется.

### Миграции CockroachDB

[Асинхронное окружение Alembic](src/infra/db/migrations/env.py) читает секцию `[cockroach]` из `CONFIG_PATH` и пароль из `COCKROACH_PASSWORD`. Для локальной проверки запустите `just cockroach`, затем `just migrate` и `uv run --locked alembic check`. В Docker-образе из каталога `/app` доступна команда `alembic upgrade head`.

| Команда | Действие |
|---|---|
| `just revision "add guild tables"` | Сравнить схему с `BaseModel.metadata` и создать ревизию в [versions](src/infra/db/migrations/versions/) |
| `just migrate` | Применить ревизии до `head` |
| `just downgrade` | Откатить последнюю применённую ревизию |
| `just current` | Показать текущую ревизию БД |
| `just history` | Вывести историю ревизий |
| `uv run --locked alembic check` | Проверить, есть ли расхождения схемы с моделями |

[Ревизия 0001](src/infra/db/migrations/versions/0001_initial_guild_event_store.py) создаёт две [таблицы Event Store](src/infra/db/models/event_store.py). В `aggregate_streams` пара `(aggregate_type, stream_key)` определяет поток и его текущую версию. В `domain_events` события упорядочены по версии внутри потока. Идентификатор `event_id` уникален во всей таблице. Одно наблюдение Collector может породить несколько событий, поэтому индекс `(observation_id, aggregate_id)` допускает повторы.

Откат ревизии `0001` удаляет обе таблицы вместе с данными. При добавлении моделей импортируйте их модули в [models/__init__.py](src/infra/db/models/__init__.py), чтобы Alembic увидел таблицы. Проверяйте сгенерированные `upgrade()` и `downgrade()` перед применением.

### Event Store

[StreamKeyPolicy](src/infra/db/policies/stream.py) определяет тип и ключ потока по доменному событию. [Конвертор](src/infra/db/convertors/event_store.py) кодирует ключ в виде JSON-массива строк.

| Поток | Пример `stream_key` |
|---|---|
| Глобальный профиль пользователя | `["22"]` |
| Участник сервера | `["11","22"]` |
| Роль сервера | `["11","33"]` |
| Покрытие истории членства | `["11","membership"]` |

[Провайдер Dishka](src/bootstrap/ioc/providers/infra/event_store.py) выдаёт [EventStore](src/domain/event_store/base.py) в области запроса с той же сессией, что и `TransactionalManager`. Выполняйте запись внутри `async with manager.transaction()`. Передайте в `save` новые события, ожидаемую версию потока и, для событий одного наблюдения, его `observation_id`. Метод `has_observation` ищет идентификатор в конкретном потоке.

[Адаптер](src/infra/adapters/event_store/adapter.py) загружает историю по возрастанию версии и проверяет её непрерывность с версии 1. Параметр `through_version` ограничивает чтение указанной версией включительно. Передайте результат в `rehydrate` соответствующего агрегата.

[Карта типов](src/infra/db/convertors/contracts.py) выбирает класс события по имени и версии схемы. У событий вступления и первого обнаружения участника идентификатор периода восстанавливается из `event_id`. В частичном обновлении профиля пропущенное поле сохраняет прежнее значение, а `null` явно удаляет его.

### Активные назначения ролей

[Ревизия 0003](src/infra/db/migrations/versions/0003_active_member_roles.py) создаёт таблицу `active_member_roles` и заполняет её по последнему событию назначения каждой роли в потоке участника. Перед запуском новой версии примените `just migrate`. Откат до `0002` удаляет только эту таблицу. Журнал событий остаётся в Event Store.

[Проекция](src/infra/projections/member_role.py) обновляется в транзакции записи событий участника. [Ридер](src/infra/readers/member_role.py) выбирает потоки по паре `guild_id` и `role_id`. Обработчик загружает историю каждого найденного участника, привязывает закрытие к его текущему периоду членства и сохраняет исходное наблюдение удаления. Для неизвестной роли допускается назначение до первого снимка каталога. Попытка заново назначить уже удалённую роль получает статус `FAILED` в Inbox.

Удаление роли, закрытие назначений, запись карточек в Outbox и завершение Inbox выполняются в одной транзакции. При конфликте позиции обработчик отклоняет наблюдение целиком. Сбой записи откатывает транзакцию и оставляет сообщение для повтора. Миграция восстанавливает состояние из потоков участников. Если удаление роли записано до подключения обработчика, его необходимо отдельно сверить с открытыми назначениями.

### Inbox и Outbox

[Ревизия 0002](src/infra/db/migrations/versions/0002_add_inbox_and_outbox.py) создаёт таблицы очередей. В Inbox пара `(subscription, event_id)` уникальна, поэтому разные подписки могут обработать одно событие независимо. В Outbox уникален `event_id`. Откат до `0001` удаляет обе очереди вместе с данными и сохраняет Event Store.

[Провайдер Dishka](src/bootstrap/ioc/providers/infra/inbox_outbox.py) передаёт обоим адаптерам сессию текущего запроса. [Карта типов](src/infra/adapters/inbox_outbox/convertors/contracts.py) разделяет входящие наблюдения Collector и исходящие события Guild Directory. Для записи в Outbox передайте готовое интеграционное событие. При чтении класс выбирается по источнику, типу и версии события.

[InboxProcessor](src/infra/adapters/inbox_outbox/processors/inbox.py) выбирает одно сообщение и вызывает переданный обработчик во вложенной транзакции. При успехе сохраняются изменения обработчика и статус `PROCESSED`. При `InboxMessageRejectedException` изменения обработчика откатываются, а сообщение получает статус `FAILED`. При другой ошибке вся транзакция откатывается, и сообщение снова доступно для обработки.

Выборка с `FOR UPDATE SKIP LOCKED` пропускает заблокированные строки. Пустой результат означает, что сейчас нет доступных сообщений. Продолжайте опрос в новой транзакции. Для последовательной обработки событий одного агрегата используйте `get_next_pending`. Пакетные методы `to_processed` и `to_publish` порядок внутри агрегата не гарантируют.

### Обработка наблюдений

Получите `InboxProcessor` из области запроса Dishka и вызовите `await processor.process_next()`. Для подписки `COMMAND` [обработчик каталога](src/infra/adapters/observations/directory.py) направляет `guild.member.observed` в [MemberObservedHandler](src/infra/adapters/observations/member.py), `guild.role.observed` в [RoleObservedHandler](src/infra/adapters/observations/role.py), а `collection.coverage.changed` в [CoverageChangedHandler](src/infra/adapters/observations/coverage.py). Приём из Kafka и фоновый запуск процессора пока в плане.

### Наблюдение роли

[Фабрика](src/infra/adapters/observations/role_factory.py) проверяет метаданные Collector и через Adaptix собирает [ObserveGuildRoleCommand](src/application/command/role/observe_guild_role/command.py). [Валидатор команды](src/application/command/role/validator.py) проверяет действие, источник и наличие данных перед загрузкой потока.

| Действие | Источник | Поля роли | `sync_id` |
|---|---|---|---|
| `create`, `update` | `gateway` | Название и позиция, включая ноль | Отсутствует |
| `delete` | `gateway` | Только идентификатор | Отсутствует |
| `snapshot` | `reconciliation` | Название и позиция, включая ноль | Обязателен |

[Обработчик команды](src/application/command/role/observe_guild_role/handler.py) проверяет `observation_id` в потоке роли и применяет новое наблюдение. Если снимок совпал с текущим состоянием, версия роли сохраняется. Позиция наблюдения и `sync_id` остаются в сообщении Inbox со статусом `PROCESSED`. Подсчёт непрерывной позиции сервера и публикация изменений роли в Outbox запланированы отдельно.

[Интеграционные тесты](tests/integration/infra/inbox_outbox/test_role.py) проверяют повторную доставку, отклонение конфликтов и повторную обработку после отката транзакции.

### Наблюдение участника

[Фабрика](src/infra/adapters/observations/member_factory.py) проверяет метаданные Collector и преобразует сообщение в [ObserveGuildMemberCommand](src/application/command/member/observe_guild_member/command.py). Команда хранит данные. Перед загрузкой истории обработчик вызывает [валидатор](src/application/command/member/validator.py). Для Gateway поддерживаются `add`, `update` и `remove`. Снимок `snapshot` относится к сверке и требует `sync_id`.

[Обработчик команды](src/application/command/member/observe_guild_member/handler.py) сохраняет членство, роли и серверную карточку по паре `(guild_id, user_id)`. Глобальный профиль записывается по `user_id` при наличии блока `discord_profile`. Пропущенные поля сохраняют прежние значения. Пустая обёртка имени или хэша очищает поле. Отсутствие `roles` сохраняет известный набор, а пустой список снимает все роли.

[Фабрика снимков](src/application/command/member/snapshots.py) фиксирует текущее состояние профиля или участника. Обработчик передаёт снимок или событие выхода в [EventBus.publish(event)](src/application/ports/event_bus.py). [Конвертор](src/infra/adapters/inbox_outbox/convertors/outbox/events.py) формирует интеграционное событие для записи в Outbox в той же транзакции.

При выходе сохраняется время наблюдения и закрывается текущий период. Конфликтующий выход получает статус `FAILED` в Inbox. Повторное вступление открывает новый период. [Интеграционные тесты](tests/integration/infra/inbox_outbox/test_member.py) проверяют восстановление обоих потоков, повторную доставку и откат при сбое.

### Контрольные точки Collector

[ObserveCoverageCommandHandler](src/application/command/coverage/observe_coverage/handler.py) записывает изменения покрытия по паре `(guild_id, activity_family)`. Для дедупликации используется входящий `event_id`. В `checkpoint.collector_version` сохраняется версия покрытия Collector. Версии начинаются с единицы и идут без разрывов. Новый номер версии сохраняется даже при неизменной позиции наблюдений. Пропущенная версия или откат позиции приводят к `FAILED` в Inbox. Поток остаётся на последней принятой версии. Для восстановления нужны недостающие сообщения и повторная обработка отклонённых версий по порядку.

Для положительной позиции Collector передайте в `HistoryCoveragePolicy.covers` параметр `applied_position` с последней непрерывно применённой позицией наблюдений сервера. Без неё результат будет `False`. Подсчёт этой позиции по всем видам наблюдений ещё предстоит подключить. Подтверждение полноты журнала Guild требует собственного счётчика ревизий.

## Разработка

Нужны uv, CPython 3.15.1 и just. Модульные тесты работают без Docker. Интеграционные тесты запускают временный узел через Testcontainers. Чтобы использовать готовую тестовую БД, задайте `TEST_COCKROACH_URL` со схемой `cockroachdb+asyncpg://`.

[Тесты миграций](tests/integration/infra/db/test_alembic.py) создают и удаляют отдельные временные базы. Пользователю тестового кластера нужны соответствующие права. Тестовая ревизия генерируется во временном каталоге.

```sh
uv python install 3.15.1
uv sync --locked --managed-python --python 3.15.1
just unit
just integration
just test
```
