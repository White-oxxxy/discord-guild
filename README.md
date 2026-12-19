# Discord Guild Directory

Сервис ведёт каталог серверов и участников. Сейчас реализована доменная модель профилей, членства, ролей и покрытия истории. Подключение Discord, хранение событий и публикация в Kafka находятся в плане разработки.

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

Пока прикладных таблиц и ревизий нет, `just history` и `just current` выводят пустой список. При добавлении моделей импортируйте их модули в [models/__init__.py](src/infra/db/models/__init__.py), чтобы Alembic увидел таблицы. Проверяйте сгенерированные `upgrade()` и `downgrade()` перед применением.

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
