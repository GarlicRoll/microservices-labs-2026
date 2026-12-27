# Каталог микросервисов

## Принятый стек и размещение данных

Бизнес API реализуются на **Java 21 / Spring Boot 3**, REST/JSON; чат использует WebSocket. Контейнеры запускаются в Yandex Managed Service for Kubernetes, входной трафик принимает **Kong Gateway OSS** для маршрутизации и ограничения запросов, события передаются через **Apache Kafka** с transactional outbox в PostgreSQL. Для локальной проверки JWT в каждом сервисе используется Spring Security Resource Server и OIDC/JWKS **Keycloak** (realm `webinar-platform`); быстрый вход **Quick Login** — через **Яндекс ID** (аккаунт Яндекса). Браузер подключается к Keycloak по Authorization Code + PKCE; Keycloak через серверный OAuth 2.0 адаптер Яндекс ID обменивает код на токен и получает профиль пользователя. Keycloak связывает внешний идентификатор Яндекса с локальным `userId`, хранит роли и выпускает JWT платформы. Токен Яндекса не используется для вызова бизнес API, пароль Яндекса в платформе не хранится. Сервис не запрашивает Keycloak на каждом чтении или подключении к эфиру. Valkey используется только как сбрасываемый кеш/межузловой pub/sub, не как источник истины. TLS завершается на ingress/gateway и применяется на внутренних соединениях.

### Размещение в Yandex Cloud

| Подсистема | Конкретный сервис и размещение |
|---|---|
| Приложения и Keycloak | Yandex Managed Service for Kubernetes; Kong остаётся входным шлюзом для REST и WebSocket |
| Реляционные БД | Yandex Managed Service for PostgreSQL, отдельные БД и технические пользователи по таблице ниже |
| События | Yandex Managed Service for Apache Kafka |
| Поиск | Yandex Managed Service for OpenSearch |
| Аналитика | Yandex Managed Service for ClickHouse |
| Межузловая рассылка и кеш | Yandex Managed Service for Valkey, Redis-совместимый протокол |
| Секреты | Yandex Lockbox; доступ приложений через сервисные аккаунты Yandex Cloud IAM |
| Email | Yandex Cloud Postbox; события доставки поступают в Yandex Data Streams, Notification читает поток и сохраняет контрольную точку |
| Видеоархив | Ceph RGW на выделенных серверах Yandex BareMetal, 1024 ТБ физической ёмкости, erasure coding 8+4 |
| Доставка видео | Yandex Cloud CDN; временные подписанные ссылки с secure token, ограниченные путём и временем |

Для видеоархива выбран Ceph на BareMetal, чтобы непосредственно управлять физической ёмкостью и избыточностью. Yandex Object Storage — S3-совместимая альтернатива с учётом логического объёма объектов; переход на него требует отдельного бюджета хранения.

Документация: [Яндекс ID / OAuth 2.0](https://yandex.ru/dev/id/doc/ru/), [Postbox](https://yandex.cloud/ru/services/postbox), [события Postbox в Data Streams](https://yandex.cloud/ru/docs/postbox/concepts/notification), [защищённые ссылки Cloud CDN](https://yandex.cloud/ru/docs/cdn/concepts/secure-tokens), [управляемые сервисы Yandex Cloud](https://yandex.cloud/ru/services).

### Владение данными

| Владелец | Где хранятся исходные данные | Что именно хранится |
|---|---|---|
| Webinar Management | PostgreSQL, отдельная БД `webinar_db` | `webinars`, `speakers`, `webinar_speakers`, `outbox` |
| Registration | PostgreSQL, отдельная БД `registration_db` | `registrations`, `webinar_projection`, `outbox` |
| Broadcast | PostgreSQL, отдельная БД `broadcast_db` | `broadcasts`, `webinar_projection`, `outbox`; ключи медиатокенов — в Yandex Lockbox / Kubernetes Secret |
| Recording | PostgreSQL, отдельная БД `recording_db`; S3-совместимый **Ceph RGW**, бакеты `recording-source` и `recording-published` | `recordings`, `processing_jobs`, `deletion_jobs`, `outbox`; исходники во временном бакете, финальный MP4 и обложка в опубликованном бакете |
| Chat | PostgreSQL, отдельная БД `chat_db`; Valkey для pub/sub | `chat_rooms`, `chat_messages`, `chat_message_edits`, `chat_events`, `outbox`; Valkey не хранит историю |
| Analytics | ClickHouse, отдельная БД `analytics_db`; PostgreSQL, БД `analytics_control_db` | `event_dedup`, `webinar_metrics`, `recording_metrics`, `raw_events`; `webinar_projection` и `recording_projection` в PostgreSQL для проверки владельца отчёта |
| Notification | PostgreSQL, отдельная БД `notification_db` | `notifications`, `notification_preferences`, `delivery_attempts`, `delivery_checkpoints`, `contact_projection`, `registration_projection`, `webinar_projection`, `outbox` |
| Recording Search | OpenSearch, отдельный индекс `recordings_v1`; PostgreSQL, БД `search_control_db` | Производные поисковые документы; `consumer_checkpoints` и `reindex_jobs` в PostgreSQL |
| Identity / Quick Login | Keycloak, отдельная PostgreSQL БД `keycloak_db`; ключи подписи — Keycloak / Yandex Lockbox | Аккаунты платформы, связь с Яндекс ID, роли, SSO-сессии, контакты и `contact_outbox`. Только Keycloak и его Event Listener SPI изменяют эти данные |

Каждая PostgreSQL БД имеет отдельного технического пользователя; чужой сервис не читает её таблицы. БД разнесены логически, а для критичных сервисов — по независимым отказоустойчивым кластерам; конкретное число узлов определяется нагрузочным тестом. Kafka хранит события с ограниченным retention и не заменяет БД владельца. Ceph RGW — объектное хранилище только медиа, его 1024 ТБ физической ёмкости не включают PostgreSQL, OpenSearch и ClickHouse. CDN кеширует фрагменты и не является постоянным хранилищем. Исторические карточки Recording остаются в `recording_db` после удаления MP4. Производный индекс OpenSearch хранит лишь активные опубликованные записи.

Имена, типы и состав ключей приведены в разделе [индексы и ключи хранения](#индексы-и-ключи-хранения).

Ниже **API** перечисляет публичные маршруты через Gateway, если не указан префикс `/internal`. Полный перечень операций, правил авторизации и поведения ошибок приведён в [матрице API](#полный-контракт-api).

## 1. Webinar Management

**Service:** Webinar Management.

**Responsibility:** создание и публикация вебинаров, расписание, отмена, профили спикеров и назначения спикеров. Инварианты времени и назначений проверяются внутри этого контекста. Управление спикерами не вызывает Broadcast или Search синхронно.

**Owned Data:** Webinar, Speaker, WebinarSpeaker, версии агрегатов и outbox в PostgreSQL `webinar_db` (`webinars`, `speakers`, `webinar_speakers`, `outbox`). Для потребителей публикуется снимок названия, расписания и спикеров. Проекции у потребителей не дают права редактировать оригинал.

**API (основные операции):** `POST /webinars`, `GET /webinars/{id}`, `PATCH /webinars/{id}`, `POST /webinars/{id}/publish`, `POST /webinars/{id}/cancel`, `POST /speakers`, `GET /speakers/{id}`, `PATCH /speakers/{id}`, `PUT /webinars/{id}/speakers/{speakerId}`. Изменения требуют роли организатора; публичный вход в эфир требует только аккаунта.

**Dependencies:** ключи Identity для проверки токена и роли, собственная БД; доставка событий через брокер с outbox. Доступность потребителей не является условием коммита изменения. При остановке брокера события остаются в outbox, пока хватает его ёмкости.

**Communication:** HTTP; публикация WebinarPublished, WebinarUpdated, WebinarCancelled, SpeakerUpdated. События вебинара содержат неизменяемый `ownerId`. Потребители: Registration, Broadcast, Recording, Chat, Notification; Analytics получает события вебинаров.

**Scalability:** несколько stateless API-экземпляров за балансировкой; кеш чтения с инвалидированием/TTL, реплики чтения для допустимо устаревающих данных. Решения об изменениях принимает primary; версия агрегата предотвращает потерю конкурентных изменений. Для отказоустойчивости — резервирование БД и разнесение экземпляров по доменам отказа.

## 2. Registration

**Service:** Registration.

**Responsibility:** добровольное сохранение интереса к вебинару и отмена. Регистрация используется для учёта интереса и напоминаний, не является билетом, не ограничивает места и не проверяется при входе в эфир.

**Owned Data:** Registration(userId, webinarId, status), уникальность пары userId/webinarId, собственный outbox в PostgreSQL `registration_db` (`registrations`, `outbox`). Локальная `webinar_projection` содержит статус, название и ownerId опубликованного/отменённого вебинара.

**API (основные операции):** `PUT /webinars/{id}/registration`, `DELETE /webinars/{id}/registration`, `GET /me/registrations`; userId берётся из проверенного токена. Повтор PUT не создаёт вторую регистрацию.

**Dependencies:** ключи Identity, собственная БД и проекция Webinar Management. Пока событие нового вебинара не пришло, запись интереса может быть временно недоступна; это не мешает подключению к эфиру. Не выполняет синхронную проверку у Webinar Management на каждый запрос.

**Communication:** HTTP, подписка на WebinarPublished/Updated/Cancelled; публикация RegistrationCreated/Cancelled для Notification и Analytics.

**Scalability:** горизонтальные API-экземпляры; уникальный индекс `uq_registrations_user_webinar(user_id, webinar_id)` и индексы списков по пользователю/вебинару; разбиение данных при подтверждённой необходимости. Ограничение пары обеспечивается БД, а не проверкой в памяти экземпляра. Сбой этого сервиса не блокирует Broadcast.

## 3. Broadcast

**Service:** Broadcast.

**Responsibility:** управление эфирной сессией и выдача короткоживущего разрешения на просмотр. Принимает команды старта/остановки организатора, хранит состояние и координирует медиаподсистему. Видеопакеты через этот API не передаются.

**Owned Data:** Broadcast, состояние, привязка к webinarId, mediaSessionId и origin, правила токенов медиадоступа, outbox в PostgreSQL `broadcast_db` (`broadcasts`, `webinar_projection`, `outbox`). Секрет secure token CDN — в Yandex Lockbox / Kubernetes Secret, не в БД. Локальная проекция расписания и отмен Webinar Management.

**API (основные операции):** `POST /webinars/{id}/broadcasts`, `POST /broadcasts/{id}/start`, `POST /broadcasts/{id}/stop`, `GET /broadcasts/{id}`, `POST /broadcasts/{id}/join`. Join требует действующего аккаунта и доступного эфира, без Registration; возвращает playbackUrl и ограниченный по времени mediaToken.

**Dependencies:** ключи Identity; собственная БД; локальная проекция вебинара; управляющий API медиаподсистемы для start/stop. Join использует сохранённые параметры текущего эфира, без запроса к Search, Registration или Webinar Management. Сбой медиаподсистемы всё равно может остановить видео: изоляция не отменяет эту прямую зависимость.

**Communication:** HTTP; события WebinarPublished/Updated/Cancelled входят; BroadcastStarted/Ended выходят в Recording, Chat и Analytics. Команды медиаподсистеме идемпотентны по broadcastId; неопределённый исход команды разрешается сверкой состояния.

**Scalability:** независимо масштабируются API и медиадоставка. Состояние эфирных сессий вынесено из API-экземпляров, переходы сериализуются по broadcastId с контролем версии. Медиасессии распределяются по узлам; авария узла требует восстановления/переподключения, а не обещания бесшовного продолжения.

## 4. Recording

**Service:** Recording.

**Responsibility:** получение результата записи эфира, обработка и публикация одной версии 720p/30 fps, чтение карточек записей, удаление видео через 30 суток с момента публикации. Состояния: pending → processing → published → expired; при ошибке обработки — failed. Публикация выполняется только после проверки доступности финального объекта. Workers меняют состояние и outbox одной транзакцией; relay-экземпляры Recording и Workers разбирают один outbox с блокировкой строк, без независимых журналов публикации. Исторические метаданные остаются после удаления видео.

**Owned Data:** Recording, метаданные, версии, publishedAt, expiresAt, задания обработки/удаления, outbox в PostgreSQL `recording_db` (`recordings`, `processing_jobs`, `deletion_jobs`, `outbox`). Исходники лежат в Ceph RGW `recording-source`, финальные MP4 и обложки — в `recording-published`; их ключи записаны в `recordings`. Workers — отдельный масштабируемый контейнер внутри того же контекста и владельца, а не второй сервис-владелец.

**API (основные операции):** `GET /recordings/{id}`, `GET /recordings?cursor=...`, `PATCH /recordings/{id}`, внутренний `GET /internal/recordings/snapshot?cursor=...` для восстановления индекса, `POST /internal/recordings/{id}/retry`. Метаданные меняет владелец вебинара, повтор обработки запускает оператор с ролью `admin` через внутренний ingress. Карточки архива доступны всем аккаунтам платформы; воспроизведение — только для опубликованной и ещё не истёкшей записи. Для expired-карточки API возвращает состояние недоступности видео и не выдаёт ссылку на воспроизведение.

**Dependencies:** собственная БД и объектное хранилище, фоновые задания, управляющий API CDN для повторяемой очистки истёкших видео; события Broadcast и Webinar Management. Медиаисточник — объект, завершённый медиаподсистемой, а не синхронный запрос к уже остановленному API Broadcast.

**Communication:** HTTP; BroadcastEnded и внутренний MediaRecordingReady запускают обработку после получения обоих фактов; WebinarPublished/Updated и SpeakerUpdated обновляют локальные метаданные. RecordingPublished/Updated отправляются в Search, Analytics и Notification. `ownerId` вебинара и `webinarId` входят в события Recording для проекций потребителей. RecordingExpired удаляет запись из активного индекса Search; уведомления об истечении срока не входят в обязательную доставку Notification. Завершение эфира не ждёт обработки видео.

**Scalability:** API чтения и пул обработки масштабируются независимо; объекты размещаются в пределах фиксированного бюджета хранения. B-tree индексы метаданных и частичный `ix_recordings_published_expiry(expires_at, id)` для очистки архива, кеш популярных карточек, CDN для файлов; workers ограничены доступными CPU и пропускной способностью хранения. Единственная опубликованная версия — H.264 720p/30 fps, видео 3 Мбит/с и аудио AAC 128 Кбит/с (суммарно 3,128 Мбит/с). Временные исходники удаляются после успешной обработки, опубликованное видео — через 30 суток. Object Store ограничен 1024 ТБ физической ёмкости: 20% резерв, коэффициент избыточности 1,5, 3% накладных расходов упаковки. При 20 000 получасовых записях в сутки 30-дневный архив содержит 600 000 файлов и занимает около 652,42 ТБ физически. Прирост и длительность — расчётные допущения; фактические байты и отложенное удаление контролируются отдельно. Платформа хранит до 20 млн пользователей; для оценки каталога принято в среднем по одной исторической карточке записи на пользователя, всего до 20 млн карточек. Бинарные тела видео хранятся отдельно. Подробный [расчёт и lifecycle](ADR-001.md#расчёт-хранилища-и-срок-хранения) задаёт бюджет и порядок очистки CDN.

## 5. Chat

**Service:** Chat.

**Responsibility:** приём, хранение и рассылка сообщений в комнате эфира. Подключение требует аккаунта; недоступность чата не останавливает видео.

**Owned Data:** ChatMessage, room state, messageId, последовательность комнаты, версии и журнал правок в PostgreSQL `chat_db` (`chat_rooms`, `chat_messages`, `chat_message_edits`, `chat_events`, `outbox`). Проекции Webinar и Broadcast определяют комнаты и их состояние. История хранится 90 суток после завершения эфира; Valkey используется лишь для межузловой рассылки.

**API (основные операции):** `GET /broadcasts/{id}/messages?after=...`, `POST /broadcasts/{id}/messages`, `PATCH /broadcasts/{id}/messages/{messageId}`, `DELETE /broadcasts/{id}/messages/{messageId}`, `POST /broadcasts/{id}/chat-ticket`, `WSS /chat?broadcastId=...&ticket=...`; WebSocket-команды `send`, `edit`, `delete` и события `message.created`, `message.edited`, `message.deleted`.

**Dependencies:** ключи Identity, собственная БД; события Webinar Management и Broadcast; внутренняя pub/sub-доставка между экземплярами для fan-out. При потере pub/sub клиент восстанавливает изменения из `chat_events` по `roomSequence` и догружает текущее состояние сообщений, включая правки и удаления.

**Communication:** HTTP для истории, WebSocket для диалога; подписка на WebinarCancelled и BroadcastStarted/Ended; ChatMessagePosted для Analytics. Общего глобального порядка сообщений не обещается: порядок задаётся внутри комнаты, повтор клиента дедуплицируется по userId и clientMessageId.

**Scalability:** отдельный пул WebSocket-соединений, распределение комнат по владельцам и fan-out по участникам; контролируются соединения, входящие сообщения и число доставок, а не только HTTP RPS. Горячая комната требует отдельной обработки даже при общей нагрузке на тысячи вебинаров.

## 6. Analytics

**Service:** Analytics.

**Responsibility:** агрегаты посещений, просмотров и активности, отчёты организаторам с допустимой задержкой. Аналитика не принимает решения о доступе.

**Owned Data:** агрегаты, витрины, идентификаторы обработанных событий в ClickHouse `analytics_db` (`event_dedup`, `webinar_metrics`, `recording_metrics`, `raw_events`). В PostgreSQL `analytics_control_db` находятся `webinar_projection(webinarId, ownerId)` и `recording_projection(recordingId, webinarId)` для проверки доступа к отчётам. События из других контекстов — входные факты, а не редактируемые копии их источника истины.

**API (основные операции):** `GET /analytics/webinars/{id}`, `GET /analytics/recordings/{id}`, `POST /analytics/playback-events` для батчей браузерного плеера, внутренний `POST /internal/analytics/events` для доверенной телеметрии Media Pipeline. Входящие батчи публикуются в брокер; ограничения частоты и авторизация обязательны.

**Dependencies:** брокер, собственное хранилище; события Webinar Management, Registration, Broadcast, Recording, Chat, медиателеметрия. Источники не ждут обработки аналитики. Пользовательская телеметрия поступает от Web Client через Gateway; Yandex Cloud CDN напрямую не вызывает API Analytics. Владелец вебинара неизменяем; доступ к отчётам проверяется по проекциям PostgreSQL, а при отсутствии проекции закрыт.

**Communication:** HTTP для отчётов/приёма телеметрии; асинхронное потребление событий. Точность зависит от дедупликации, событий опоздания и политики восстановления, а не объявляется автоматически exactly-once.

**Scalability:** партиционирование по времени и предметным идентификаторам, отдельные пулы ingestion/aggregation/query; батчи и контроль lag. При сбое отчёты отстают; пользовательские эфиры продолжаются.

## 7. Notification

**Service:** Notification.

**Responsibility:** формирование и отправка уведомлений о событиях и изменениях, управление попытками доставки. Напоминания отправляются по расписанию вебинара и настройкам пользователя.

**Owned Data:** Notification, задачи отправки, статусы, deduplicationKey и попытки в PostgreSQL `notification_db` (`notifications`, `notification_preferences`, `delivery_attempts`, `delivery_checkpoints`, `contact_projection`, `registration_projection`, `webinar_projection`, `outbox`). Контакт в проекции не становится собственностью Notification как источник истины.

**API (основные операции):** `GET /me/notifications`, `GET /me/notifications/{id}`, `PATCH /me/notifications/{id}`, `GET/PUT /me/notification-preferences`, внутренний `POST /internal/notifications/{id}/retry`; задания создаются потреблением событий, пользователь не может произвольно отправлять сообщения другим аккаунтам.

**Dependencies:** брокер, собственная БД, **Yandex Cloud Postbox** для email; контакты Identity и события Webinar Management/Registration/Recording. Уведомления внутри приложения читаются из собственной БД. Каналы доставки — email и inbox приложения. Никакого синхронного вызова Notification из join/start.

**Communication:** HTTP для просмотра, события для заданий; SES-совместимый API Postbox по HTTPS для email. `MessageId` Postbox фиксируется в `delivery_attempts`; результат отправки отслеживается через события Postbox в Yandex Data Streams. Notification читает поток с сохранением контрольной точки в `delivery_checkpoints`, повторные события обрабатываются идемпотентно. Подтверждение приёма Postbox не означает прочтение письма. При тайм-ауте перед получением `MessageId` возможен дубль; событие-источник дедуплицируется по `eventId`, а повторы ограничиваются и журналируются.

**Scalability:** независимые workers по каналам, лимиты провайдера, backoff и DLQ; сбой канала не блокирует API вебинаров.

## 8. Recording Search

**Service:** Recording Search.

**Responsibility:** поиск записей по названию, описанию, спикерам, фильтрам даты/спикера. Результат содержит recordingId и минимальную карточку, не медиаданные. Расшифровка речи не индексируется в данном варианте.

**Owned Data:** производные документы и версии в OpenSearch `recordings_v1`; checkpoints и задания переиндексации в PostgreSQL `search_control_db`. Источник истины — `recording_db` сервиса Recording. Search не пишет в чужую БД и не редактирует видео.

**API (основные операции):** `GET /search/recordings?q=...&speakerId=...&from=...&cursor=...`, внутренний `POST /internal/search/reindex` для администратора. Пользователь не может запустить полную переиндексацию.

**Dependencies:** собственный индекс, события RecordingPublished/Updated/Expired; API снимка Recording только для восстановления. Обычный поиск обслуживается локально, без обращения к Recording на каждый результат. При восстановлении Search сначала фиксирует offsets Kafka, затем получает неизменяемый снимок Recording с `snapshotId` и непрозрачным курсором. После загрузки снимка проигрывает события с зафиксированных offsets, применяя только более новые версии; срок хранения Kafka должен покрывать всю переиндексацию. При утрате offsets восстановление начинается заново. Поле `watermark` в контракте обозначает этот набор offsets.

**Communication:** HTTP и асинхронные события. RecordingExpired удаляет документ из активной выдачи с контролем версии; восстановление индекса учитывает статус и expiresAt из Recording, не возвращая expired-записи в поиск. При отставании возможна устаревшая карточка; окончательное состояние пользователь получает у Recording по id. Поиск не является механизмом авторизации архива.

**Scalability:** независимые API/индексаторы и поисковые узлы, шарды и реплики, отдельный бюджет индексации; число шардов выбирается по размеру индекса и измерениям. Добавление места под видео не увеличивает автоматически поисковую производительность и наоборот.

## 9. Identity

**Service:** Identity.

**Responsibility:** Quick Login / SSO через Яндекс ID: вход с аккаунтом Яндекса; Keycloak связывает внешнюю личность с аккаунтом платформы и отвечает за выпуск и обновление токенов, контакты и роли; доверенный поставщик личности для остальных сервисов. Клиент использует Authorization Code + PKCE, прямой парольный grant выключен.

**Owned Data:** аккаунты платформы, связь `(provider=yandex, externalUserId) → userId`, SSO-сессии, роли, контакты и таблица `contact_outbox` — в `keycloak_db`; ключи подписи — в Keycloak / Yandex Lockbox. Пароли пользователей остаются в Яндекс ID; Keycloak не хранит пароли Яндекса. Внешний идентификатор берётся из профиля Яндекс ID, а не из email. `AccountContactUpdated` публикуется адаптером Keycloak Event Listener SPI через outbox/relay с гарантией повторной доставки.

**API (основные операции):** стандартные OIDC-маршруты Keycloak `/realms/webinar-platform/protocol/openid-connect/auth`, `/token`, `/logout`, `/certs`, `/userinfo` и `/.well-known/openid-configuration`; управление профилем — Keycloak Account Console. Создание/блокировка пользователей и изменение ролей — только внутренний Keycloak Admin API. Подпись JWT асимметричная, публичные ключи доступны через JWKS.

**Dependencies:** собственная БД и ключи; Яндекс ID для нового входа пользователя. Недоступность Яндекс ID не мешает локальной проверке уже выданного JWT платформы. Брокер нужен для доставки AccountContactUpdated в Notification, но не для каждой проверки действующего токена.

**Communication:** HTTPS для входа/ключей; событие AccountContactUpdated передаёт только необходимые контакты, с ограничением доступа потребителя. Политика срока хранения контактов требует отдельного решения.

**Scalability:** несколько экземпляров, резервирование БД и ключей, ограничение частоты входа и защита от перебора. Проверка подписи токенов распределена по потребителям; секретные ключи подписи Identity им не выдаются.

## Полный контракт API

Все пути бизнес API, кроме `/internal`, имеют префикс `/api/v1` на Kong. `GET` возвращает `200`, создание — `201`, успешная команда без тела — `204`, если в строке операции не указан другой код. OIDC и Admin API сохраняют стандартные пути Keycloak. Для WebSocket используется `/api/v1/chat` на Gateway. Если строка операции не задаёт иной курсор, списки принимают `limit` (1–100) и непрозрачный `cursor`, возвращают `items` и `nextCursor`. Даты — UTC ISO 8601; идентификаторы — UUID. Изменяющие запросы с конкуренцией используют `If-Match` с версией ресурса и возвращают `412` при устаревшей версии; `GET` карточки возвращает версию и `ETag`. Повторяемые команды принимают `Idempotency-Key` (UUID); ключ уникален в пределах субъекта и операции. Ошибки представлены `application/problem+json` с `type`, `title`, `status`, `detail`, `requestId`; применяются `400` (валидация), `401` (нет/истёк токен), `403` (нет роли), `404` (не найдено или скрыто), `409` (конфликт состояния), `410` (истёкшее видео или очищенный журнал чата), `429` (лимит), `503` (зависимость недоступна). `userId` берётся только из JWT `sub`, не из тела запроса. При создании вебинара `ownerId` записывается из JWT `sub` и далее не меняется. Организатор может редактировать вебинар, только если его JWT `sub` совпадает с `ownerId` вебинара; одной роли `organizer` недостаточно. Служебные операции (переиндексация, повтор обработки и повтор отправки) доступны только уполномоченным сервисам или операторам: сервисы используют отдельные технические учётные записи, операторы — роль `admin`. Маршруты `/internal` опубликованы через отдельный внутренний ingress — сетевую точку входа без публичного адреса, доступную в Yandex VPC или через VPN. Проверка токена и прав обязательна и во внутренней сети.

### Webinar Management API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /webinars?status=&from=&to=&cursor=` | Любой пользователь | Карточки опубликованных вебинаров; организатор с `mine=true` видит свои черновики. |
| `POST /webinars` | Организатор | Создать draft: `title`, `description`, `startsAt`, `endsAt`; вернуть `id`, `version`; `ownerId` из JWT. |
| `GET /webinars/{id}` | Любой/владелец | Карточка, расписание, статус, спикеры; draft виден владельцу. |
| `PATCH /webinars/{id}` | Владелец | Изменить название, описание, время в разрешённых состояниях; публикует `WebinarUpdated`. |
| `DELETE /webinars/{id}` | Владелец | Удалить только draft без эфиров; опубликованный вебинар отменяют командой cancel. |
| `POST /webinars/{id}/publish` | Владелец | Проверить обязательные поля и спикеров, перевести draft → published. |
| `POST /webinars/{id}/cancel` | Владелец | Перевести published → cancelled, указать `reason`, опубликовать событие. |
| `GET /speakers?cursor=` / `GET /speakers/{id}` | Любой | Список и профиль спикера. |
| `POST /speakers` / `PATCH /speakers/{id}` | Организатор / владелец профиля | Создать/исправить имя, биографию, ссылку на аватар; `ownerId` профиля из JWT создателя и неизменяем; правки публикуются как `SpeakerUpdated`. |
| `DELETE /speakers/{id}` | Владелец | Удалить только не назначенного на опубликованный вебинар спикера. |
| `PUT /webinars/{id}/speakers/{speakerId}` / `DELETE /webinars/{id}/speakers/{speakerId}` | Владелец | Назначить/снять спикера, поддержать инварианты публикации. |

### Registration API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `PUT /webinars/{id}/registration` | Аккаунт | Зафиксировать интерес текущего пользователя; `201` при первом создании, `200` при повторе или восстановлении отменённой регистрации. |
| `GET /webinars/{id}/registration` | Аккаунт | Статус интереса текущего пользователя (`active`, `cancelled` или `none`). |
| `DELETE /webinars/{id}/registration` | Аккаунт | Отменить интерес, повторная отмена идемпотентна. |
| `GET /me/registrations?status=&cursor=` | Аккаунт | Собственные регистрации и снимки названий/дат. |
| `GET /webinars/{id}/registrations?cursor=` | Владелец вебинара | Список заинтересовавшихся для организатора; доступ проверяется по локальной проекции владельца. |

`registration_db.registrations` имеет уникальный ключ `(user_id, webinar_id)`; статус меняется между `active` и `cancelled`, запись не дублируется. Эта таблица не участвует в проверке `join`.

### Broadcast API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `POST /webinars/{id}/broadcasts` | Владелец вебинара | Создать запланированную эфирную сессию для опубликованного вебинара, `201` с `id`, `status=planned`, `version`. |
| `GET /webinars/{id}/broadcasts?cursor=` / `GET /broadcasts/{id}` | Аккаунт | Список и состояние эфира без секретов ingest. |
| `DELETE /broadcasts/{id}` | Владелец | Удалить только ещё не запущенную сессию. |
| `POST /broadcasts/{id}/start` | Владелец | Запросить медиасессию, `200` с SRT ingest URL/ключом только владельцу; переход planned → live идемпотентен. Спикер передаёт поток из OBS Studio, а браузер управляет эфиром и воспроизводит HLS. |
| `POST /broadcasts/{id}/stop` | Владелец | Остановить live; повтор не запускает новую обработку. |
| `POST /broadcasts/{id}/join` | Любой действующий аккаунт | При live вернуть `200` с `playbackUrl`, короткоживущим `mediaToken`, `expiresAt`; регистрация не проверяется. |

`join` проверяет JWT локально и живое состояние в `broadcast_db`. Недоступность Keycloak для новых входов влияет на получение нового токена, но действующий токен проверяется по кешированным JWKS. Yandex Cloud CDN проверяет secure token подписанной ссылки и срок её действия; подпись привязана к конкретному пути файла. Media Pipeline подписывает URI вложенных HLS-плейлистов и сегментов по отдельности; ссылка на плейлист не открывает доступ к неподписанным сегментам. `expires` вложенных ссылок не превышает срок разрешённого просмотра, TTL кеша плейлиста ограничен тем же сроком. `mediaToken` — secure token CDN, а не JWT платформы.

### Recording API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /recordings?webinarId=&status=&cursor=` / `GET /recordings/{id}` | Аккаунт | Исторические карточки из `recording_db`; `expired` содержит `mediaAvailable=false`. |
| `GET /recordings/{id}/playback` | Аккаунт | Только для `published` до `expiresAt`: `200` с короткоживущей подписанной CDN-ссылкой; для `expired` — `410`, для ещё не опубликованной записи — `409`. |
| `PATCH /recordings/{id}` | Владелец вебинара | Исправить разрешённые метаданные (`title`, `description`), увеличить версию, выпустить `RecordingUpdated`; `200` с обновлённой карточкой. |
| `DELETE /recordings/{id}/media` | Администратор | Перевести published → expired и поставить удаление в очередь; `202` с `jobId`, карточку сохранить. Выполнение и очистка CDN — Recording Workers. |
| `GET /internal/recordings/snapshot?snapshotId=&cursor=&watermark=` | Search service account | Первый запрос создаёт `snapshotId`; страницы неизменяемого снимка выдают статус, версию и `expiresAt`. Search передаёт ранее зафиксированный Kafka watermark; при утрате снимка — `410` и перезапуск восстановления. |
| `POST /internal/recordings/{id}/retry` | Оператор | Повторить неуспешную обработку с тем же исходником, если он ещё существует; `202` с `jobId`. |

Ключи объектов `recording-source/{broadcastId}/source` и `recording-published/{recordingId}/video-720p.mp4` хранятся в `recording_db.recordings`; наружу путь бакета не выдаётся. Lifecycle удаляет источник после успешной публикации и финальный объект через 30 суток. Историческая карточка остаётся в БД; производный документ удаляется из активного индекса по `RecordingExpired`.

### Chat API и WebSocket

| Метод и путь / команда | Доступ | Действие и результат |
|---|---|---|
| `GET /broadcasts/{id}/messages?after=&limit=` | Аккаунт | История по `createdSequence` из `chat_db`, включая tombstone удалённых сообщений без текста; `after` — курсор пагинации истории. |
| `GET /broadcasts/{id}/chat-events?afterSequence=&limit=` | Аккаунт | Создания, правки и удаления после `afterSequence` из `chat_events`; вернуть `items`, `nextSequence`, `hasMore` для восстановления пропусков. |
| `POST /broadcasts/{id}/messages` | Аккаунт | `{clientMessageId, text}`; вернуть `messageId`, `roomSequence`, `version=1`, `createdAt`. |
| `PATCH /broadcasts/{id}/messages/{messageId}` | Автор или модератор | `{text}` и `If-Match`; обновить текст, `editedAt`, версию; сохранить исходную запись и журнал правки. |
| `DELETE /broadcasts/{id}/messages/{messageId}` | Автор или модератор | Удалить текст логически: `deletedAt`, `deletedBy`, `text=null`; sequence не переиспользовать. |
| `POST /broadcasts/{id}/chat-ticket` | Аккаунт | По JWT выдать подписанный ticket на одну комнату, срок 30 секунд. |
| `WSS /chat?broadcastId={id}&ticket={ticket}` | Аккаунт | Подписка после проверки ticket; клиент передаёт `lastSequence`; пропуски воспроизводятся из `chat_events`. |
| WS `send`, `edit`, `delete` | Аккаунт / автор или модератор | Те же правила и операции, что у HTTP; `requestId` для ответа/ошибки. |
| WS `message.created`, `message.edited`, `message.deleted` | Подписчики комнаты | События с `messageId`, `roomSequence`, `version`; у `deleted` нет текста. |

Редактировать можно в течение 15 минут после отправки, автор может удалить своё сообщение в течение 24 часов; модератор — без этих окон. После завершения эфира новые сообщения и правки закрыты; авторское удаление остаётся доступным в пределах 24 часов с отправки, модераторское — без этого окна. Текст ограничен 2000 символами, HTML не исполняется. Уникальность `(room_id, user_id, client_message_id)` защищает от повторной отправки. Для `edit/delete` старой версии — `412`, для закрытой комнаты или окна — `409`, для чужого сообщения — `403`. `roomSequence` выдаётся транзакционно для каждого изменения: создания, правки и удаления. `createdSequence` сообщения не меняется; новый `roomSequence` записывается в `chat_events` вместе с типом, messageId и версией. Текст в журнал событий не копируется: при догрузке возвращается текущее состояние сообщения, у удалённого — tombstone. Valkey рассылает события между WS-узлами; пропуски догружаются из PostgreSQL. Клиент применяет только более новую версию сообщения. При выходе курсора за 90-дневный срок журнала сервер возвращает `410`, клиент перечитывает доступную историю. История хранится 90 суток после завершения эфира; после очистки остаются только счётчики Analytics без текста.

### Analytics API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /analytics/webinars/{id}?from=&to=` | Владелец вебинара | Агрегаты регистраций, подключения, пиковых зрителей и сообщений с `asOf`. |
| `GET /analytics/recordings/{id}?from=&to=` | Владелец вебинара | Просмотры записи и средняя длительность с `asOf`. |
| `POST /analytics/playback-events` | Аккаунт | Батч `{eventId, occurredAt, type, entityId, sessionId, positionSeconds}`; userId из JWT, максимум 100 событий, `202` после подтверждения Kafka, `503` при недоступности брокера. |
| `POST /internal/analytics/events` | Media Pipeline service account | Батч `{eventId, occurredAt, type, entityId, value}`; размер и частота ограничены, дубли по `eventId` отбрасываются; `202` после подтверждения Kafka. |

Публичных операций изменения агрегатов нет. ClickHouse хранит агрегаты и краткоживущие сырые события; отчёты могут отставать и не используются для авторизации. Права на отчёт проверяются по `analytics_control_db`, а не по агрегатам ClickHouse. Web Client отправляет `play`, `heartbeat`, `ended`; это приблизительная статистика, допускающая потерю клиентских событий. Media Pipeline сообщает состояние потока отдельно; обращения CDN не приравниваются к просмотрам.

### Notification API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /me/notifications?unread=&cursor=` | Аккаунт | Свой inbox из `notification_db` с состоянием email и временем создания. |
| `GET /me/notifications/{id}` | Владелец | Детали собственного уведомления. |
| `PATCH /me/notifications/{id}` | Владелец | `{read:true}`; пометить прочитанным в приложении, не путать с прочтением email. |
| `GET /me/notification-preferences` / `PUT /me/notification-preferences` | Аккаунт | Получить/изменить согласие на необязательные email; обязательные системные сообщения выделены отдельно. |
| `POST /internal/notifications/{id}/retry` | Оператор | Повторить `failed` отправку с записью новой попытки; `202` с `attemptId`. |

Задания создаются только из событий; произвольного публичного `POST /notifications` нет. Адрес берётся из `contact_projection` (источник — Keycloak), получатель не задаётся клиентом. Yandex Cloud Postbox принимает email через SES-совместимый API по HTTPS; `notification_db.delivery_attempts` хранит `provider_message_id`, номер попытки и ответ. В конфигурации Postbox включена публикация событий доставки в поток Yandex Data Streams `postbox-delivery`. Notification читает поток под сервисным аккаунтом IAM, сопоставляет `mail.messageId` с `provider_message_id`, обновляет статус доставки и сохраняет позицию чтения в `delivery_checkpoints`. Отписка применяется перед отправкой. При отказе Postbox используется backoff/DLQ, а основной API продолжает работать.

### Recording Search API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /search/recordings?q=&speakerId=&from=&to=&cursor=` | Аккаунт | Ищет только `published` и ещё не истёкшие записи по заголовку, описанию, спикеру и датам. |
| `POST /internal/search/reindex` | Оператор | Создать задание восстановления из снимка Recording с watermark, вернуть `202` с `jobId`. |
| `GET /internal/search/reindex/{jobId}` | Оператор | Статус, обработанные документы, ошибки и lag. |

`recordings_v1` содержит `recordingId`, title, description, speakerIds, publishedAt, expiresAt и версию. Сервис не хранит видео и не редактирует Recording. Результат поиска проверяется конечным `GET /recordings/{id}` перед выдачей медиассылки.

### Identity / Quick Login API

| Метод и путь Keycloak | Доступ | Действие и результат |
|---|---|---|
| `GET /realms/webinar-platform/.well-known/openid-configuration` | Публичный | Адреса OIDC endpoints и поддерживаемые параметры. |
| `GET /realms/webinar-platform/protocol/openid-connect/auth` | Браузер | Quick Login: `response_type=code`, `client_id`, `redirect_uri`, `state`, `code_challenge` (S256). |
| `POST /realms/webinar-platform/protocol/openid-connect/token` | OIDC client | Обмен code+`code_verifier` на access/refresh token или refresh по refresh token. |
| `POST /realms/webinar-platform/protocol/openid-connect/logout` | Аккаунт | Завершение SSO-сессии и отзыв refresh token. |
| `GET /realms/webinar-platform/protocol/openid-connect/certs` | Сервисы | JWKS для локальной проверки подписи. |
| `GET /realms/webinar-platform/protocol/openid-connect/userinfo` | Аккаунт | Собственный OIDC профиль. |
| `GET /realms/webinar-platform/account/` | Аккаунт | Account Console для просмотра и редактирования собственного профиля. |
| `GET /admin/realms/webinar-platform/users?first=&max=` / `GET /admin/realms/webinar-platform/users/{userId}` | IAM-оператор | Список и карточка пользователя; `first/max` — пагинация Keycloak. |
| `POST /admin/realms/webinar-platform/users` | IAM-оператор | Создать локальную учётную запись; `201`, ID в `Location`; вход пользователя требует связи с Яндекс ID. |
| `PUT /admin/realms/webinar-platform/users/{userId}` | IAM-оператор | Изменить профиль или `enabled=false` для блокировки. |
| `GET /admin/realms/webinar-platform/users/{userId}/role-mappings/realm` | IAM-оператор | Получить роли пользователя. |
| `POST /admin/realms/webinar-platform/users/{userId}/role-mappings/realm` / `DELETE /admin/realms/webinar-platform/users/{userId}/role-mappings/realm` | IAM-оператор | Добавить/снять роли из массива `{id, name}`. |
| `POST /admin/realms/webinar-platform/users/{userId}/logout` | IAM-оператор | Завершить сессии пользователя; ранее выданный JWT остаётся действителен до `exp`. |

Внешний SSO-провайдер — **Яндекс ID**. В Keycloak настроен OAuth 2.0 Identity Provider adapter `yandex`: `GET https://oauth.yandex.ru/authorize`, серверный `POST https://oauth.yandex.ru/token`, получение профиля через `GET https://login.yandex.ru/info?format=json`. Запрашиваются только идентификатор, имя и email с согласия пользователя. Секрет OAuth-приложения хранится в Yandex Lockbox; токен Яндекса доступен только адаптеру. Регистрация аккаунта платформы происходит при первом успешном входе через Яндекс ID. Выход из платформы завершает её Keycloak-сессию и не означает выхода из аккаунта Яндекса на других сайтах.

Клиент `web-client` — public PKCE client с точным списком redirect URI; сервисы — confidential clients. Роли `organizer`, `moderator`, `admin` задаются в realm и проверяются по JWT. Пароли и refresh token не попадают в Kafka или логи приложений. Контактные изменения проходят через Event Listener SPI в `AccountContactUpdated`; потребитель обновляет свою проекцию по версии.

Admin API доступен только через внутренний ingress/VPN. IAM-оператору назначаются необходимые права клиента `realm-management` Keycloak; одной бизнес-роли `admin` для управления Identity недостаточно. Контракт стандартных маршрутов: [Keycloak Admin REST API](https://www.keycloak.org/docs-api/latest/rest-api/).

## Индексы и ключи хранения

В PostgreSQL имена столбцов записываются в `snake_case`: `userId` в API соответствует `user_id` в БД. Идентификаторы бизнес-сущностей — `uuid`, последовательности и версии — `bigint`, даты — `timestamptz`. В составном индексе столбцы перечислены в порядке ключа; без указания направления используется `ASC`. `PK` и `UNIQUE` создают собственный уникальный B-tree: второй индекс на те же столбцы не создаётся. Имена индексов уникальны в пределах схемы своей БД.

### PostgreSQL: общие таблицы и первичные ключи

| БД / таблицы | Название индекса | Тип | Состав | Назначение |
|---|---|---|---|---|
| `webinar_db.webinars`, `speakers` | `webinars_pkey`, `speakers_pkey` | B-tree, PK | `(id)` в каждой таблице | Карточки вебинаров и спикеров по ID |
| `registration_db.registrations` | `registrations_pkey` | B-tree, PK | `(id)` | Регистрация по ID |
| `broadcast_db.broadcasts` | `broadcasts_pkey` | B-tree, PK | `(id)` | Состояние эфирной сессии, start/stop/join |
| `recording_db.recordings`, `processing_jobs`, `deletion_jobs` | `recordings_pkey`, `processing_jobs_pkey`, `deletion_jobs_pkey` | B-tree, PK | `(id)` в каждой таблице | Карточка записи и задания по ID |
| `chat_db.chat_rooms`, `chat_messages`, `chat_message_edits` | `chat_rooms_pkey`, `chat_messages_pkey`, `chat_message_edits_pkey` | B-tree, PK | `(id)` в каждой таблице | Комнаты, сообщения и записи аудита по ID |
| `notification_db.notifications`, `delivery_attempts` | `notifications_pkey`, `delivery_attempts_pkey` | B-tree, PK | `(id)` в каждой таблице | Inbox и попытки доставки по ID |
| `notification_db.notification_preferences` | `notification_preferences_pkey` | B-tree, PK | `(user_id)` | Настройки текущего пользователя |
| `notification_db.contact_projection` | `contact_projection_pkey` | B-tree, PK | `(user_id)` | Актуальный контакт получателя |
| `notification_db.registration_projection` | `registration_projection_pkey` | B-tree, PK | `(webinar_id, user_id)` | Получатели напоминания для вебинара |
| `registration_db.webinar_projection`, `broadcast_db.webinar_projection`, `notification_db.webinar_projection`, `analytics_control_db.webinar_projection` | `webinar_projection_pkey` в каждой БД | B-tree, PK | `(webinar_id)` | Локальные статус, расписание и владелец вебинара |
| `analytics_control_db.recording_projection` | `recording_projection_pkey` | B-tree, PK | `(recording_id)` | Получение webinarId для проверки доступа к отчёту |
| `search_control_db.reindex_jobs` | `reindex_jobs_pkey` | B-tree, PK | `(id)` | Статус задания переиндексации |
| `search_control_db.consumer_checkpoints` | `consumer_checkpoints_pkey` | B-tree, PK | `(consumer_group, topic, partition_id)` | Одна позиция чтения Kafka на группу, топик и партицию |
| `notification_db.delivery_checkpoints` | `delivery_checkpoints_pkey` | B-tree, PK | `(stream_name, shard_id)` | Одна позиция чтения Data Streams на шард потока |

В БД Webinar Management, Registration, Broadcast, Recording, Chat и Notification таблица `outbox` имеет одинаковые поля `id`, `aggregate_id`, `aggregate_version`, `event_type`, `payload`, `created_at`, `next_attempt_at`, `published_at`. Для каждой такой таблицы используются:

| Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|
| `outbox_pkey` | B-tree, PK | `(id)` | Идентификатор события для повторной доставки |
| `ix_outbox_pending` | B-tree, частичный | `(next_attempt_at, created_at, id) WHERE published_at IS NULL` | Выбор готовых к отправке событий с `FOR UPDATE SKIP LOCKED` |
| `ix_outbox_published_cleanup` | B-tree, частичный | `(published_at, id) WHERE published_at IS NOT NULL` | Пакетная очистка доставленных событий по сроку хранения |

Условие готовности `next_attempt_at <= now()` применяется в запросе relay. В предикат частичного индекса текущее время не включается. [Частичные индексы PostgreSQL](https://www.postgresql.org/docs/current/indexes-partial.html) используются только запросами с соответствующим условием отбора.

### Webinar Management — `webinar_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `webinars` | `ix_webinars_published_starts` | B-tree, частичный | `(starts_at, id) WHERE status = 'published'` | Публичный список вебинаров и фильтр по датам |
| `webinars` | `ix_webinars_owner_status_starts` | B-tree | `(owner_id, status, starts_at, id)` | Вебинары организатора по состоянию и дате |
| `speakers` | `ix_speakers_owner_id` | B-tree | `(owner_id, id)` | Профили, которыми управляет организатор |
| `webinar_speakers` | `webinar_speakers_pkey` | B-tree, PK | `(webinar_id, speaker_id)` | Однократное назначение спикера и список спикеров вебинара |
| `webinar_speakers` | `ix_webinar_speakers_speaker` | B-tree | `(speaker_id, webinar_id)` | Поиск назначений перед удалением спикера |

### Registration — `registration_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `registrations` | `uq_registrations_user_webinar` | B-tree, UNIQUE | `(user_id, webinar_id)` | Идемпотентный PUT и единственная регистрация пользователя на вебинар |
| `registrations` | `ix_registrations_user_created` | B-tree | `(user_id, created_at DESC, id DESC)` | `GET /me/registrations` без фильтра статуса |
| `registrations` | `ix_registrations_user_status_created` | B-tree | `(user_id, status, created_at DESC, id DESC)` | Собственные регистрации с фильтром статуса |
| `registrations` | `ix_registrations_webinar_status_created` | B-tree | `(webinar_id, status, created_at, id)` | Список активных регистраций для организатора |

Для списка организатора без фильтра возвращаются активные регистрации (`status='active'`). Уникальный индекс по `(user_id, webinar_id)` не заменяет индекс с ведущим `webinar_id`.

### Broadcast — `broadcast_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `broadcasts` | `ix_broadcasts_webinar_created` | B-tree | `(webinar_id, created_at DESC, id DESC)` | Список эфирных сессий вебинара |
| `broadcasts` | `uq_broadcasts_media_session` | B-tree, UNIQUE, частичный | `(media_session_id) WHERE media_session_id IS NOT NULL` | Однозначная связь с созданной медиасессией |

### Recording — `recording_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `recordings` | `uq_recordings_broadcast` | B-tree, UNIQUE | `(broadcast_id)` | Одна карточка записи на эфир; повтор событий не создаёт дубликат |
| `recordings` | `ix_recordings_created` | B-tree | `(created_at DESC, id DESC)` | Пагинация всего исторического каталога |
| `recordings` | `ix_recordings_webinar_created` | B-tree | `(webinar_id, created_at DESC, id DESC)` | Записи конкретного вебинара |
| `recordings` | `ix_recordings_status_created` | B-tree | `(status, created_at DESC, id DESC)` | Каталог с фильтром состояния |
| `recordings` | `ix_recordings_published_expiry` | B-tree, частичный | `(expires_at, id) WHERE status = 'published'` | Выбор видео, срок хранения которых истёк |
| `processing_jobs` | `ix_processing_jobs_ready` | B-tree, частичный | `(next_attempt_at, id) WHERE status IN ('queued', 'retry')` | Выбор доступной обработки с `SKIP LOCKED` |
| `processing_jobs` | `uq_processing_jobs_active` | B-tree, UNIQUE, частичный | `(recording_id) WHERE status IN ('queued', 'running', 'retry')` | Запрет одновременных заданий обработки одной записи |
| `deletion_jobs` | `ix_deletion_jobs_ready` | B-tree, частичный | `(next_attempt_at, id) WHERE status IN ('queued', 'retry')` | Повторяемое удаление объектов и очистка CDN |
| `deletion_jobs` | `uq_deletion_jobs_active` | B-tree, UNIQUE, частичный | `(recording_id) WHERE status IN ('queued', 'running', 'retry')` | Одно активное задание удаления на запись |

Состояния заданий обработки и удаления: `queued`, `running`, `retry`, `succeeded`, `failed`. Они независимы от состояний карточки Recording (`pending`, `processing`, `published`, `expired`, `failed`).

### Chat — `chat_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `chat_rooms` | `uq_chat_rooms_broadcast` | B-tree, UNIQUE | `(broadcast_id)` | Одна комната на эфир |
| `chat_rooms` | `ix_chat_rooms_retention` | B-tree, частичный | `(ended_at, id) WHERE ended_at IS NOT NULL` | Выбор комнат для очистки через 90 суток |
| `chat_messages` | `uq_chat_messages_client` | B-tree, UNIQUE | `(room_id, user_id, client_message_id)` | Дедупликация повторной отправки |
| `chat_messages` | `uq_chat_messages_room_created` | B-tree, UNIQUE | `(room_id, created_sequence)` | История комнаты и курсор `after`; tombstone также сохраняется в индексе |
| `chat_message_edits` | `uq_chat_message_edits_version` | B-tree, UNIQUE | `(message_id, version)` | Журнал правок сообщения без повторов одной версии |
| `chat_events` | `chat_events_pkey` | B-tree, PK | `(room_id, room_sequence)` | Упорядоченная догрузка созданий, правок и удалений по `afterSequence` |

Удаление истории выполняется пакетами по `room_id`: индексы сообщений и событий начинаются с этого столбца. Правки удаляются по найденным `message_id`; индекс `(message_id, version)` поддерживает этот доступ. Счётчик `room_sequence` меняется в строке комнаты одной транзакцией с сообщением и событием.

### Analytics: служебные данные — `analytics_control_db`

Первичные индексы `webinar_projection_pkey(webinar_id)` и `recording_projection_pkey(recording_id)` приведены в общей таблице. Проверка отчёта читает конкретную запись и владельца по ID; дополнительные индексы по `owner_id` для этих операций не требуются.

### Notification — `notification_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `notifications` | `uq_notifications_deduplication` | B-tree, UNIQUE | `(deduplication_key)` | Однократное создание уведомления из события; ключ включает событие, получателя, канал и вид уведомления |
| `notifications` | `ix_notifications_user_created` | B-tree | `(user_id, created_at DESC, id DESC)` | Собственный inbox с курсором |
| `notifications` | `ix_notifications_user_unread` | B-tree, частичный | `(user_id, created_at DESC, id DESC) WHERE read_at IS NULL` | Список непрочитанных уведомлений |
| `notifications` | `ix_notifications_email_ready` | B-tree, частичный | `(next_attempt_at, id) WHERE channel = 'email' AND status IN ('pending', 'retry')` | Готовые email-задания, включая напоминания с отложенной отправкой |
| `delivery_attempts` | `uq_delivery_attempts_number` | B-tree, UNIQUE | `(notification_id, attempt_no)` | Уникальный номер попытки и история отправок |
| `delivery_attempts` | `ix_delivery_attempts_provider_message` | B-tree, частичный | `(provider_message_id) WHERE provider_message_id IS NOT NULL` | Сопоставление событий Postbox с попыткой; несколько попыток могут ссылаться на один ID |

`read_at` отражает прочтение inbox; состояние email хранится отдельно. Фильтр `unread=true` использует частичный индекс, `unread=false` — общий индекс пользователя с проверкой `read_at IS NOT NULL`.

### Recording Search: служебные данные — `search_control_db`

| Таблица | Название индекса | Тип | Состав / условие | Назначение |
|---|---|---|---|---|
| `reindex_jobs` | `uq_reindex_jobs_active` | B-tree, UNIQUE, частичный | `(index_alias) WHERE status IN ('queued', 'running')` | Одно активное восстановление на поисковый alias |
| `reindex_jobs` | `ix_reindex_jobs_ready` | B-tree, частичный | `(created_at, id) WHERE status = 'queued'` | Выбор очередного задания восстановления |

Первичный ключ `consumer_checkpoints(consumer_group, topic, partition_id)` приведён в общей таблице. Поисковые документы хранятся в OpenSearch, а не в PostgreSQL.

### Identity — `keycloak_db`

Таблицами аккаунтов и связей внешнего провайдера управляют миграции Keycloak. Основные штатные индексы аккаунтов, названные в [базовом changelog Keycloak](https://github.com/keycloak/keycloak/blob/26.4.0/model/jpa/src/main/resources/META-INF/jpa-changelog-1.0.0.Final.xml):

| Таблица | Название ограничения / индекса | Тип | Состав | Назначение |
|---|---|---|---|---|
| `user_entity` | `constraint_fb` | B-tree, PK | `(id)` | Аккаунт платформы по ID |
| `user_entity` | `uk_ru8tt6t700s9v50bu18ws5ha6` | B-tree, UNIQUE | `(realm_id, username)` | Уникальное имя пользователя внутри realm |
| `user_entity` | `uk_dykn684sl8up1crfei6eckhd7` | B-tree, UNIQUE | `(realm_id, email_constraint)` | Ограничение уникальности email по настройкам realm |
| `contact_outbox` | `contact_outbox_pkey` | B-tree, PK | `(id)` | ID контактного события Event Listener SPI |
| `contact_outbox` | `ix_contact_outbox_pending` | B-tree, частичный | `(next_attempt_at, created_at, id) WHERE published_at IS NULL` | Доставка контактных изменений в Kafka |
| `contact_outbox` | `ix_contact_outbox_published_cleanup` | B-tree, частичный | `(published_at, id) WHERE published_at IS NOT NULL` | Очистка доставленных контактных событий |

Индексы штатных таблиц не дублируются собственными миграциями сервисов. Фактические имена после обновления Keycloak сверяются с `pg_indexes`; изменениями `contact_outbox` управляет расширение Event Listener SPI.

### ClickHouse — `analytics_db`

В таблицах семейства MergeTree индекс `PRIMARY KEY` разреженный и не обеспечивает SQL-уникальность. Его имя отдельно не задаётся: ниже указано имя таблицы и ключ. Все перечисленные столбцы ключей — `NOT NULL`.

| Таблица / ключ | Тип | Состав | Разбиение / назначение |
|---|---|---|---|
| `event_dedup.PRIMARY KEY` | Разреженный primary index, `ReplacingMergeTree(version)` | `ORDER BY (event_id)`, `PRIMARY KEY (event_id)` | `PARTITION BY cityHash64(toString(event_id)) % 16`; повторы одного события попадают в одну партицию |
| `raw_events.PRIMARY KEY` | Разреженный primary index, `ReplacingMergeTree(version)` | `ORDER BY (entity_type, entity_id, occurred_at, event_id)`, `PRIMARY KEY (entity_type, entity_id, occurred_at)` | `PARTITION BY toYYYYMM(occurred_at)`; факты для пересчёта по сущности и времени |
| `webinar_metrics.PRIMARY KEY` | Разреженный primary index, `ReplacingMergeTree(version)` | `ORDER BY (webinar_id, bucket_start)`, `PRIMARY KEY (webinar_id, bucket_start)` | `PARTITION BY toYYYYMM(bucket_start)`; отчёты вебинара за период |
| `recording_metrics.PRIMARY KEY` | Разреженный primary index, `ReplacingMergeTree(version)` | `ORDER BY (recording_id, bucket_start)`, `PRIMARY KEY (recording_id, bucket_start)` | `PARTITION BY toYYYYMM(bucket_start)`; отчёты записи за период |

`bucket_start` — начало часового интервала UTC. `raw_events` и `event_dedup` хранятся 90 суток; повторы сохраняют исходные `event_id`, `entity_id`, `entity_type` и `occurred_at`. Агрегатор пересчитывает затронутые интервалы по дедуплицированным фактам и записывает полное значение с новой версией. Отчёт выбирает последнюю версию через `FINAL` или `argMax`; фоновые merge не считаются гарантией немедленной дедупликации. [Семантика ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree).

### OpenSearch — `recordings_v1`

| Имя индекса / поля | Тип индекса / поля | Состав | Назначение |
|---|---|---|---|
| `recordings_v1` | Инвертированный поисковый индекс | Один документ на `recordingId`, `_id = recordingId` | Активные опубликованные записи; alias чтения `recordings` переключается при переиндексации |
| `recordings_v1.title`, `description` | `text`, analyzer `russian` | Текст названия и описания | Полнотекстовый запрос `q` |
| `recordings_v1.recordingId`, `speakerIds` | `keyword` | ID записи, массив ID спикеров | Точные фильтры, стабильная сортировка по recordingId при равных датах |
| `recordings_v1.publishedAt`, `expiresAt` | `date` | UTC ISO 8601 | Фильтр периода публикации и исключение истёкшего видео |
| `recordings_v1.version` | `long` | Версия Recording | Отбрасывание устаревших событий при обновлении документа |

Поля `keyword`, `date` и `long` имеют `doc_values` для сортировки и агрегации; `dynamic: strict` запрещает неописанные поля. Типы полей задаются в [mapping OpenSearch](https://docs.opensearch.org/latest/mappings/supported-field-types/index/). Полнотекстовый поиск по карточкам выполняется здесь; GIN-индекс на тот же текст в PostgreSQL не создаётся.
