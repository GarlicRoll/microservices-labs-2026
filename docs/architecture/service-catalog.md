# Каталог микросервисов

## Принятый стек и размещение данных

Это целевая архитектура варианта 2231, а не описание уже развёрнутой системы. Бизнес API реализуются на **Java 21 / Spring Boot 3**, REST/JSON; чат использует WebSocket. Контейнеры запускаются в Kubernetes, входной трафик принимает **Kong Gateway OSS** для маршрутизации и ограничения запросов, события передаются через **Apache Kafka** с transactional outbox в PostgreSQL. Для локальной проверки JWT в каждом сервисе используется Spring Security Resource Server и OIDC/JWKS **Keycloak** (realm `webinar-platform`); быстрый вход **Quick Login** — Authorization Code + PKCE через этот SSO. Сервис не запрашивает Keycloak на каждом чтении или подключении к эфиру. Redis используется только как сбрасываемый кеш/межузловой pub/sub, не как источник истины. TLS завершается на ingress/gateway и применяется на внутренних соединениях.

| Владелец | Где хранятся исходные данные | Что именно хранится |
|---|---|---|
| Webinar Management | PostgreSQL, отдельная БД `webinar_db` | `webinars`, `speakers`, `webinar_speakers`, `outbox` |
| Registration | PostgreSQL, отдельная БД `registration_db` | `registrations`, `webinar_projection`, `outbox` |
| Broadcast | PostgreSQL, отдельная БД `broadcast_db` | `broadcasts`, `webinar_projection`, `outbox`; ключи медиатокенов — в Kubernetes Secret/KMS |
| Recording | PostgreSQL, отдельная БД `recording_db`; S3-совместимый **Ceph RGW**, бакеты `recording-source` и `recording-published` | `recordings`, `processing_jobs`, `deletion_jobs`, `outbox`; исходники во временном бакете, финальный MP4 и обложка в опубликованном бакете |
| Chat | PostgreSQL, отдельная БД `chat_db`; Redis для pub/sub | `chat_rooms`, `chat_messages`, `chat_message_edits`, `outbox`; Redis не хранит историю |
| Analytics | ClickHouse, отдельная БД `analytics_db` | `event_dedup`, `webinar_metrics`, `recording_metrics`, сырые события с ограниченным сроком хранения |
| Notification | PostgreSQL, отдельная БД `notification_db` | `notifications`, `delivery_attempts`, `contact_projection`, `registration_projection`, `outbox` |
| Recording Search | OpenSearch, отдельный индекс `recordings_v1`; PostgreSQL, БД `search_control_db` | Производные поисковые документы; `consumer_checkpoints` и задания переиндексации в PostgreSQL |
| Identity / Quick Login | Keycloak, отдельная PostgreSQL БД `keycloak_db`; ключи подписи — Keycloak/KMS | Аккаунты, учётные данные, роли, SSO-сессии, контакты и `contact_outbox`. Только Keycloak и его Event Listener SPI изменяют эти данные |

Каждая PostgreSQL БД имеет отдельного технического пользователя; чужой сервис не читает её таблицы. БД разнесены логически, а для критичных сервисов — по независимым отказоустойчивым кластерам; конкретное число узлов определяется нагрузочным тестом. Kafka хранит события с ограниченным retention и не заменяет БД владельца. Ceph RGW — объектное хранилище только медиа, его 1024 ТБ физической ёмкости не включают PostgreSQL, OpenSearch и ClickHouse. CDN кеширует фрагменты и не является постоянным хранилищем. Исторические карточки Recording остаются в `recording_db` после удаления MP4. Производный индекс OpenSearch хранит лишь активные опубликованные записи.

Ниже **API** перечисляет публичные маршруты через Gateway, если не указан префикс `/internal`. Полный контракт операций, авторизации и поведения ошибок приведён в [матрице API](#полный-контракт-api).

## 1. Webinar Management

**Service:** Webinar Management.

**Responsibility:** создание и публикация вебинаров, расписание, отмена, профили спикеров и назначения спикеров. Инварианты времени и назначений проверяются внутри этого контекста. Управление спикерами не вызывает Broadcast или Search синхронно.

**Owned Data:** Webinar, Speaker, WebinarSpeaker, версии агрегатов и outbox в PostgreSQL `webinar_db` (`webinars`, `speakers`, `webinar_speakers`, `outbox`). Для потребителей публикуется снимок названия, расписания и спикеров. Проекции у потребителей не дают права редактировать оригинал.

**API:** `POST /webinars`, `GET /webinars/{id}`, `PATCH /webinars/{id}`, `POST /webinars/{id}/publish`, `POST /webinars/{id}/cancel`, `POST /speakers`, `GET /speakers/{id}`, `PATCH /speakers/{id}`, `PUT /webinars/{id}/speakers/{speakerId}`. Изменения требуют роли организатора; публичный вход в эфир требует только аккаунта.

**Dependencies:** ключи Identity для проверки токена и роли, собственная БД; доставка событий через брокер с outbox. Доступность потребителей не является условием коммита изменения. При остановке брокера события остаются в outbox, пока хватает его ёмкости.

**Communication:** HTTP; публикация WebinarPublished, WebinarUpdated, WebinarCancelled, SpeakerUpdated. Потребители: Registration, Broadcast, Recording, Chat, Notification; Analytics получает события вебинаров.

**Scalability:** несколько stateless API-экземпляров за балансировкой; кеш чтения с инвалидированием/TTL, реплики чтения для допустимо устаревающих данных. Решения об изменениях принимает primary; версия агрегата предотвращает потерю конкурентных изменений. Для отказоустойчивости — резервирование БД и разнесение экземпляров по доменам отказа.

## 2. Registration

**Service:** Registration.

**Responsibility:** добровольное сохранение интереса к вебинару и отмена. Регистрация используется для учёта интереса и напоминаний, не является билетом, не ограничивает места и не проверяется при входе в эфир.

**Owned Data:** Registration(userId, webinarId, status), уникальность пары userId/webinarId, собственный outbox в PostgreSQL `registration_db` (`registrations`, `outbox`). Локальная `webinar_projection` содержит статус, название и ownerId опубликованного/отменённого вебинара.

**API:** `PUT /webinars/{id}/registration`, `DELETE /webinars/{id}/registration`, `GET /me/registrations`; userId берётся из проверенного токена. Повтор PUT не создаёт вторую регистрацию.

**Dependencies:** ключи Identity, собственная БД и проекция Webinar Management. Пока событие нового вебинара не пришло, запись интереса может быть временно недоступна; это не мешает подключению к эфиру. Не выполняет синхронную проверку у Webinar Management на каждый запрос.

**Communication:** HTTP, подписка на WebinarPublished/Updated/Cancelled; публикация RegistrationCreated/Cancelled для Notification и Analytics.

**Scalability:** горизонтальные API-экземпляры; индекс по userId и webinarId; разбиение данных при подтверждённой необходимости. Ограничение пары обеспечивается БД, а не проверкой в памяти экземпляра. Сбой этого сервиса не блокирует Broadcast.

## 3. Broadcast

**Service:** Broadcast.

**Responsibility:** управление эфирной сессией и выдача короткоживущего разрешения на просмотр. Принимает команды старта/остановки организатора, хранит состояние и координирует медиаподсистему. Видеопакеты через этот API не передаются.

**Owned Data:** Broadcast, состояние, привязка к webinarId, mediaSessionId и origin, правила токенов медиадоступа, outbox в PostgreSQL `broadcast_db` (`broadcasts`, `webinar_projection`, `outbox`). Ключ подписи mediaToken — в KMS/Secret, не в БД. Локальная проекция расписания и отмен Webinar Management.

**API:** `POST /webinars/{id}/broadcasts`, `POST /broadcasts/{id}/start`, `POST /broadcasts/{id}/stop`, `GET /broadcasts/{id}`, `POST /broadcasts/{id}/join`. Join требует действующего аккаунта и доступного эфира, без Registration; возвращает playbackUrl и ограниченный по времени mediaToken.

**Dependencies:** ключи Identity; собственная БД; локальная проекция вебинара; управляющий API медиаподсистемы для start/stop. Join использует сохранённые параметры текущего эфира, без запроса к Search, Registration или Webinar Management. Сбой медиаподсистемы всё равно может остановить видео: изоляция не отменяет эту прямую зависимость.

**Communication:** HTTP; события WebinarPublished/Updated/Cancelled входят; BroadcastStarted/Ended выходят в Recording, Chat и Analytics. Команды медиаподсистеме идемпотентны по broadcastId; неопределённый исход команды разрешается сверкой состояния.

**Scalability:** независимо масштабируются API и медиадоставка. Состояние эфирных сессий вынесено из API-экземпляров, переходы сериализуются по broadcastId с контролем версии. Медиасессии распределяются по узлам; авария узла требует восстановления/переподключения, а не обещания бесшовного продолжения.

## 4. Recording

**Service:** Recording.

**Responsibility:** получение результата записи эфира, обработка и публикация одной версии 720p/30 fps, чтение карточек записей, удаление видео через 30 суток с момента публикации. Состояния: pending → processing → published → expired; при ошибке обработки — failed. Публикация выполняется только после проверки доступности финального объекта. Исторические метаданные остаются после удаления видео.

**Owned Data:** Recording, метаданные, версии, publishedAt, expiresAt, задания обработки/удаления, outbox в PostgreSQL `recording_db` (`recordings`, `processing_jobs`, `deletion_jobs`, `outbox`). Исходники лежат в Ceph RGW `recording-source`, финальные MP4 и обложки — в `recording-published`; их ключи записаны в `recordings`. Workers — отдельный масштабируемый контейнер внутри того же контекста и владельца, а не второй сервис-владелец.

**API:** `GET /recordings/{id}`, `GET /recordings?cursor=...`, `PATCH /recordings/{id}`, внутренний `GET /internal/recordings/snapshot?cursor=...` для восстановления индекса, `POST /internal/recordings/{id}/retry`. Команды изменения/повторной обработки требуют служебной или организаторской авторизации. Конкретная политика доступа к архиву определяется отдельно от аутентификации при входе в эфир. Для expired-карточки API возвращает состояние недоступности видео и не выдаёт ссылку на воспроизведение.

**Dependencies:** собственная БД и объектное хранилище, фоновые задания, управляющий API CDN для повторяемой очистки истёкших видео; события Broadcast и Webinar Management. Медиаисточник — объект, завершённый медиаподсистемой, а не синхронный запрос к уже остановленному API Broadcast.

**Communication:** HTTP; BroadcastEnded и внутренний MediaRecordingReady запускают обработку после получения обоих фактов; WebinarPublished/Updated и SpeakerUpdated обновляют локальные метаданные. RecordingPublished/Updated отправляются в Search, Analytics и Notification. RecordingExpired удаляет запись из активного индекса Search; уведомления об истечении срока не входят в обязательную доставку Notification. Завершение эфира не ждёт обработки видео.

**Scalability:** API чтения и пул обработки масштабируются независимо; объекты размещаются в пределах фиксированного бюджета хранения. Индексы/пагинация метаданных, кеш популярных карточек, CDN для файлов; workers ограничены доступными CPU и пропускной способностью хранения. Единственная опубликованная версия — H.264 720p/30 fps, видео 3 Мбит/с и аудио AAC 128 Кбит/с (суммарно 3,128 Мбит/с). Временные исходники удаляются после успешной обработки, опубликованное видео — через 30 суток. Object Store ограничен 1024 ТБ физической ёмкости: 20% резерв, коэффициент избыточности 1,5, 3% накладных расходов упаковки. При 20 000 получасовых записях в сутки 30-дневный архив содержит 600 000 файлов и занимает около 652,42 ТБ физически. Прирост и длительность — расчётные допущения; фактические байты и отложенное удаление контролируются отдельно. БД хранит до 20 млн исторических карточек, а не бинарные тела видео. Подробный [расчёт и lifecycle](ADR-001.md#расчёт-хранилища-и-срок-хранения) задаёт бюджет и порядок очистки CDN.

## 5. Chat

**Service:** Chat.

**Responsibility:** приём, хранение и рассылка сообщений в комнате эфира. Подключение требует аккаунта; недоступность чата не останавливает видео.

**Owned Data:** ChatMessage, room state, messageId, последовательность комнаты, версии и журнал правок в PostgreSQL `chat_db` (`chat_rooms`, `chat_messages`, `chat_message_edits`, `outbox`). Проекции Webinar и Broadcast определяют комнаты и их состояние. История хранится 90 суток после завершения эфира; Redis используется лишь для межузловой рассылки.

**API:** `GET /broadcasts/{id}/messages?after=...`, `POST /broadcasts/{id}/messages`, `PATCH /broadcasts/{id}/messages/{messageId}`, `DELETE /broadcasts/{id}/messages/{messageId}`, `POST /broadcasts/{id}/chat-ticket`, `WSS /chat?broadcastId=...&ticket=...`; WebSocket-команды `send`, `edit`, `delete` и события `message.created`, `message.edited`, `message.deleted`.

**Dependencies:** ключи Identity, собственная БД; события Webinar Management и Broadcast; внутренняя pub/sub-доставка между экземплярами для fan-out. При потере pub/sub история восстанавливается по messageId/roomSequence, клиенты переподключаются.

**Communication:** HTTP для истории, WebSocket для диалога; подписка на WebinarCancelled и BroadcastStarted/Ended; ChatMessagePosted для Analytics. Общего глобального порядка сообщений не обещается: порядок задаётся внутри комнаты, повтор клиента дедуплицируется по userId и clientMessageId.

**Scalability:** отдельный пул WebSocket-соединений, распределение комнат по владельцам и fan-out по участникам; контролируются соединения, входящие сообщения и число доставок, а не только HTTP RPS. Горячая комната требует отдельной обработки даже при общей нагрузке на тысячи вебинаров.

## 6. Analytics

**Service:** Analytics.

**Responsibility:** агрегаты посещений, просмотров и активности, отчёты организаторам с допустимой задержкой. Аналитика не принимает решения о доступе.

**Owned Data:** агрегаты, витрины, идентификаторы обработанных событий в ClickHouse `analytics_db` (`event_dedup`, `webinar_metrics`, `recording_metrics`). События из других контекстов — входные факты, а не редактируемые копии их источника истины.

**API:** `GET /analytics/webinars/{id}`, `GET /analytics/recordings/{id}`, внутренний `POST /internal/analytics/events` для батчей телеметрии с доверенных медиакомпонентов. Входящие батчи публикуются в брокер; ограничения частоты и авторизация обязательны.

**Dependencies:** брокер, собственное хранилище; события Webinar Management, Registration, Broadcast, Recording, Chat, медиателеметрия. Источники не ждут обработки аналитики.

**Communication:** HTTP для отчётов/приёма телеметрии; асинхронное потребление событий. Точность зависит от дедупликации, событий опоздания и политики восстановления, а не объявляется автоматически exactly-once.

**Scalability:** партиционирование по времени и предметным идентификаторам, отдельные пулы ingestion/aggregation/query; батчи и контроль lag. При сбое отчёты отстают; пользовательские эфиры продолжаются.

## 7. Notification

**Service:** Notification.

**Responsibility:** формирование и отправка уведомлений о событиях и изменениях, управление попытками доставки. Правила напоминаний — проектный вариант, не дополнительное условие входа в эфир.

**Owned Data:** Notification, задачи отправки, статусы, deduplicationKey и попытки в PostgreSQL `notification_db` (`notifications`, `delivery_attempts`, `contact_projection`, `registration_projection`, `outbox`). Контакт в проекции не становится собственностью Notification как источник истины.

**API:** `GET /me/notifications`, `GET /me/notifications/{id}`, `PATCH /me/notifications/{id}`, `GET/PUT /me/notification-preferences`, внутренний `POST /internal/notifications/{id}/retry`; задания создаются потреблением событий, пользователь не может произвольно отправлять сообщения другим аккаунтам.

**Dependencies:** брокер, собственная БД, **Amazon SES** для email; контакты Identity и события Webinar Management/Registration/Recording. Уведомления внутри приложения читаются из собственной БД. Push-канал в этой версии не проектируется. Никакого синхронного вызова Notification из join/start.

**Communication:** HTTP для просмотра, события для заданий; AWS SES API по HTTPS для email. `MessageId` SES фиксируется в `delivery_attempts`; результат отправки отслеживается через события доставки SES, публикуемые в Amazon SNS и принимаемые закрытым HTTPS endpoint Notification. Подтверждение приёма SES не означает прочтение письма. При тайм-ауте перед получением `MessageId` возможен дубль; событие-источник дедуплицируется по `eventId`, а повторы ограничиваются и журналируются.

**Scalability:** независимые workers по каналам, лимиты провайдера, backoff и DLQ; сбой канала не блокирует API вебинаров.

## 8. Recording Search

**Service:** Recording Search.

**Responsibility:** поиск записей по названию, описанию, спикерам, фильтрам даты/спикера. Результат содержит recordingId и минимальную карточку, не медиаданные. Расшифровка речи не индексируется в данном варианте.

**Owned Data:** производные документы и версии в OpenSearch `recordings_v1`; checkpoints и задания переиндексации в PostgreSQL `search_control_db`. Источник истины — `recording_db` сервиса Recording. Search не пишет в чужую БД и не редактирует видео.

**API:** `GET /search/recordings?q=...&speakerId=...&from=...&cursor=...`, внутренний `POST /internal/search/reindex` для администратора. Пользователь не может запустить полную переиндексацию.

**Dependencies:** собственный индекс, события RecordingPublished/Updated/Expired; API снимка Recording только для восстановления. Обычный поиск обслуживается локально, без обращения к Recording на каждый результат.

**Communication:** HTTP и асинхронные события. RecordingExpired удаляет документ из активной выдачи с контролем версии; восстановление индекса учитывает статус и expiresAt из Recording, не возвращая expired-записи в поиск. При отставании возможна устаревшая карточка; окончательное состояние пользователь получает у Recording по id. Поиск не является механизмом авторизации архива.

**Scalability:** независимые API/индексаторы и поисковые узлы, шарды и реплики, отдельный бюджет индексации; число шардов выбирается по размеру индекса и измерениям. Добавление места под видео не увеличивает автоматически поисковую производительность и наоборот.

## 9. Identity

**Service:** Identity.

**Responsibility:** Quick Login / SSO на Keycloak: аккаунты платформы, вход, выпуск и обновление токенов, контакты и роли; доверенный поставщик личности для остальных сервисов. Клиент использует Authorization Code + PKCE, прямой парольный grant выключен.

**Owned Data:** аккаунты, хеши паролей, SSO-сессии, роли, контакты и таблица `contact_outbox` — в `keycloak_db`; ключи подписи — в Keycloak/KMS. Пароли не передаются в события и не хранятся в открытом виде. `AccountContactUpdated` публикуется адаптером Keycloak Event Listener SPI через outbox/relay с гарантией повторной доставки.

**API:** стандартные OIDC-маршруты Keycloak `/realms/webinar-platform/protocol/openid-connect/auth`, `/token`, `/logout`, `/certs`, `/userinfo` и `/.well-known/openid-configuration`; управление профилем — Keycloak Account Console/Account API. Создание/блокировка пользователей и изменение ролей — только внутренний Keycloak Admin API. Подпись JWT асимметричная, публичные ключи доступны через JWKS.

**Dependencies:** собственная БД и ключи; внешних бизнес-сервисов для выдачи токена нет. Брокер нужен для доставки AccountContactUpdated в Notification, но не для каждой проверки действующего токена.

**Communication:** HTTPS для входа/ключей; событие AccountContactUpdated передаёт только необходимые контакты, с ограничением доступа потребителя. Политика срока хранения контактов требует отдельного решения.

**Scalability:** несколько экземпляров, резервирование БД и ключей, ограничение частоты входа и защита от перебора. Проверка подписи токенов распределена по потребителям; секретные ключи подписи Identity им не выдаются.

## Полный контракт API

Контракт описывает проектируемые операции; здесь нет работающей реализации. Все пути, кроме OIDC и `/internal`, имеют префикс `/api/v1` на Kong. `GET` возвращает `200`, создание — `201`, успешная команда без тела — `204`. Списки принимают `limit` (1–100) и непрозрачный `cursor`, возвращают `items` и `nextCursor`. Даты — UTC ISO 8601; идентификаторы — UUID. Изменяющие запросы с конкуренцией используют `If-Match` с версией ресурса и возвращают `412` при устаревшей версии. Повторяемые команды принимают `Idempotency-Key` (UUID); ключ уникален в пределах субъекта и операции. Ошибки представлены `application/problem+json` с `type`, `title`, `status`, `detail`, `requestId`; применяются `400` (валидация), `401` (нет/истёк токен), `403` (нет роли), `404` (не найдено или скрыто), `409` (конфликт состояния), `429` (лимит), `503` (зависимость недоступна). `userId` берётся только из JWT `sub`, не из тела запроса. Организатор может менять только свои вебинары; для служебных операций нужны отдельные service account и private ingress, недоступный из интернета.

### Webinar Management API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /webinars?status=&from=&to=&cursor=` | Любой пользователь | Карточки опубликованных вебинаров; организатор с `mine=true` видит свои черновики. |
| `POST /webinars` | Организатор | Создать draft: `title`, `description`, `startsAt`, `endsAt`; вернуть `id`, `version`. |
| `GET /webinars/{id}` | Любой/владелец | Карточка, расписание, статус, спикеры; draft виден владельцу. |
| `PATCH /webinars/{id}` | Владелец | Изменить название, описание, время в разрешённых состояниях; публикует `WebinarUpdated`. |
| `DELETE /webinars/{id}` | Владелец | Удалить только draft без эфиров; опубликованный вебинар отменяют командой cancel. |
| `POST /webinars/{id}/publish` | Владелец | Проверить обязательные поля и спикеров, перевести draft → published. |
| `POST /webinars/{id}/cancel` | Владелец | Перевести published → cancelled, указать `reason`, опубликовать событие. |
| `GET /speakers?cursor=` / `GET /speakers/{id}` | Любой | Список и профиль спикера. |
| `POST /speakers` / `PATCH /speakers/{id}` | Организатор | Создать/исправить имя, биографию, ссылку на аватар; обновить проекции событием. |
| `DELETE /speakers/{id}` | Владелец | Удалить только не назначенного на опубликованный вебинар спикера. |
| `PUT /webinars/{id}/speakers/{speakerId}` / `DELETE /webinars/{id}/speakers/{speakerId}` | Владелец | Назначить/снять спикера, поддержать инварианты публикации. |

### Registration API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `PUT /webinars/{id}/registration` | Аккаунт | Зафиксировать интерес текущего пользователя; повтор возвращает то же состояние. |
| `GET /webinars/{id}/registration` | Аккаунт | Статус интереса текущего пользователя. |
| `DELETE /webinars/{id}/registration` | Аккаунт | Отменить интерес, повторная отмена идемпотентна. |
| `GET /me/registrations?status=&cursor=` | Аккаунт | Собственные регистрации и снимки названий/дат. |
| `GET /webinars/{id}/registrations?cursor=` | Владелец вебинара | Список заинтересовавшихся для организатора; доступ проверяется по локальной проекции владельца. |

`registration_db.registrations` имеет уникальный ключ `(user_id, webinar_id)`; статус меняется между `active` и `cancelled`, запись не дублируется. Эта таблица не участвует в проверке `join`.

### Broadcast API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `POST /webinars/{id}/broadcasts` | Владелец вебинара | Создать запланированную эфирную сессию для опубликованного вебинара. |
| `GET /webinars/{id}/broadcasts?cursor=` / `GET /broadcasts/{id}` | Аккаунт | Список и состояние эфира без секретов ingest. |
| `DELETE /broadcasts/{id}` | Владелец | Удалить только ещё не запущенную сессию. |
| `POST /broadcasts/{id}/start` | Владелец | Запросить медиасессию, вернуть ingest URL/ключ только владельцу; переход planned → live идемпотентен. |
| `POST /broadcasts/{id}/stop` | Владелец | Остановить live; повтор не запускает новую обработку. |
| `POST /broadcasts/{id}/join` | Любой действующий аккаунт | При live вернуть `playbackUrl`, короткоживущий `mediaToken`, `expiresAt`; регистрация не проверяется. |

`join` проверяет JWT локально и живое состояние в `broadcast_db`. Недоступность Keycloak для новых входов влияет на получение нового токена, но действующий токен проверяется по кешированным JWKS. CDN проверяет подпись, `broadcastId`, аудиторию и срок медиатокена.

### Recording API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /recordings?webinarId=&status=&cursor=` / `GET /recordings/{id}` | Аккаунт | Исторические карточки из `recording_db`; `expired` содержит `mediaAvailable=false`. |
| `GET /recordings/{id}/playback` | Аккаунт | Только для `published` до `expiresAt`: короткоживущая подписанная CDN-ссылка. |
| `PATCH /recordings/{id}` | Владелец вебинара | Исправить разрешённые метаданные (`title`, `description`), увеличить версию, выпустить `RecordingUpdated`. |
| `DELETE /recordings/{id}/media` | Администратор | Досрочно истечь медиа и запустить повторяемое удаление; карточку сохранить. |
| `GET /internal/recordings/snapshot?cursor=&watermark=` | Search service account | Согласованный снимок для восстановления индекса; выдаёт статус, версию и `expiresAt`. |
| `POST /internal/recordings/{id}/retry` | Оператор | Повторить неуспешную обработку с тем же исходником, если он ещё существует. |

Ключи объектов `recording-source/{broadcastId}/source` и `recording-published/{recordingId}/video-720p.mp4` хранятся в `recording_db.recordings`; наружу путь бакета не выдаётся. Lifecycle удаляет источник после успешной публикации и финальный объект через 30 суток; БД и индекс не удаляют историческую карточку синхронно с файлом.

### Chat API и WebSocket

| Метод и путь / команда | Доступ | Действие и результат |
|---|---|---|
| `GET /broadcasts/{id}/messages?after=&limit=` | Аккаунт | История по `roomSequence` из `chat_db`, включая tombstone удалённых сообщений без текста. |
| `POST /broadcasts/{id}/messages` | Аккаунт | `{clientMessageId, text}`; вернуть `messageId`, `roomSequence`, `version=1`, `createdAt`. |
| `PATCH /broadcasts/{id}/messages/{messageId}` | Автор или модератор | `{text}` и `If-Match`; обновить текст, `editedAt`, версию; сохранить исходную запись и журнал правки. |
| `DELETE /broadcasts/{id}/messages/{messageId}` | Автор или модератор | Удалить текст логически: `deletedAt`, `deletedBy`, `text=null`; sequence не переиспользовать. |
| `POST /broadcasts/{id}/chat-ticket` | Аккаунт | По JWT выдать подписанный ticket на одну комнату, срок 30 секунд. |
| `WSS /chat?broadcastId={id}&ticket={ticket}` | Аккаунт | Подписка после проверки ticket; клиент передаёт `lastSequence` для догрузки пропусков. |
| WS `send`, `edit`, `delete` | Автор или модератор | Те же правила и операции, что у HTTP; `requestId` для ответа/ошибки. |
| WS `message.created`, `message.edited`, `message.deleted` | Подписчики комнаты | События с `messageId`, `roomSequence`, `version`; у `deleted` нет текста. |

Редактировать можно в течение 15 минут после отправки, автор может удалить своё сообщение в течение 24 часов; модератор — без этих окон. После завершения эфира новые сообщения и правки закрыты, модераторское удаление остаётся. Текст ограничен 2000 символами, HTML не исполняется. Уникальность `(room_id, user_id, client_message_id)` защищает от повторной отправки. Для `edit/delete` старой версии — `412`, для закрытой комнаты или окна — `409`, для чужого сообщения — `403`. `roomSequence` выдаётся транзакционно внутри комнаты; Redis рассылает события между WS-узлами, а потерянные сообщения добираются из PostgreSQL. История хранится 90 суток после завершения эфира; после очистки остаются только счётчики Analytics без текста.

### Analytics API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /analytics/webinars/{id}?from=&to=` | Владелец вебинара | Агрегаты регистраций, подключения, пиковых зрителей и сообщений с `asOf`. |
| `GET /analytics/recordings/{id}?from=&to=` | Владелец вебинара | Просмотры записи и средняя длительность с `asOf`. |
| `POST /internal/analytics/events` | Media/CDN service account | Батч `{eventId, occurredAt, type, entityId, value}`; размер и частота ограничены, дубли по `eventId` отбрасываются. |

Публичных операций изменения агрегатов нет. ClickHouse хранит агрегаты и краткоживущие сырые события; отчёты могут отставать и не используются для авторизации.

### Notification API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /me/notifications?unread=&cursor=` | Аккаунт | Свой inbox из `notification_db` с состоянием email и временем создания. |
| `GET /me/notifications/{id}` | Владелец | Детали собственного уведомления. |
| `PATCH /me/notifications/{id}` | Владелец | `{read:true}`; пометить прочитанным в приложении, не путать с прочтением email. |
| `GET /me/notification-preferences` / `PUT /me/notification-preferences` | Аккаунт | Получить/изменить согласие на необязательные email; обязательные системные сообщения выделены отдельно. |
| `POST /internal/notifications/{id}/retry` | Оператор | Повторить `failed` отправку с записью новой попытки. |

Задания создаются только из событий; произвольного публичного `POST /notifications` нет. Адрес берётся из `contact_projection` (источник — Keycloak), получатель не задаётся клиентом. Amazon SES принимает email через HTTPS; `notification_db.delivery_attempts` хранит `ses_message_id`, номер попытки и ответ. `POST /callbacks/ses` принимает подписанные уведомления Amazon SNS об успехе/ошибке доставки, проверяет подпись и `MessageId`; обычным пользователям этот путь недоступен. Отписка применяется перед отправкой. Для отказа SES используется backoff/DLQ, а основной API продолжает работать.

### Recording Search API

| Метод и путь | Доступ | Действие и результат |
|---|---|---|
| `GET /search/recordings?q=&speakerId=&from=&to=&cursor=` | Аккаунт | Ищет только `published` и ещё не истёкшие записи по заголовку, описанию, спикеру и датам. |
| `POST /internal/search/reindex` | Оператор | Создать задание восстановления из снимка Recording с watermark, вернуть `jobId`. |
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
| Keycloak Account API / Admin API | Аккаунт / оператор | Редактирование своего профиля / создание, блокировка и управление ролями; Admin API только во внутреннем сегменте. |

Клиент `web-client` — public PKCE client с точным списком redirect URI; сервисы — confidential clients. Роли `organizer`, `moderator`, `admin` задаются в realm и проверяются по JWT. Пароли и refresh token не попадают в Kafka или логи приложений. Контактные изменения проходят через Event Listener SPI в `AccountContactUpdated`; потребитель обновляет свою проекцию по версии.
