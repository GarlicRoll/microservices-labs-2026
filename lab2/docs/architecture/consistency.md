# Платный выпуск SSL/TLS-сертификата: данные и согласованность

## 1. Границы процесса

Операция состоит из создания заявки, подтверждения владения доменом, списания оплаты и выпуска сертификата. Certificate владеет заявкой и координирует Validation, Payment и Issuer. При окончательном отказе выпуска после списания выполняются полный возврат исходного платежа и закрытие заявки с сохранением истории.

Модель включает один домен, один CSR и одну оплату за фиксированный продукт. Сумма задаётся в минимальных денежных единицах вместе с валютой и не меняется в процессе. CSR содержит открытый ключ; закрытый ключ остаётся у заявителя. Продление, отзыв уже выпущенного сертификата, частичные возвраты и несколько продуктов требуют отдельных процессов.

Внешний платёжный провайдер и удостоверяющий центр (УЦ) не участвуют в общей SQL-транзакции. Внутренний положительный результат проверки домена — ограниченный по времени снимок; окончательное решение о выпуске принимает УЦ. Технический тайм-аут не определяет, произошло ли списание, выпуск или возврат.

## 2. Certificate

**Service:** Certificate.

**Responsibility:** принять заявку, зафиксировать domain/CSR/product/price, предоставить состояние, координировать Saga и управлять её таймерами. Оркестратор — компонент Certificate. Он выдаёт команды участникам, но не изменяет их бизнес-данные и не обращается напрямую к платёжному провайдеру или УЦ.

**Owned Data:** ProductPrice, PriceQuote, CertificateRequest, SagaInstance, SagaTransition, SagaTimer, сохранённый результат публичного Idempotency-Key, inbox/outbox. Хранилище — PostgreSQL `certificate_db`. Ссылки validationAttemptId, paymentId и issuanceId и копии подтверждённых результатов используются для принятия следующего решения; владельцы исходных фактов остаются прежними.

**API:** `POST /certificate-quotes`, `POST /certificate-requests`, `GET /certificate-requests/{requestId}`, `POST /certificate-requests/{requestId}/challenge`, `GET /certificate-requests/{requestId}/challenge`, `POST /certificate-requests/{requestId}/validation-attempts`, `GET /certificate-requests/{requestId}/certificate`. Заявитель видит только свои заявки. Выдача готового сертификата возможна в ISSUED; pending/reconciling возвращаются как состояния процесса, а не как успешное завершение.

**Dependencies:** собственная БД, брокер команд/результатов; внутренний API Validation для подготовки и чтения challenge. Создание challenge не списывает деньги; его технический сбой оставляет заявку в CREATED и допускает безопасный повтор. Ключ доступа к платёжному провайдеру и учётная запись УЦ у Certificate отсутствуют.

**Communication:** HTTPS/JSON для клиента, команды и результаты через Kafka. Обновление состояния Saga, запись inbox, таймера и следующей команды в outbox выполняются одной локальной транзакцией. `CloseRequest` исполняется локально; `RequestClosed` публикует итог.

Несколько экземпляров обрабатывают разные заявки параллельно. Для одной заявки используются версия Saga и блокировка строки; восстановление не требует запуска всей цепочки заново. Деньги и сертификаты не создаются повторно при рестарте оркестратора.

## 3. Validation

**Service:** Validation.

**Responsibility:** создать DNS TXT challenge, провести проверку и сохранить отчёт каждой попытки. Допустимые результаты — положительный или отрицательный отчёт; временная ошибка резолвера хранится отдельно от установленного несовпадения DNS. Повторная бизнес-проверка может дать другой результат.

**Owned Data:** DomainChallenge, ValidationAttempt, ValidationReport, inbox/outbox в PostgreSQL `validation_db`. Отчёт содержит requestId, domain, csrHash, challengeVersion, validationAttemptId, result, checkedAt, validUntil и evidence. Сохранённый результат попытки неизменяем; новая проверка создаёт другую попытку.

**API:** служебные `PUT /internal/challenges/{requestId}`, `GET /internal/challenges/{requestId}`, `GET /internal/validation-attempts/{validationAttemptId}`. PUT идемпотентен для неизменных параметров заявки; ротация challenge имеет новую версию. `ValidateDomain` передаётся командой и содержит ожидаемую версию challenge и идентификатор попытки.

**Dependencies:** собственная БД, брокер, DNS-резолверы. Конкретный способ подтверждения выбран как DNS TXT; формат доказательств, принимаемый реальным УЦ, определяется интеграционным контрактом. Внутренний challenge не объявляется универсальной заменой проверки УЦ.

**Communication:** внутренний HTTPS API для challenge/отчёта; `DomainValidated` и `DomainValidationFailed` через Kafka. Отчёт и событие в outbox фиксируются вместе. Повтор той же команды возвращает сохранённый результат, не перечитывая DNS как новую попытку.

Workers распределяются по validationAttemptId. Незавершённая попытка подхватывается после восстановления; до сохранённого положительного отчёта оплата не начинается. Длительность действия отчёта задаётся политикой `T_validation`.

## 4. Payment

**Service:** Payment.

**Responsibility:** выполнить списание, установить его исход, вернуть исходную сумму и хранить финансовый журнал. Оплата — реальное списание до выпуска; авторизационный холд в этом процессе не используется. Payment единолично подтверждает CAPTURED/DECLINED и REFUNDED, включая результаты фоновой сверки.

**Owned Data:** Payment, PaymentOperation типа CAPTURE/REFUND, providerOperationId, ключи идемпотентности, фиксированные amount/currency, результаты сверки, inbox/outbox в PostgreSQL `payment_db`. Полные реквизиты карты не хранятся: используется токенизированная paymentMethodRef.

**API:** служебные `GET /internal/payments/{paymentId}`, `GET /internal/payment-operations/{operationId}`, `POST /internal/payment-operations/{operationId}/reconcile`; `POST /integrations/payment/webhooks` принимает проверяемые события провайдера. Команды `CapturePayment` и `RefundPayment` приходят через брокер, а не через публичный API заявителя.

**Dependencies:** собственная БД, брокер и защищённый API провайдера. От провайдера требуются устойчивый бизнес-ключ операции, безопасная защита от дубля и проверяемые состояния processing/успех/окончательный отказ. Отдельно проверяются сроки поддержки идемпотентности и значение ответа «операция не найдена». Если безопасно установить исход невозможно, автоматический новый финансовый эффект не запускается.

**Communication:** команды/результаты через Kafka, HTTPS к провайдеру, webhook и периодическая сверка. Сначала сохраняется operation intent, затем выполняется внешний вызов с тем же ключом, после чего результат и outbox фиксируются в новой локальной транзакции. Открытая SQL-транзакция не удерживается во время сетевого вызова.

Операции одной заявки сериализуются. Неизвестный ответ создаёт состояние UNKNOWN/RECONCILING, а не DECLINED. Подтверждённое списание, требующее возврата, остаётся историческим фактом после REFUNDED; записи не удаляются ради видимости отката.

## 5. Issuer

**Service:** Issuer.

**Responsibility:** отправить оплаченный запрос в УЦ, сохранить заказ выпуска и получить сертификат либо окончательный отказ. Перед первым внешним вызовом проверить совпадение requestId/domain/csrHash и свежесть принятого отчёта. Если внешний заказ уже мог быть создан, сначала установить его исход.

**Owned Data:** IssuanceRequest, CAOperation, caOrderId, validationAttemptId/report snapshot, csrHash, certificateRef/chain, причина отказа, результаты сверки и inbox/outbox в PostgreSQL `issuer_db`. Выданный сертификат принадлежит Issuer; Certificate хранит ссылку и проекцию его состояния.

**API:** служебные `GET /internal/issuances/{issuanceId}`, `GET /internal/issuances/{issuanceId}/certificate`, `POST /internal/issuances/{issuanceId}/reconcile`, `POST /integrations/ca/webhooks`. `IssueCertificate` поступает через брокер. Окончательный отказ и результат «выпуск ещё выполняется» имеют разные коды.

**Dependencies:** собственная БД, брокер, защищённый API УЦ. Для заказа нужен устойчивый client reference и защита от повторного выпуска либо безопасная сверка по нему. Если УЦ не гарантирует окончательность отказа или отсутствие заказа, Issuer не разрешает автоматическую компенсацию по одному тайм-ауту.

**Communication:** Kafka для команд/результатов, HTTPS к УЦ и проверяемые callbacks. Порядок работы с внешним эффектом такой же, как у Payment: intent → внешний вызов → сохранённый результат + outbox. Владелец заказа сам выполняет сверку.

ISSUED, REJECTED и UNKNOWN различаются. Возврат денег сам по себе не отзывает сертификат. Успешный сертификат и неразрешённый запрос выпуска блокируют автоматическую ветку возврата.

Каждый сервис имеет отдельного технического пользователя БД. Сервисы не читают чужие таблицы и не используют межсервисные SQL JOIN, FK или общую распределённую транзакцию. Копии фактов у оркестратора и участников — проекции с указанием источника и версии.

## 6. Данные и контракты

### 6.1. Структуры и ключи хранения

| БД / таблица | Основные поля | Ключи и ограничения |
|---|---|---|
| certificate_db.product_prices | product_id, price_version, amount, currency | PK product_id; версия монотонно растёт при каждом изменении; блокировка этой строки сериализует изменение тарифа и принятие quote |
| certificate_db.price_quotes | quote_id, owner_id, product_id, price_version, amount, currency, valid_until, accepted_request_id, accepted_at | PK quote_id; snapshot неизменяем; UNIQUE accepted_request_id; одно предложение принимается не более чем одной заявкой |
| certificate_db.requests | request_id, owner_id, domain, csr_hash, csr_ref, product_id, quote_id, price_version, amount, currency, payment_method_ref, status, outcome | PK request_id; индекс (owner_id, created_at); параметры неизменны с создания заявки |
| certificate_db.sagas | saga_id, request_id, state, version, current_step, validation_attempt_id, payment_id, issuance_id, deadline_at | PK saga_id; UNIQUE request_id; optimistic locking version; ссылки на чужие данные без межсервисных FK |
| certificate_db.saga_transitions | saga_id, transition_no, from_state, to_state, source_event_id, reason, occurred_at | PK (saga_id, transition_no); журнал не переписывается |
| certificate_db.saga_timers | saga_id, timer_type, expected_version, due_at, status | UNIQUE (saga_id, timer_type, expected_version); индекс (status, due_at) |
| certificate_db.api_idempotency | owner_id, route, key, payload_hash, response, request_id | UNIQUE (owner_id, route, key); другой payload под тем же ключом — конфликт |
| validation_db.challenges | challenge_id, request_id, domain, csr_hash, challenge_version, txt_name, txt_value, expires_at | UNIQUE (request_id, challenge_version); актуальная версия известна Certificate |
| validation_db.validation_attempts | validation_attempt_id, request_id, challenge_version, command_id, status, checked_at, valid_until, result, evidence | PK validation_attempt_id; UNIQUE command_id; индекс (request_id, created_at); завершённый отчёт неизменяем |
| payment_db.payments | payment_id, request_id, amount, currency, capture_status, refund_status | PK payment_id; UNIQUE request_id; суммы хранятся целыми минимальными единицами |
| payment_db.payment_operations | operation_id, payment_id, kind, operation_key, provider_operation_id, status, payload_hash, next_check_at, result | UNIQUE operation_key; UNIQUE (payment_id, kind) для одной CAPTURE и одного полного REFUND; индекс (status, next_check_at) |
| issuer_db.issuance_requests | issuance_id, request_id, domain, csr_hash, validation_attempt_id, validation_snapshot, payment_id, status, certificate_ref | PK issuance_id; UNIQUE request_id; совпадение domain/CSR с исходной заявкой |
| issuer_db.ca_operations | operation_id, issuance_id, operation_key, ca_order_id, status, call_started_at, next_check_at, result | UNIQUE operation_key; UNIQUE issuance_id; индекс (status, next_check_at) |
| Каждая БД: inbox | message_id, command_key, payload_hash, status, result, processed_at | UNIQUE message_id; логический ключ не допускает повторного бизнес-эффекта при новом transport messageId |
| Каждая БД: outbox | event_id, aggregate_id, aggregate_version, message_type, payload, status, next_attempt_at | PK event_id; индекс (status, next_attempt_at); транзакция с изменением владельца |

UNIQUE request_id у Payment/Issuer относится к одному процессу и неизменным параметрам. Повторный заказ после окончательного закрытия создаётся новой заявкой. Таблицы `sagas` и `requests` находятся в одной БД Certificate: переход и клиентское состояние меняются атомарно.

### 6.2. Основные HTTP API

| Метод и маршрут | Вход / результат | Условия и повтор |
|---|---|---|
| POST /certificate-quotes | productId; 201 с quoteId, productId, priceVersion, amount, currency, quoteValidUntil | Авторизованный ownerId; сервер сохраняет неизменяемое предложение текущего тарифа, не создавая заявку/Saga. Новый вызов может выдать другое предложение |
| POST /certificate-requests | domain, CSR, productId, paymentMethodRef, quoteId и явно принятые priceVersion/amount/currency; 202 с requestId, sagaId, CREATED, acceptedPrice | Idempotency-Key обязателен; повтор сначала читает сохранённый ответ. Новый запрос атомарно принимает актуальный quote; 409 PRICE_CHANGED / QUOTE_EXPIRED без Saga; другой payload с тем же ключом — 409 IDEMPOTENCY_CONFLICT |
| GET /certificate-requests/{requestId} | status, outcome, currentStep, nextAction, references, acceptedPrice | Проверка ownerId; возвращается локально сохранённая стадия, в том числе RECONCILING |
| POST /certificate-requests/{requestId}/challenge | 200 с challengeVersion, TXT-параметрами и сроком | Только до начала оплаты; Certificate вызывает идемпотентный PUT Validation; при техническом сбое 503 и безопасный повтор |
| GET /certificate-requests/{requestId}/challenge | Параметры уже подготовленного challenge | Чтение через API владельца Validation; отсутствие challenge — 404, без скрытого создания при GET |
| POST /certificate-requests/{requestId}/validation-attempts | expectedChallengeVersion; 202 с validationAttemptId | Только CREATED/REVALIDATION_REQUIRED до deadline; Idempotency-Key фиксирует одну попытку, новый ключ создаёт новую бизнес-попытку |
| GET /certificate-requests/{requestId}/certificate | Сертификат/цепочка или защищённая ссылка | Только ISSUED и ownerId; для незавершённой/закрытой заявки 409 с её состоянием |
| PUT /internal/challenges/{requestId} | domain, csrHash, challengeVersion; параметры challenge | Вызывает Certificate с сервисной аутентификацией; существующий неизменный challenge возвращается повторно |
| GET /internal/validation-attempts/{validationAttemptId} | Неизменяемый отчёт | Чтение результата без повторной DNS-проверки |
| GET /internal/payments/{paymentId} | Подтверждённое/неизвестное состояние Capture/Refund | Диагностика и сверка проекции, не запись в чужую БД |
| POST /internal/payment-operations/{operationId}/reconcile | 202, сигнал существующей задаче сверки | Операционный доступ; не создаёт новое списание/возврат |
| GET /internal/issuances/{issuanceId} | Статус заказа и certificateRef | Подтверждённый REJECTED отличен от UNKNOWN/PROCESSING |
| POST /internal/issuances/{issuanceId}/reconcile | 202, сигнал сверки того же заказа | Не создаёт новый CA order |
| POST /integrations/payment/webhooks; POST /integrations/ca/webhooks | Подтверждение приёма проверяемого внешнего события | Проверка подлинности, дедупликация externalEventId; дальнейшая фиксация владельцем операции |

Служебные GET операций и сертификата у Issuer обслуживают диагностику/доставку результата, указанные в описаниях сервисов. Публичный клиент не отправляет CapturePayment, IssueCertificate или RefundPayment самостоятельно. Внутренние API и топики защищены сервисной аутентификацией и разграничением прав; счёт и CSR других заявителей недоступны.

### 6.2.1. Согласование и фиксация цены

Certificate владеет тарифами и предложениями; отдельный сервис цены не требуется. `POST /certificate-quotes` читает согласованный snapshot одной версии тарифа и сохраняет quote, привязанный к ownerId и productId. В ответе сумма указана целым числом минимальных денежных единиц. Клиент показывает сумму, валюту и срок действия и передаёт явное согласие через поля создания заявки. Переданное клиентом число не становится источником цены: оно должно совпасть с сохранённым предложением.

Создание заявки выполняется в следующем порядке:

1. Certificate сериализует обработку `(ownerId, route, Idempotency-Key)` и сравнивает payloadHash. Если ответ уже сохранён, возвращает его **до проверки текущего тарифа и срока quote**; изменённый payload даёт IDEMPOTENCY_CONFLICT. Это относится и к сохранённому бизнес-отказу. Откатившаяся техническая транзакция без ответа допускает повтор с тем же ключом.
2. Для нового ключа одной SQL-транзакцией блокируются строка текущего тарифа, затем quote; обновление тарифа использует ту же блокировку строки. Проверяются владелец, продукт, отсутствие прежнего принятия, совпадение подтверждённых версии/суммы/валюты и срок `quoteValidUntil` по серверному времени на момент принятия. Чужое или недоступное предложение даёт 404 без раскрытия содержимого; неверный продукт/подтверждённая версия/сумма/валюта дают 409 QUOTE_MISMATCH, уже принятый quote под другим ключом — 409 QUOTE_ALREADY_ACCEPTED.
3. Если предложение истекло, сохраняется ответ 409 QUOTE_EXPIRED; если ещё действует, но текущая priceVersion другая — 409 PRICE_CHANGED. При одновременных причинах приоритет у QUOTE_EXPIRED. При этих отказах **заявка, Saga, Capture и Issue intents не создаются**. Возвращаются код и необходимость получить новое предложение; автоматического согласия на новую сумму нет.
4. Если проверки успешны, в той же транзакции фиксируются принятие quote, неизменяемые параметры заявки, CREATED, Saga, deadline и ответ 202. `acceptedPrice` содержит quoteId, priceVersion, amount, currency и acceptedAt. Гонка с тарифом имеет один порядок: тариф изменился первым — отказ; принятие произошло первым — заявка сохраняет старую цену. Даже возврат тарифа к прежнему числу создаёт новую версию.
5. После отказа клиент получает новый quote, показывает его и только после нового согласия создаёт заявку с **новым Idempotency-Key**. Повтор успешного старого ключа возвращает прежний requestId и acceptedPrice, даже если quote уже истёк или тариф изменился. Один quote нельзя повторно принять в другую заявку.

Цена фиксируется **с создания заявки**, включая ожидание DNS и оплаты. Истечение принятого quote и изменение тарифа после этой точки не меняют активную Saga и не являются поводом для возврата. Срок жизни процесса ограничен `T_saga`, а не оставшимся сроком предложения. Изменение domain/CSR/product/price требует новой заявки; принятый snapshot не редактируется. Payment получает amount/currency из заявки, не перечитывает текущий тариф; полный Refund использует сумму/валюту исходного Capture. Проверка свежести ValidationReport остаётся отдельным guard и не заменяется проверкой quote.

Пример: quote содержит 150000 RUB (1500 рублей), новая версия тарифа — 200000 RUB (2000 рублей). До принятия старое предложение отклоняется. После принятия списывается 150000, даже если тариф обновился во время обращения к провайдеру; при окончательном отказе выпуска возвращается также 150000. Подробный разбор — [F07](failure-scenarios.md#8-f07--цена-изменилась-при-покупке).

### 6.3. Команды и результаты

| Команда | Отправитель → исполнитель | Данные | Результаты |
|---|---|---|---|
| ValidateDomain | Certificate → Validation | requestId, validationAttemptId, domain, csrHash, challengeVersion | DomainValidated: report snapshot; DomainValidationFailed: причина и попытка |
| CapturePayment | Certificate → Payment | paymentId, requestId, amount, currency, paymentMethodRef, capture key | PaymentCaptured, PaymentDeclined, PaymentOutcomeUnknown |
| IssueCertificate | Certificate → Issuer | issuanceId, requestId, paymentId, domain, CSR reference/hash, validationAttemptId, report snapshot, issue key | CertificateIssued, CertificateRejected, IssuanceOutcomeUnknown |
| RefundPayment | Certificate → Payment | paymentId, requestId, originalCaptureReference, originalAmount/currency, refund key | PaymentRefunded, RefundFailed, RefundOutcomeUnknown |
| CloseRequest | Локальная операция Certificate | requestId, expectedSagaVersion, outcome, reason, references | RequestClosed; повтор читает сохранённый итог |

Цена/валюта и параметры заявки неизменны для этих ключей. PaymentCaptured содержит paymentId и provider reference; PaymentRefunded — тот же paymentId, сумму/валюту и refund reference; CertificateIssued — issuanceId, caOrderId и certificateRef. CertificateRejected содержит типизированную причину и флаг установленного окончательного исхода без возможного последующего выпуска. Неопределённость не маскируется отказом.

Минимальный конверт события:

```json
{
  "eventId": "evt-014",
  "commandId": "cmd-capture-req-450",
  "sagaId": "saga-450",
  "requestId": "req-450",
  "step": "CAPTURE",
  "attempt": 1,
  "type": "PaymentCaptured",
  "schemaVersion": 1,
  "aggregateVersion": 3,
  "occurredAt": "2026-12-27T12:00:00Z",
  "payload": {
    "paymentId": "pay-450",
    "amount": 150000,
    "currency": "RUB",
    "providerOperationId": "provider-capture-ref"
  }
}
```

Сумма — пример формата, не тариф. В команде используется commandId, в результате — отдельный eventId со ссылкой на commandId. schemaVersion описывает формат, aggregateVersion — версию источника истины; attempt идентифицирует бизнес-попытку, а не номер сетевого retry. validationAttemptId явно присутствует в сообщениях проверки/выпуска.

Команды и результаты логически разделены по владельцам/назначению; partition key — requestId. Это упорядочивает сообщения внутри конкретной партиции/топика, но не создаёт глобального порядка между топиками и внешними callbacks. Получатель проверяет ожидаемый шаг и связывает результат с существующей командой. Каждое принятие шага, обновление его данных и запись outbox происходят в локальной транзакции.

### 6.4. Контракты внешних эффектов

Провайдер и УЦ должны позволять связать внешний эффект с устойчивым ключом, получить его статус и отличить окончательный отказ от продолжающейся операции. Для автоматического повтора создания нужны идемпотентный create либо атомарная уникальность client reference; один поиск с eventual consistency не защищает от дубля при гонке.

Если ответ «не найдено» ещё допускает появление ранее принятой операции, исход остаётся неизвестным. Повтор возможен только в пределах подтверждённого внешнего контракта и с тем же ключом. После истечения окна внешней идемпотентности либо при отсутствии безопасного механизма применяется сверка/ручная обработка без нового автоматического эффекта. Названия конкретных провайдера и УЦ здесь не фиксируются; их возможности проверяются до реальной интеграции.

## 7. Saga и переходы состояний

### 7.1. Основной путь и инварианты

После атомарного принятия quote Certificate сохраняет заявку и Saga в CREATED. Заявитель получает challenge, размещает TXT и запускает попытку. Успешная последовательность: ValidateDomain → DomainValidated → CapturePayment → PaymentCaptured → IssueCertificate → CertificateIssued → ISSUED. Создание заявки и каждый переход фиксируются до ответа/публикации следующей команды.

| ID | Инвариант |
|---|---|
| I01 | domain, csrHash, product, amount/currency неизменны с создания заявки; чужой результат не подставляется в заявку |
| I02 | CapturePayment выдаётся после действующего положительного отчёта текущей validationAttemptId |
| I03 | Первый внешний заказ УЦ требует подтверждённой оплаты и действующего отчёта, связанного с теми же requestId/domain/CSR |
| I04 | На заявку не более одного логического успешного списания, одного логического выпуска и одного полного возврата; транспорт может доставлять сообщения многократно |
| I05 | ISSUED означает подтверждённый выпуск и оплату без запущенной/подтверждённой компенсации |
| I06 | CLOSED/REFUNDED требует подтверждённого полного возврата и отсутствия неразрешённого или успешного выпуска; CLOSED/UNPAID — установленного отсутствия списания |
| I07 | Неизвестный исход не трактуется как отказ или отсутствие эффекта; он остаётся на сверке либо ручной обработке |
| I08 | Результат применяется только к ожидаемой команде/попытке; дубли и устаревшие сообщения не открывают завершённую заявку |
| I09 | Новая DNS-проверка имеет новую попытку и может отличаться от предыдущей; сохранённый отчёт не переписывается повтором команды |
| I10 | Заявка создаётся только при явном принятии действующего quote текущей версии; отказ проверки цены не создаёт Saga или финансовых intent. После принятия Capture и полный Refund сохраняют исходную сумму/валюту |

### 7.2. Таблица переходов

Во всех строках изменение `requests.status`, версии Saga, запись inbox/журнала и следующего outbox/таймера — одна транзакция Certificate. Факты Capture/Refund/Issue приходят только от владельцев Payment/Issuer. Локальные действия DispatchCapture, DispatchIssue и DispatchRefund — решения оркестратора, а не дополнительные внешние сервисы.

| Из состояния | Событие / условие | В состояние | Действие и guard |
|---|---|---|---|
| Нет заявки | CreateRequest | CREATED | Зафиксировать параметры, api idempotency, Saga и deadline; повтор возвращает тот же requestId |
| CREATED | StartValidation | VALIDATING | Challenge подготовлен; записать validationAttemptId и ValidateDomain в outbox |
| VALIDATING | DomainValidated | VALIDATED | Совпали команда, попытка и параметры, отчёт действителен; сохранить снимок |
| VALIDATING | DomainValidationFailed | REVALIDATION_REQUIRED | Отрицательный отчёт текущей попытки; до deadline разрешена новая попытка |
| REVALIDATION_REQUIRED | StartValidation | VALIDATING | Новый validationAttemptId; отсутствие начатой оплаты; новая команда |
| VALIDATED | ValidationExpired | REVALIDATION_REQUIRED | Списания/intent ещё нет; старый отчёт не используется |
| CREATED / VALIDATING / REVALIDATION_REQUIRED / VALIDATED | ProcessDeadline | CLOSING | Финансовая команда ещё не зафиксирована; outcome=UNPAID |
| VALIDATED | DispatchCapture | PAYMENT_PENDING | Ещё действующий отчёт; создать paymentId и CapturePayment с постоянным capture key |
| PAYMENT_PENDING | PaymentOutcomeUnknown / WaitTimeout | PAYMENT_RECONCILING | Не объявлять списание отсутствующим; сохранить таймер сверки того же платежа |
| PAYMENT_PENDING / PAYMENT_RECONCILING | PaymentCaptured | PAID | Подтверждены originalAmount/currency и paymentId |
| PAYMENT_PENDING / PAYMENT_RECONCILING | PaymentDeclined | CLOSING | Установлен окончательный отказ без списания; outcome=UNPAID |
| PAID | DispatchIssue | ISSUANCE_PENDING | Отчёт ещё действителен; создать issuanceId и IssueCertificate в outbox |
| PAID | ValidationExpired | REFUND_PENDING | Команда IssueCertificate ещё не фиксировалась; внешнего заказа точно нет; причина VALIDATION_EXPIRED |
| ISSUANCE_PENDING | IssuanceOutcomeUnknown / WaitTimeout | ISSUANCE_RECONCILING | Issuer сверяет тот же CA order; возврат и новый заказ запрещены |
| ISSUANCE_PENDING / ISSUANCE_RECONCILING | CertificateIssued | ISSUED | Совпадают issuanceId/domain/CSR; нет запущенного возврата; сохранить certificateRef |
| ISSUANCE_PENDING / ISSUANCE_RECONCILING | CertificateRejected | REFUND_PENDING | Только установленный окончательный отказ без возможного последующего выпуска |
| REFUND_PENDING | DispatchRefund | REFUND_PENDING | Записать RefundPayment с исходным paymentId/суммой и постоянным refund key; повтор безопасен |
| REFUND_PENDING | RefundOutcomeUnknown / WaitTimeout / retryable RefundFailed | REFUND_RECONCILING | Проверить исход той же операции; без автоматического закрытия |
| REFUND_PENDING / REFUND_RECONCILING | PaymentRefunded | CLOSING | Подтверждена полная исходная сумма/валюта; outcome=REFUNDED |
| PAYMENT_RECONCILING / ISSUANCE_RECONCILING / REFUND_RECONCILING | ProcessDeadline / UnsafeRetry | MANUAL_REVIEW | Сохранить blockedStep, ссылки и неразрешённые эффекты; истечение deadline не отменяет деньги/заказ |
| REFUND_PENDING / REFUND_RECONCILING | NonRetryableRefundFailure | MANUAL_REVIEW | Требуется исправление/операционное решение; возврат не отмечается выполненным |
| CLOSING | CloseRequest | CLOSED | Проверить guard outcome; локально сохранить причину, журнал и RequestClosed |
| MANUAL_REVIEW, blockedStep=CAPTURE | Проверенный PaymentCaptured / PaymentDeclined | PAID / CLOSING | Результат владельца для той же операции, а не ручная установка чужого финансового факта |
| MANUAL_REVIEW, blockedStep=ISSUE | Проверенный CertificateIssued / CertificateRejected | ISSUED / REFUND_PENDING | Доказан итог того же CA order; сохраняются обычные guards |
| MANUAL_REVIEW, blockedStep=REFUND | Проверенный PaymentRefunded | CLOSING | Закрытие только после полного возврата |
| MANUAL_REVIEW, blockedStep=REFUND | RecoveryApproved | REFUND_PENDING | Оператор устранил известную причину; владелец подтвердил безопасность повтора с прежним ключом и отсутствие выполненного возврата |
| Любое состояние | Уже обработанный eventId / устаревший результат | То же состояние | Дедупликация или аудит без повторного бизнес-эффекта |

Отрицательная проверка и истечение её отчёта имеют разные причины, хотя обе допускают новую попытку до оплаты. ProcessDeadline в PAYMENT_PENDING/ISSUANCE_PENDING/REFUND_PENDING сначала переводит в соответствующую RECONCILING-стадию: отсутствие ответа не доказывает отсутствие внешнего эффекта. Технический таймер ожидания и общий deadline процесса хранятся отдельно.

ISSUED и CLOSED — терминальные бизнес-состояния; MANUAL_REVIEW — незавершённое исключение. Дубли терминальных результатов читают прежний итог. Противоречащий новому факту окончательный внешний статус означает нарушение контракта интеграции и отдельный инцидент, а не автоматическое открытие закрытой Saga или возврат по уже выданному сертификату.

После записи IssueCertificate в outbox заказ считается потенциально находящимся в обработке, даже без подтверждения доставки. Истечение Validation после этой точки не запускает возврат до результата Issuer. Перед первым внешним вызовом Issuer повторно проверяет validUntil и binding; при истечении без начатого внешнего вызова возвращает окончательный CertificateRejected с reason=VALIDATION_EXPIRED и доказанным отсутствием заказа. Если call intent уже мог исполниться, сначала выполняется сверка.

### 7.3. Фиксация и восстановление оркестратора

Обработчик блокирует строку Saga либо проверяет expectedVersion, сверяет входное сообщение и применяет ровно один допустимый переход. Обновление клиентского статуса не отделяется от outbox следующей команды. Две копии Certificate не могут независимо провести переход PAID в два заказа выпуска.

Таймер сохраняет sagaId, тип, dueAt и expectedVersion. Просроченный таймер для старой версии становится безопасным no-op; актуальный переводит в сверку или закрывает только достоверно неоплаченную заявку. После рестарта workers читают открытые Saga и due-таймеры, а relay досылает outbox. Старт с CREATED заново и обнуление платежных ссылок не используются.

## 8. Компенсирующие операции

| Прямое действие | Компенсация | Ограничение |
|---|---|---|
| CreateRequest | CloseRequest с причиной | История и связи сохраняются, заявка не удаляется |
| ValidateDomain | Закрытие процесса/истечение challenge | Отчёт остаётся аудиторским фактом; DNS заявителя сервисы не удаляют |
| CapturePayment | RefundPayment(originalPaymentId, originalAmount, originalCurrency) | Только подтверждённый Capture; полный возврат, не новый несвязанный перевод |
| IssueCertificate | До подтверждённого выпуска: сверка и при окончательном отказе возврат оплаты | Выданный сертификат не отменяется возвратом. Отзыв сертификата — отдельный процесс |

Основная отказная цепочка:

```text
PaymentCaptured
  -> IssueCertificate
  -> CertificateRejected (final, no possible later issue)
  -> REFUND_PENDING
  -> RefundPayment(paymentId, originalAmount, originalCurrency)
  -> PaymentRefunded
  -> CLOSING
  -> CloseRequest(outcome=REFUNDED)
  -> CLOSED
```

RefundPayment проверяет, что исходный платёж существует, Capture подтверждён, сумма/валюта совпадают, а полный возврат не выполнен ранее. Ключ `refund:{paymentId}:full` однозначен для операции. Повтор возвращает её сохранённый результат либо состояние сверки; он не создаёт второй refund. Локальный intent и внешняя идемпотентность вместе защищают от промежутка «провайдер вернул деньги, Payment упал».

RefundFailed не означает, что компенсация завершена. Временный сбой допускает ограниченный retry в рамках контракта провайдера и того же ключа. UNKNOWN требует сверки. Окончательный отказ возврата, истечение окна безопасного повтора или невозможность подтвердить результат приводят к MANUAL_REVIEW. Заявителю показывается незавершённая компенсация; CLOSED/REFUNDED до подтверждения запрещён.

CloseRequest — локальная идемпотентная транзакция Certificate. Для outcome=UNPAID должны быть исключены успешное/неизвестное списание и неразрешённый capture intent; для outcome=REFUNDED нужны подтверждённый полный возврат и окончательно исключённый выпуск. Сохраняются outcome, reason, ссылки на подтверждения и запись журнала, затем RequestClosed в outbox. Повтор после сбоя возвращает тот же CLOSED, повторного возврата не вызывает.

При неопределённом исходе выпуска нельзя предполагать, что сертификат не появился. Сначала Issuer сверяет существующий заказ; найденный сертификат завершает ISSUED, установленный окончательный отказ разрешает возврат. Если факт установить невозможно, заявка остаётся неразрешённой. Эта граница предотвращает ситуацию «деньги возвращены, сертификат уже выпущен».

## 9. Повторные проверки домена

Challenge принадлежит Validation; Certificate запрашивает его для фиксированных requestId/domain/csrHash и показывает параметры заявителю. После размещения DNS TXT команда ValidateDomain содержит validationAttemptId и challengeVersion. Фактическое чтение DNS выполняет Validation. Результат связывается с этой попыткой и временем наблюдения.

| Ситуация | Поведение |
|---|---|
| Та же команда/попытка доставлена повторно после фиксации отчёта | Вернуть прежний report без нового чтения DNS |
| Повтор той же команды до фиксации результата | Продолжить существующую незавершённую попытку; после восстановления зафиксировать один фактический отчёт, до него не списывать деньги |
| Требуется новая бизнес-проверка | Создать новый validationAttemptId и независимый отчёт; старый не перезаписывается |
| Новая проверка отрицательна после прежнего успеха | Принять результат текущей попытки; до оплаты перейти в REVALIDATION_REQUIRED и по deadline закрыть UNPAID |
| Пришёл поздний положительный результат старой попытки | Сохранить для аудита, не менять текущий validationAttemptId и не запускать CapturePayment |
| Положительный отчёт истёк до Capture intent | Новая попытка до deadline; старый отчёт не разрешает списание |
| Отчёт истёк после PaymentCaptured, Issue intent ещё не создан | REFUND_PENDING, полный возврат и CLOSED/REFUNDED; новый процесс начинается отдельной заявкой |
| Отчёт истёк при доставке IssueCertificate | Issuer проверяет свежесть перед первым внешним вызовом; без созданного/возможного заказа выдаёт окончательный отказ, иначе сверяет существующий заказ |

Отчёт содержит checkedAt и validUntil; последний не превышает срока challenge и политики `T_validation`. Успешный отчёт не продлевается повторным чтением его API. Повтор транспорта имеет тот же логический ключ; реальная новая проверка — другую попытку. ValidationReport не используется как бесконечно действующее разрешение.

Иллюстрация: попытка val-A положительна в 12:00 и действует до 12:05; до оплаты процесс задержался. В 12:06 запись DNS уже изменена, попытка val-B отрицательна. Использовать val-A для CapturePayment нельзя, даже если его событие повторно пришло после val-B. До конца окна заявитель может исправить DNS и начать val-C; иначе закрывается неоплаченная заявка. Эти времена иллюстрируют различие попыток, не устанавливают фактический TTL.

Даже действующий снимок не гарантирует неизменность DNS к моменту решения УЦ. УЦ может отклонить выпуск по своей проверке уже после оплаты; тогда действует обычная компенсация. Изменение DNS не отменяет задним числом подтверждённое списание и не доказывает, что находящийся в обработке CA order не будет исполнен.

## 10. Модель согласованности и восстановление

### 10.1. Локальные транзакции и периоды расхождения

Внутри БД владельца используются ACID-транзакции и ограничения уникальности. Между сервисами применяется eventual consistency: события доставляются с задержкой, а единый атомарный снимок четырёх БД и двух внешних провайдеров не предполагается. Сохранённые вехи позволяют показывать честное промежуточное состояние и постепенно сходиться к ISSUED либо CLOSED с установленным финансовым исходом.

| Период несогласованности | Источник истины | Как достигается согласованность |
|---|---|---|
| Validation сохранил успех, Certificate ещё VALIDATING | Неизменяемый отчёт Validation | Outbox/повторная доставка DomainValidated; guard действующей попытки и срока |
| Провайдер списал деньги, Payment ещё UNKNOWN | Подтверждённая операция провайдера | Сверка по capture key/reference, фиксация CAPTURED + outbox |
| Payment уже CAPTURED, Certificate ещё PAYMENT_PENDING | payment_db | Доставка PaymentCaptured; один переход PAID, без повторного capture |
| УЦ выпустил сертификат, Issuer ещё UNKNOWN | Заказ/сертификат УЦ | Сверка того же CA order; CertificateIssued с certificateRef |
| Issuer уже REJECTED, Certificate ещё ожидает выпуск | issuer_db с окончательным результатом | Доставка CertificateRejected, затем отдельная компенсация |
| Провайдер вернул деньги, Payment ещё RECONCILING | Исходный refund у провайдера | Сверка того же refund key, фиксация REFUNDED |
| Payment уже REFUNDED, Certificate ещё REFUND_PENDING | payment_db | Повторная доставка PaymentRefunded, CLOSING → CLOSED |
| Certificate закрыл заявку, клиент не получил ответ | certificate_db | GET состояния или повтор с прежним Idempotency-Key возвращает сохранённый результат |

Сходимость требует доступности участников, сохранности журналов и возможности установить внешний исход. При постоянном отказе или недостаточном контракте провайдера процесс может оставаться в MANUAL_REVIEW; это видимое незавершённое исключение, а не обещание автоматического успеха.

### 10.2. Outbox, inbox и граница внешнего вызова

При принятии команды участник атомарно сохраняет inbox и бизнес-изменение/operation intent; после коммита брокер может получить подтверждение обработки. Workers регулярно подбирают неисполненные intents, поэтому падение между ack и внешним вызовом не теряет работу. Relay публикует outbox отдельно; падение после публикации, но до отметки отправки создаёт дубль.

Для внешнего эффекта нет общей транзакции БД/провайдера. Сначала intent с постоянным ключом, затем вызов вне SQL-транзакции, затем результат + outbox. Worker использует lease/контроль версии, но сам по себе lease не предотвращает повторный внешний эффект после сетевого сбоя: нужны также внешний контракт идемпотентности и сверка. Новый worker не создаёт новый ключ для старого intent.

Дедупликация результатов у Certificate выполняется по eventId и версии источника вместе с guard текущей Saga. commandId связывает команду с последовательными результатами: PaymentOutcomeUnknown и последующий PaymentCaptured имеют один commandId, разные eventId и возрастающую aggregateVersion. Их нельзя схлопывать в один результат по commandId и терять позднее подтверждение успеха. Для входящих команд участников логический ключ предотвращает второй бизнес-эффект даже при новом transport commandId.

### 10.3. Ключи идемпотентности

| Операция | Логический ключ | Повтор / конфликт |
|---|---|---|
| Публичное создание заявки | ownerId + route + Idempotency-Key | Прежний requestId и сохранённый ответ; другой payload — 409 |
| Публичный запуск попытки | requestId + Idempotency-Key | Та же validationAttemptId; новый ключ допустим только в разрешённой стадии |
| Проверка домена | validate:{requestId}:{validationAttemptId} | Завершённый отчёт возвращается без DNS; незавершённая попытка продолжается |
| Списание | capture:{requestId} | Та же PaymentOperation и provider reference; не новое списание |
| Выпуск | issue:{requestId} | Тот же issuanceId/CA order; не новый заказ |
| Полный возврат | refund:{paymentId}:full | Тот же refund, сумма не превышает исходную и в этой модели равна ей |
| Закрытие | requestId + terminal outcome | Прежний CLOSED и reason; противоречащий outcome — конфликт/инцидент |

payloadHash и ключ фиксируются до эффекта. Изменённая сумма, валюта, domain/CSR или ссылка на исходный платёж под прежним ключом отклоняются. Локальная история ключей и terminal results удерживается не меньше полного окна повторов, брокерного retention и восстановления; численные сроки задаются политикой интеграции. Финансовая история не удаляется вместе с истечением транспортного кеша идемпотентности.

### 10.4. Retry, неизвестные исходы и ручная обработка

Параметры `T_quote`, `T_wait`, `T_validation`, `T_saga`, `T_reconcile`, `T_idempotency` и `N_retry` именованы, но не выданы за подтверждённые численные SLO. Повторы имеют backoff/jitter, ограничение частоты и deadline. Ожидаемые бизнес-отказы не ретраятся как сетевые ошибки. Возвращать оплату при истечении `T_wait` выпуска запрещено.

После исчерпания безопасных автоматических попыток сохраняются blockedStep, первоначальный ключ, подтверждённые и неизвестные факты, время последней сверки, ссылки на внешние операции, причина и ответственный. DLQ хранит технические сообщения для диагностики и управляемой повторной доставки; попадание в DLQ не завершает Saga. При ручном replay ключи не меняются.

Финансовые вопросы ведёт операционная команда Payment, исход выпуска — команда Issuer/интеграции УЦ; владелец оркестрации Certificate контролирует возраст открытых заявок. Оператор с отдельными правами запускает reconcile API владельца, сверяет подтверждения и фиксирует решение с аудитом. Выход из MANUAL_REVIEW выполняется обычным подтверждённым событием либо RecoveryApproved для известной исправленной причины возврата при доказанной безопасности повтора. Отметить деньги возвращёнными вручную только в БД Certificate нельзя.

Корреляция проходит через requestId/sagaId/commandId/eventId и provider reference. Наблюдаются возраст PAYMENT/ISSUANCE/REFUND_RECONCILING, открытые intents, lag брокера, старейший outbox, DLQ, частота дублей и закрытия без полной компенсации. Обнаруженный конфликт terminal statuses требует инцидента. Модель не обещает exactly-once доставки; однократность логических финансовых эффектов обеспечивается совокупностью ограничений, устойчивых ключей и контракта внешней системы.

Основание паттернов: [Saga orchestration](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/saga-orchestration.html), [безопасные повторы идемпотентных API](https://aws.amazon.com/builders-library/making-retries-safe-with-idempotent-APIs/). Технический стек модели — HTTPS/JSON, Kafka, отдельные PostgreSQL БД; выбранный паттерн не требует привязки к конкретному облаку.
