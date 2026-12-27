# Платный выпуск SSL/TLS-сертификата

Вариант 450. [Исходное описание процесса](LAB2.md).

Распределённая операция включает создание заявки, подтверждение домена, списание оплаты и выпуск сертификата. Certificate координирует Validation, Payment и Issuer через сохранённую Saga. При окончательном отказе выпуска после списания выполняются возврат и закрытие заявки.

## Документы и схемы

| Артефакт | Назначение |
|---|---|
| [consistency.md](docs/architecture/consistency.md) | Ответственность четырёх сервисов, данные, контракты, переходы Saga и восстановление согласованности |
| [failure-scenarios.md](docs/architecture/failure-scenarios.md) | Семь конкретных сценариев: причины, последствия, обнаружение, восстановление и конечные состояния |
| [ADR.md](docs/architecture/ADR.md) | Сравнение альтернатив, решение об оркестрации и его последствия |
| [sequence.puml](helpers/sequence.puml) · [SVG](docs/architecture/sequence.svg) | Взаимодействия участников и ветки отказов |
| [saga.puml](helpers/saga.puml) · [SVG](docs/architecture/saga.svg) | Прямые действия, компенсации и сверка внешних эффектов |
| [state-machine.puml](helpers/state-machine.puml) · [SVG](docs/architecture/state-machine.svg) | Состояния заявки/Saga, события, guards и терминальные исходы |

Большие схемы удобнее открывать отдельно в SVG с масштабированием. Имена команд, событий и состояний одинаковы во всех документах.

## Покрытие требований

| Требование процесса | Где раскрыто |
|---|---|
| Четыре сервиса и платный выпуск | [Границы процесса](docs/architecture/consistency.md#1-границы-процесса), описания [Certificate](docs/architecture/consistency.md#2-certificate), [Validation](docs/architecture/consistency.md#3-validation), [Payment](docs/architecture/consistency.md#4-payment), [Issuer](docs/architecture/consistency.md#5-issuer) |
| Способы взаимодействия | [HTTP API](docs/architecture/consistency.md#62-основные-http-api), [команды и результаты](docs/architecture/consistency.md#63-команды-и-результаты), [Sequence Diagram](docs/architecture/sequence.svg) |
| Владельцы данных | [Структуры и ключи](docs/architecture/consistency.md#61-структуры-и-ключи-хранения), разделы 2–5 consistency.md |
| Saga: создать заявку → подтвердить домен → списать → выпустить | [Инварианты и основной путь](docs/architecture/consistency.md#71-основной-путь-и-инварианты), [таблица переходов](docs/architecture/consistency.md#72-таблица-переходов), [Saga](docs/architecture/saga.svg) |
| Вернуть оплату и закрыть заявку | [Компенсирующие операции](docs/architecture/consistency.md#8-компенсирующие-операции), [F01](docs/architecture/failure-scenarios.md#2-f01--уц-отклонил-выпуск-после-списания), [F05](docs/architecture/failure-scenarios.md#6-f05--возврат-прошёл-результат-не-сохранился) |
| Sequence Diagram | [sequence.puml](helpers/sequence.puml), [sequence.svg](docs/architecture/sequence.svg) |
| State Machine | [state-machine.puml](helpers/state-machine.puml), [state-machine.svg](docs/architecture/state-machine.svg) |
| Модель согласованности | [Периоды расхождения и сходимость](docs/architecture/consistency.md#101-локальные-транзакции-и-периоды-расхождения), [обоснование ADR](docs/architecture/ADR.md#4-обоснование-и-модель-согласованности) |
| Изменение цены при покупке | [Согласование цены](docs/architecture/consistency.md#621-согласование-и-фиксация-цены), [F07](docs/architecture/failure-scenarios.md#8-f07--цена-изменилась-при-покупке) |
| Идемпотентность и дубли | [Outbox/inbox и внешняя операция](docs/architecture/consistency.md#102-outbox-inbox-и-граница-внешнего-вызова), [ключи](docs/architecture/consistency.md#103-ключи-идемпотентности), [F06](docs/architecture/failure-scenarios.md#7-f06--рестарт-оркестратора-и-повторная-доставка-результата) |
| Не менее трёх конкретных отказов | [Семь сценариев F01–F07](docs/architecture/failure-scenarios.md), каждый с причиной, последствиями, обнаружением и восстановлением |
| Отказ УЦ после оплаты | [F01](docs/architecture/failure-scenarios.md#2-f01--уц-отклонил-выпуск-после-списания), [ветка компенсации](docs/architecture/saga.svg) |
| Различающиеся результаты повторной проверки домена | [Правила попыток](docs/architecture/consistency.md#9-повторные-проверки-домена), [F02](docs/architecture/failure-scenarios.md#3-f02--повторная-проверка-домена-дала-другой-результат) |
| saga.puml | [Исходник шагов и компенсаций](helpers/saga.puml), [SVG](docs/architecture/saga.svg) |
| consistency.md | [Данные, транзакции, промежуточные состояния и восстановление](docs/architecture/consistency.md) |
| failure-scenarios.md | [Пошаговые отказные истории и проверка результата](docs/architecture/failure-scenarios.md) |
| ADR: контекст, альтернативы, решение, обоснование, последствия | [ADR.md](docs/architecture/ADR.md), разделы 1–5; схемы встроены в раздел 6 |

## Покрытие сценариев в Sequence

Все строки ниже соответствуют явным веткам с сообщениями в [sequence.puml](helpers/sequence.puml) и [sequence.svg](docs/architecture/sequence.svg). Общие фрагменты локальных процедур разворачиваются при рендеринге. После получения положительного val-A схема показывает альтернативные исполнения одной заявки; ветки не выполняются последовательно. Продолжение относится только к принятой заявке: отклонённое оформление не входит в Saga.

| Сценарий | Именованная ветка Sequence | Установленный исход |
|---|---|---|
| F01: УЦ отказал после списания | `F01: окончательный отказ УЦ после оплаты` | RefundPayment → PaymentRefunded → CloseRequest → CLOSED/REFUNDED |
| F02: другая DNS-проверка | `F02: val-A истекла до Capture intent; новая проверка отрицательна` | val-B отрицательна; поздний успех val-A не применяется; deadline → CLOSED/UNPAID |
| F02: срок проверки истёк после оплаты | `F02: report истёк после PAID, до Issue intent` | Заказ отсутствует; полный возврат и CLOSED/REFUNDED |
| F02: срок истёк при доставке выпуска | `F02: report истёк при доставке IssueCertificate, внешний заказ ещё не создан` | Issuer подтверждает окончательный отказ до внешнего вызова; полный возврат |
| F03: ответ списания потерян | `F03: ответ Capture потерян, исход неизвестен` | Сверка: CAPTURED → продолжение с проверкой срока; DECLINED → UNPAID; UNKNOWN → ручная обработка |
| Отказ оплаты без списания | `PaymentDeclined: окончательно без списания` | CLOSED/UNPAID без Refund |
| F04: ответ выпуска потерян | `F04: ответ выпуска потерян или заказ ещё выполняется` | Сверка: ISSUED либо окончательный REJECTED и возврат; UNKNOWN запрещает Refund |
| F05: возврат исполнен, ответ потерян | `F05: деньги возвращены, результат не сохранился` | Рестарт Payment, сверка исходного refund: подтверждение и CLOSED/REFUNDED либо MANUAL_REVIEW при неизвестном исходе |
| Временный отказ возврата | `RefundFailed: временный отказ, возврат ещё не выполнен` | Ограниченный безопасный повтор/сверка: подтверждение либо MANUAL_REVIEW |
| Окончательный отказ возврата | `RefundFailed: окончательный отказ возврата` | MANUAL_REVIEW; RecoveryApproved только с доказанной безопасностью прежнего ключа |
| Неизвестный Capture | `Исход Capture не установлен, безопасное окно исчерпано` | MANUAL_REVIEW(CAPTURE), сверка Payment, без нового списания |
| Неизвестный Issue | `Исход Issue не установлен, безопасное окно исчерпано` | MANUAL_REVIEW(ISSUE), сверка Issuer, без нового заказа и Refund |
| Неизвестный Refund | `Безопасное окно исчерпано, исход Refund не установлен` | MANUAL_REVIEW(REFUND), сверка Payment, без CLOSED |
| F06: рестарт координатора | `F06: рестарт координатора и дубли сообщений` | Сохранённая ISSUANCE_PENDING, relay outbox, дедупликация PaymentCaptured/IssueCertificate, старый таймер — no-op |
| F07: тариф изменился до принятия | `F07: тариф изменился раньше принятия (v2, 200000 RUB)` | PRICE_CHANGED без Saga; новый quote, новое согласие и новый ключ; отказ от новой цены допустим |
| F07: предложение истекло | `F07: срок quote истёк` | QUOTE_EXPIRED без Saga и финансовых эффектов |
| F07: цена изменилась после принятия | `Основной путь / F07: цена изменилась после принятия или во время Capture`, `F07: обновление тарифа во время внешнего Capture` | Принятые 150000 RUB сохраняются для Capture при тарифе 200000/250000 RUB |
| F07: цена изменилась перед возвратом | `F07: тариф изменился перед возвратом` внутри F01 | Возврат 150000 RUB исходного Capture |
| Повтор создания / неправильный quote | `Повтор Idempotency-Key создания`, `Неверные product / принятые сумма, валюта или версия`, `Quote уже принят другой заявкой`, `Quote чужой либо недоступен` | Сохранённый ответ до проверки срока/тарифа либо отказ без новой Saga |

Суммы служат примерами: 150000 минимальных единиц RUB равны 1500 рублям. Предложение действует до принятия; после него действует snapshot заявки, а срок процесса ограничивает `T_saga`. MANUAL_REVIEW остаётся незавершённым состоянием до подтверждённого результата владельца операции.

## Рендеринг

Нужны Java 21, Graphviz и [PlantUML 1.2026.0](https://repo.maven.apache.org/maven2/net/sourceforge/plantuml/plantuml/1.2026.0/plantuml-1.2026.0.jar). SHA-256 JAR: `b3da2f352a835615ecb63eb754930f8aab57363d5fe1a0660bf2a12827b6b553`.

Из корня репозитория:

```bash
PLANTUML_JAR=/absolute/path/plantuml-1.2026.0.jar bash lab2/scripts/render-diagrams.sh
```

Из каталога этой работы:

```bash
PLANTUML_JAR=/absolute/path/plantuml-1.2026.0.jar bash scripts/render-diagrams.sh
```

Для Java вне PATH можно дополнительно задать `JAVA_BIN=/absolute/path/bin/java`. Скрипт проверяет контрольную сумму JAR и синтаксис исходников, затем создаёт SVG в `docs/architecture/`. Удалённые include не используются. Шрифт — DejaVu Sans. Основные режимы рендеринга описаны в [документации PlantUML](https://plantuml.com/command-line).

Для пересборки отдельной схемы можно передать имя `sequence`, `saga` или `state-machine` последним аргументом скрипта. Рендеринг локальный; исходники схем не отправляются внешнему сервису.
