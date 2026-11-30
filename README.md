<div align="center">

<a href="https://hexlet.io/?utm_source=github&utm_medium=link&utm_campaign=apache-kafka-application">
    <picture>
        <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Hexlet/brand-assets/master/images/svg/hexlet_wordmark_white_rus.svg">
        <img src="https://raw.githubusercontent.com/Hexlet/brand-assets/master/images/svg/hexlet_wordmark_primary_rus.svg" alt="Хекслет" height="64">
    </picture>
</a>

# Прикладной стенд Apache Kafka для курса Хекслета

[![CI](https://github.com/hexlet-components/apache-kafka-application/actions/workflows/main.yml/badge.svg)](https://github.com/hexlet-components/apache-kafka-application/actions/workflows/main.yml)
[![Check](https://github.com/hexlet-components/apache-kafka-application/actions/workflows/check.yml/badge.svg)](https://github.com/hexlet-components/apache-kafka-application/actions/workflows/check.yml)

</div>

Компонент создаёт и поддерживает команда [Хекслета](https://hexlet.io/?utm_source=github&utm_medium=link&utm_campaign=apache-kafka-application), образовательного проекта.

Прикладной стенд курса Хекслета «Apache Kafka». Он нужен для уроков про клиентское приложение и всех следующих за ним, от публикации события до транзакций и защищённого подключения. В каждом каталоге лежат программы на Go, Java и Python с одним поведением, поэтому для опыта достаточно выбрать один знакомый язык. Консольные опыты первых уроков идут на отдельном стенде [kafka-cli-stand](https://github.com/hexlet-components/kafka-cli-stand), к этому репозиторию он отношения не имеет.

Приложение поднимает собственные Kafka 4.4.0 и PostgreSQL 18.7 через Docker Compose, внешний кластер не нужен. Пути и команды из уроков (`./application/lab up`, `./security/lab up` и другие) завязаны на раскладку каталогов, поэтому каталоги не переименовываются и не переносятся. Версии зависимостей и образов закреплены, потому что вывод команд в уроках снят на них. После подъёма версии вывод перепроверяется на новом стенде.

## Каталоги

| Каталог | Для чего |
| --- | --- |
| [_application/_](application/README.md) | Основное приложение заказов: публикация, устойчивая обработка с защитой от повторов, outbox. Здесь же Kafka и PostgreSQL для остальных каталогов |
| _contracts/_ | Проверка версий контракта события на примерах _v1.json_, _v2.json_ и _broken.json_ |
| _offsets/_ | Позиции чтения и потеря ответа Kafka на запись, для неё _uncertain_ поднимает отдельный брокер за прокси с обрывом |
| _errors/_ | Ошибки обработчика и топик недоставленных сообщений |
| _transactions/_ | Транзакционная запись и чтение в Kafka |
| [_security/_](security/README.md) | Отдельный брокер с SASL_SSL и ACL для ролей `publisher` и `reader` |

## Запуск

Нужны Docker с Compose и инструменты выбранного языка. Для Go используется Go 1.27.4, для Java подходят JDK 21 или новее и Maven 3.10.0, для Python нужны Python 3.14 и uv. Порты `19092`, `19094` и `25432` должны быть свободны.

```sh
git clone https://github.com/hexlet-components/apache-kafka-application.git
cd apache-kafka-application
./application/lab up
./application/lab prepare python
./application/lab reset
./application/lab python send event-1 order-101 created
./application/lab python read 1
```

Вместо `python` можно указать `go` или `java`. Остальные команды приложения, восстановление после сбоя и переменные окружения описаны в [README приложения](application/README.md). Защищённое подключение описано в [README каталога _security/_](security/README.md). Остановка стенда:

```sh
./application/lab down
```

## Проверка стенда

```sh
mise run setup
mise run test
```

`mise run test` проверяет синтаксис всех compose-файлов, собирает программы на Go, Java и Python, поднимает стенд `application` и для каждого языка публикует запись, читает её и обрабатывает с записью результата в PostgreSQL. Каталоги `contracts`, `offsets`, `errors`, `security` и `transactions` в тесте только собираются, их стенды не запускаются. Полный сценарий со сбоями на трёх языках запускает `application/verify.sh`, он идёт около семи минут и в CI не входит. После проверки стенд гасится. `make <задача>` вызывает ту же задачу mise.

## Проверки

`mise run check` гоняет тот же набор, что CI: разметку, опечатки, ссылки, workflows, синтаксис compose-файлов, shellcheck для скриптов, ruff и golangci-lint для Python и Go, а также OSV-Scanner для зависимостей. Java проверяется сборкой в `mise run test`.
