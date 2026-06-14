# Fraud scoring stream

Сервис скорит поток транзакций из Kafka, сохраняет результаты в PostgreSQL и показывает метрики в Streamlit и Grafana.

## Состав

| Сервис | Назначение |
| --- | --- |
| `interface` | Streamlit UI для отправки строк из `test.csv` в Kafka и просмотра результатов из PostgreSQL |
| `fraud_detector` | Читает `transactions`, делает препроцессинг и inference CatBoost-модели на CPU |
| `scoring_writer` | Читает `scores` и пишет результат скоринга в PostgreSQL |
| `postgres` | Хранит витрину `scores` и view `score_events` |
| `grafana` | Дашборд по скорам, TPS и доле фрода |
| `kafka`, `zookeeper`, `kafka-ui` | Брокер сообщений и UI для просмотра топиков |

## Потоки данных

1. UI читает CSV и отправляет каждую строку в Kafka topic `transactions`.
2. `fraud_detector` применяет `fraud_detector/src/preprocessing.py`, затем модель `fraud_detector/models/my_catboost.cbm`.
3. Результат отправляется в Kafka topic `scores`.
4. `scoring_writer` сохраняет записи в PostgreSQL.
5. Streamlit и Grafana читают данные из PostgreSQL.

Сообщение в `scores` содержит обязательные поля `transaction_id`, `score`, `fraud_flag` и аналитические поля `us_state`, `merch`, `cat_id` для фильтров и графиков.

## Запуск

```bash
cp .env.example .env
docker compose up --build
```

Если `.env` не создан, `docker-compose.yaml` использует значения по умолчанию из `.env.example`.

## Интерфейсы

| Сервис | URL |
| --- | --- |
| Streamlit | http://localhost:8501 |
| Grafana | http://localhost:3000 |
| Kafka UI | http://localhost:8080 |
| PostgreSQL | `localhost:5432` |

Логин и пароль Grafana: `admin` / `admin`. Дашборд находится в папке `Fraud scoring`.

## Проверка

1. Откройте http://localhost:8501.
2. Загрузите `test.csv` с колонками, на которых обучалась модель.
3. Нажмите `Отправить`.
4. Через несколько секунд откройте вкладку `Результаты` и нажмите `Посмотреть результаты`.

UI покажет последние 10 транзакций с `fraud_flag == 1` и гистограмму скоров последних 100 записей.

В Grafana доступны:

- распределение плотности скоров;
- TPS обработки транзакций;
- средняя доля фродовых транзакций по `cat_id` в последних 1000 транзакциях.

Для первых двух графиков и barplot доступны фильтры `State` и `Merchant`.

## PostgreSQL

Основная таблица:

```sql
scores(
    id,
    transaction_id,
    score,
    fraud_flag,
    us_state,
    merch,
    cat_id,
    created_at
)
```

Для Grafana создана view `score_events`.

## Остановка

```bash
docker compose down
```

Полная очистка данных:

```bash
docker compose down -v
```
