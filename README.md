# Energy monitoring system

Система имитирует данные датчиков в электрической сети, обрабатывает их в реальном времени, выявляет аномалии и отображает результаты на дашборде.

## Компоненты системы

1) Producer
    - Читает данные из файла датасета
    - Отправляет в топик `transactions`
    - Имитирует реальный поток данных

2) ML Consumer
    - Читает данные из `transactions`
    - Делает предсказание (anomaly / normal)
    - Публикует результат в `processed-data`

3) Streamlit Dashboard

    - Смотрит на `processed-data`
    - Визуализирует метрики и показывает состояние системы

4) Kafka Cluster

    - 3 брокера
    - Replication factor = 3
    - min.insync.replicas = 2
    - Работает в KRaft 


## Kafka
| Topic          | Partitions | Replication |
| -------------- | ---------- | ----------- |
| transactions   | 3          | 3           |
| processed-data | 3          | 3           |

- replication.factor = 3
- min.insync.replicas = 2
- acks=all

Если падают 2 брокера - запись блокируется

Если падает 1 - система продолжает работать

## Датасет
Искуственно генерируется 1000000 записей

- 4 сенсорных признака:
    - voltage
    - current
    - power
    - temperature

- 5% аномалий:
    - перегрев
    - падение напряжения
    - всплеск тока

Добавлена:
- суточная сезонность
- недельная сезонность
- деградация оборудования

Split:
- 50% обучение
- 50% поток для стриминга

## Запуск проекта

1) Клонировать репозиторий

2) Запуск контейнера
    - запуск с одним консьюмером

        ```bash
        docker-compose up --build  
        ```
    - масштабируемый запуск

        ```bash
        docker-compose up --build --scale ml-consumer=3
        ```
3) Подключение к StreamLit
 - `http://localhost:8501`