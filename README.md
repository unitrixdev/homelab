# Homelab — домашний Linux-сервер

Публичная инфраструктурная документация и сервисы домашнего сервера на Ubuntu 26.04 LTS: защита доступа, Nginx reverse proxy, PostgreSQL 18, сбор данных по принципу **Raw-First**, диагностика и проверка резервных копий.

## Архитектура

```mermaid
flowchart LR
    Client["LAN / Tailscale"] --> UFW["ufw (22/tcp, 80/tcp)"]
    UFW --> Nginx["Nginx (:80)"]
    Nginx --> App["Health Ingestor (127.0.0.1:8000, systemd + venv)"]
    Incoming["incoming/ (.zip, .csv)"] --> App
    App -->|"1. Raw-First (SHA-256)"| Raw["raw/YYYY/MM/"]
    App -->|"2. SQLite WAL / CSV"| PG["PostgreSQL 18 (127.0.0.1:5432)"]
    PG --> Metrics["/health, /metrics"]
```

## Железо и базовый стек

| Компонент | Конфигурация |
| --- | --- |
| Сервер | HP 290 G2 MT, Core i3-8100, 8 ГБ RAM, SSD 240 ГБ *(два HDD по 1 ТБ планируются на этапе бэкапов)* |
| ОС | Ubuntu 26.04.1 LTS (`resolute`) |
| Доступ и защита | SSH только по ключу (`sshd` hardening), Tailscale, `ufw` (`default deny incoming`, открыты `22/tcp` и `80/tcp` только для LAN и `tailscale0`) |
| Прокси | Nginx (`:80` → `http://127.0.0.1:8000`) |
| Прикладной сервис | [Health Ingestor v1](services/health-ingestor/) — Python (`venv`, `psycopg`), `systemd` (`Restart=on-failure`) |
| БД | PostgreSQL 18 (`health_db`, схема `metrics`, роли `ingestor_rw` и `analytics_ro`) |

## Решения по безопасности и эксплуатации
- **Минимальная поверхность атаки:** входящие порты закрыты `ufw` по умолчанию; PostgreSQL (`5432`) и `Health Ingestor` (`8000`) слушают только `127.0.0.1`.
- **Разделение прав в БД:** сервис работает под `ingestor_rw`, аналитика/диагностика — под read-only ролью `analytics_ro` (`SELECT` + `ALTER DEFAULT PRIVILEGES`, отказ `INSERT` проверен).
- **Секреты и личные данные вне Git:** пароли хранятся в `.env` (`chmod 600`), реальные выгрузки и дампы БД (`*.dump`, `*.db*`) исключены в `.gitignore`; в репозитории только обезличенные шаблоны и синтетические тестовые файлы.
- **Проверенные бэкапы:** логические дампы `pg_dump -Fc` проверяются оглавлением (`pg_restore -l`) и тестовым восстановлением в **отдельную чистую БД** с переключением тестового запуска сервиса. *(Внешней копии S3 / схемы 3-2-1 в текущем ядре нет — это честное ограничение домашнего стенда.)*

## Структура репозитория

- [`services/health-ingestor/`](services/health-ingestor/) — первый рабочий сервис: приём openScale `.zip` (SQLite WAL) / `.csv` по принципу Raw-First, SQL-схема, шаблоны `systemd` и `Nginx`, синтетические тесты.

*(По мере развития сюда добавятся Docker Compose, мониторинг, скрипты `restic` и разборы реальных инцидентов в `docs/incidents/`.)*

## Быстрая диагностика

```bash
systemctl status health-ingestor --no-pager
journalctl -u health-ingestor -n 30 --no-pager
sudo ss -tlnp | grep -E ':(80|8000|5432)'
curl -i http://127.0.0.1:8000/health
curl -s http://127.0.0.1:8000/metrics
sudo tail -n 20 /var/log/nginx/error.log
```

## Логический бэкап и восстановление PostgreSQL

```bash
pg_dump -h 127.0.0.1 -U ingestor_rw -d health_db -Fc -f health_db.dump
pg_restore -l health_db.dump
# Восстановление только в отдельную чистую БД (владелец — ingestor_rw):
# ALTER DATABASE health_db_restore OWNER TO ingestor_rw;
# sudo -u postgres pg_restore -d health_db_restore --no-owner --role=ingestor_rw < health_db.dump
```

## Статус и план
- **Сделано:** базовая настройка Linux/SSH/Tailscale/`ufw`, PostgreSQL 18 (схема, роли, права), `Health Ingestor v1` (Raw-First, дубли `sha256`, `systemd`, `venv`), Nginx reverse proxy (тест `502 Bad Gateway`), проверенный цикл `pg_dump -Fc` → `pg_restore` в отдельную БД с тестовым запуском приложения.
- **Дальше:** Docker Compose, HTTPS (`tailscale cert`), Syncthing, мониторинг и бэкапы `restic` на отдельные HDD, разборы инцидентов.
