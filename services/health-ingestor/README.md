# Health Ingestor v1

Сервис приёма автобэкапов **openScale** (`.zip` с SQLite WAL: `openScale.db` + `-wal` + `-shm`) и ручных выгрузок **`.csv`** в **PostgreSQL 18** по принципу **Raw-First** с эндпоинтами `/health` и `/metrics` (Prometheus).

## Инженерная карточка
- **Вход:** файлы `.zip` (автобэкап `openScale.db_auto_backup.zip`) или `.csv` в `INCOMING_DIR`.
  - Из `.zip`: распаковка **всех трёх** файлов (`openScale.db`, `openScale.db-shm`, `openScale.db-wal`) во временный каталог с проверкой от zip-slip (чтобы SQLite применил `WAL` и не потерял свежие замеры). Чтение таблиц `Measurement`, `MeasurementValue`, `MeasurementType` (`builtin.weight`, `builtin.impedance` [250 кГц], `builtin.impedance_low` [50 кГц], `timestamp` в UTC-миллисекундах).
  - Из `.csv`: колонки `DATE`, `TIME` (применяется `OPENSCALE_TZ`), `SOURCE`, `WEIGHT`, `IMPEDANCE`, `IMPEDANCE_LOW`.
- **Выход:**
  - неизменный оригинал файла в `RAW_DIR/YYYY/MM/<UTC>_<sha12>_<filename>`;
  - записи в `metrics.ingest_files` (`openscale_zip` / `openscale_csv`) и `metrics.body_composition` (только сырой вес и два сопротивления — без расчётных `%` жира/мышц/воды);
  - `GET /health` (`200` / `503`, проверка каталога и `SELECT 1`);
  - `GET /metrics` (счётчики Prometheus: файлы, строки, дубли, ошибки, timestamp последнего импорта).
- **4 шага внутри `app.py`:**
  1. Считает `SHA-256` и копирует оригинал в `RAW_DIR` **до** распаковки и парсинга (Raw-First).
  2. Распаковывает во временный каталог и читает сырые замеры (пустые сопротивления → `NULL`).
  3. В одной транзакции вставляет файл (`ON CONFLICT (sha256) DO NOTHING`) и замеры (`ON CONFLICT (measured_at) DO NOTHING`).
  4. Удаляет файл из `INCOMING_DIR` только после успешного коммита.
- **Файлы:**
  - `app.py`, `requirements.txt`, `.env.example` (`DB_PASSWORD` обязательна);
  - `sql/001_init.sql` — таблицы `metrics.ingest_files` и `metrics.body_composition`;
  - `deploy/health-ingestor.service` — шаблон `systemd`-юнита (заменить `<APP_USER>`);
  - `deploy/nginx-health-ingestor.conf` — шаблон reverse proxy Nginx (`:80` → `127.0.0.1:8000`);
  - `sample_openscale.csv`, `sample_openscale.zip` — синтетические тестовые данные.
