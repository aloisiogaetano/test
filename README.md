# Architettura e Flusso Logico — Pipeline di Ingestion Fibercop

## Indice
1. [Panoramica generale](#panoramica-generale)
2. [Punto di ingresso: main.py](#punto-di-ingresso-mainpy)
3. [Flusso per tabella: le 9 fasi](#flusso-per-tabella-le-9-fasi)
   - [Fase 1 — Lettura configurazione](#fase-1--lettura-configurazione)
   - [Fase 2 — Resolve source files](#fase-2--resolve-source-files)
   - [Fase 3 — Blueprint check + data_file_path](#fase-3--blueprint-check--data_file_path)
   - [Fase 4 — Read raw DataFrame](#fase-4--read-raw-dataframe)
   - [Fase 5 — Rename / Header normalization](#fase-5--rename--header-normalization)
   - [Fase 5b — Auto-create schema target](#fase-5b--auto-create-schema-target)
   - [Fase 6 — Preprocess DataFrame](#fase-6--preprocess-dataframe)
   - [Fase 7 — Data Quality + Schema validation](#fase-7--data-quality--schema-validation)
   - [Fase 8 — Write](#fase-8--write)
   - [Fase 9 — Commit LAST_UPDATE](#fase-9--commit-last_update)
4. [Branch per write_mode](#branch-per-write_mode)
5. [Stack di lettura (Sezione 8)](#stack-di-lettura-sezione-8)
6. [Colonne tecniche (TECH_COLS_REGISTRY)](#colonne-tecniche-tech_cols_registry)
7. [Esecuzione parallela](#esecuzione-parallela)
8. [Mappa funzioni per sezione](#mappa-funzioni-per-sezione)

---

## Panoramica generale

```
config_table (Delta)
      │
      │  una riga = una tabella da processare
      ▼
process_single_table(row)           ← orchestratore principale (main.py)
      │
      ├── Fase 1  legge parametri dalla riga config
      ├── Fase 2  trova il file da leggere sul blob
      ├── Fase 3  blueprint check (quadrupletta file)
      ├── Fase 4  legge il CSV → DataFrame raw
      ├── Fase 5  normalizza i nomi colonna (header / DDL rename)
      ├── Fase 5b auto-crea la tabella Delta se non esiste
      ├── Fase 6  preprocess (partition_date, cast tipi, allineamento schema)
      ├── Fase 7  DQ checks (struttura, contenuto, dedup)
      ├── Fase 8  scrive su Delta (append / overwrite / scd2)
      └── Fase 9  aggiorna LAST_UPDATE in config_table
```

La logica di ogni fase è estratta in helper atomici in `INV_functions_nb.py`.  
`main.py` è solo il collante: legge il return `(data, error)` di ogni helper e fa early-return in caso di Skip/Error.

---

## Punto di ingresso: main.py

```python
config_table = DeltaTable.forPath(spark, path)
rows = df.collect()                          # tutte le righe della config

with ThreadPoolExecutor(max_workers=GLOBAL_MAX_CONCURRENCY) as pool:
    for row in rows:
        pool.submit(process_single_table, row, EFFECTIVE_RUN_ID)
```

Ogni riga della `config_table` viene processata in parallelo (fino a `max_concurrency` thread).  
Al termine del pool: flush batch dei log su `ingestion_logs` e commit batch di `LAST_UPDATE`.

---

## Flusso per tabella: le 9 fasi

### Fase 1 — Lettura configurazione

**File**: `main.py` righe 19-56

Parametri letti dalla riga config (`row.asDict()`):

| Colonna config | Variabile Python | Uso |
|---|---|---|
| `WRITE_MODE` | `write_mode` | `append` / `overwrite` / `scd2` |
| `TARGET_TABLE` | `schema`, `table_flat` | FQN tabella Delta target |
| `PARTITION_DATE_SOURCE` | `partition_date_mode` / `pdate_source` | Come si ricava la data partizione |
| `DELIMITER` | `delimiter` | Separatore CSV |
| `HEADER` | `header` | `true` = header nel CSV, `false` = header esterno |
| `FILE_FORMAT` | `source_format` | `csv` / `csv.gz` / `zip` |
| `ADD_FILE_SOURCE` | `add_file_source` | Aggiunge colonna `file_source` |
| `ADD_COLUMNS_RECOVERY_INGESTION_DETAILS_FLAG` | `add_recovery_columns` | Aggiunge `recovery_flag` / `recovery_timestamp` |
| `DQ_*_FLAG` | `check_structure_flag`, ecc. | Attiva/disattiva check DQ |
| `LAST_UPDATE` | `last_update_config` | Watermark data ultima run |

`table_path` = path ABFSS completo costruito da `TARGET_LAKEHOUSE` + `TARGET_TABLE`.

---

### Fase 2 — Resolve source files

**Funzione**: `_resolve_source_files()` → `PARTITION_DATE_RESOLVERS[partition_date_mode]`

Determina **quale cartella/file leggere** in base a `PARTITION_DATE_SOURCE`:

| `PARTITION_DATE_SOURCE` | Strategia | Cosa restituisce |
|---|---|---|
| `blobpath` | Scansiona il blob path cercando la prima cartella `YYYY/MM/DD` successiva a `LAST_UPDATE` | `source_folder`, `data_file_path` come glob pattern |
| `filename_regex` | Elenca i file nel blob, applica `DATE_REGEX` al nome per estrarre la data | `data_file_path` lista di path |
| `static_file` | Il file è sempre lo stesso (no data rolling) | `data_file_path` fisso |

Ritorna anche `last_update` (la data trovata) e `current_reference_date`.  
Se non trova nessun file nuovo rispetto a `LAST_UPDATE`: ritorna un dict **Skip** e il processo termina qui per questa tabella.

---

### Fase 3 — Blueprint check + data_file_path

**Funzione**: `_resolve_blueprint_and_data_path()` → `check_blueprint()`

Attivo solo per `write_mode in (append, overwrite)` + `partition_date_mode == blobpath`.

Verifica che nella `source_folder` ci siano tutti i file della "quadrupletta":
- `<pref>.csv.gz` (dati)
- `<pref>.header.csv` (schema colonne)
- eventuali altri file di corredo

Se la quadrupletta è valida, restituisce il `pref` (prefisso file) e il `data_file_path` effettivo.  
Per le altre modalità è un **no-op**: passa direttamente il `data_file_path` già risolto in Fase 2.

---

### Fase 4 — Read raw DataFrame

**Funzione**: `_load_initial_df()` → dispatcher via `INITIAL_LOAD_STRATEGIES[strategy_key]`

La strategia dipende da `(write_mode, partition_date_mode)`:

```
_classify_load_strategy(write_mode, partition_date_mode)
    ├── partition_date_mode == "static_file"  →  "static"   →  _load_initial_static()
    ├── write_mode == "scd2"                  →  "scd2"     →  _load_initial_scd2()
    └── altrimenti                            →  "delta"    →  _load_initial_delta()
```

#### Strategy "delta" (`append` / `overwrite`)

```
_load_initial_delta()
    └── read_input_file_delta()
            ├── Se ZIP: _extract_zips_to_temp()   → estrae CSV in _ingestion_temp/
            ├── _resolve_pdate_cast_type()         → decide tipo partition_date (DateType vs TimestampType)
            └── _read_csvs_to_df()                → legge i CSV, aggiunge per-file prima dell'union:
                    ├── file_source     (se ADD_FILE_SOURCE=True)
                    ├── recovery_flag / recovery_timestamp  (se ADD_COLUMNS_RECOVERY=True)
                    └── partition_date  (se partition_date_value is not None)
```

**Come viene risolto il tipo di `partition_date`** (`_resolve_pdate_cast_type`):
- Tabella target **esiste** su Fabric con campo `partition_date` → usa il tipo già presente (es. `TimestampType`)
- Tabella **non esiste** → `DateType` se il valore è `datetime.date`, `TimestampType` se `datetime.datetime`

**Perché per-file prima dell'union?**  
Coerenza con `file_source` e `recovery_columns`: tutte le colonne tecniche vengono aggiunte al singolo file DataFrame prima che vengano uniti, così ogni record porta il valore corretto dal momento della lettura.

#### Strategy "scd2"

```
_load_initial_scd2()
    └── read_input_file_scd2()
            ├── Determina scd_date (confronto con max(DATA_INIZIO_VALIDITA) della target)
            ├── Se nessun file nuovo → ritorna (False, None) → Skip
            └── _read_csvs_to_df() con add_source_path=True
```

#### Strategy "static"

```
_load_initial_static()
    └── Elenca i file statici nella source_folder
        (ogni file = 1 iterazione del loop in Fase 5-9)
```

---

### Fase 5 — Rename / Header normalization

**Funzione**: `_apply_rename_or_header()`

Normalizza i **nomi delle colonne** del df raw. Tre branch:

| Condizione | Azione |
|---|---|
| `RENAME_FROM_DDL=True` | Rename posizionale dalla DDL registry (`step_apply_rename`) — rinomina la colonna in posizione N con il nome definito nella DDL |
| `HEADER=false` + `.header.csv` presente | Applica l'header esterno (`prepare_df_from_header_mode`) — assegna i nomi da `<pref>.header.csv` |
| `HEADER=true` | No-op — Spark ha già letto l'header dal CSV |

---

### Fase 5b — Auto-create schema target

**Funzione**: `_ensure_target_schema()` → `ensure_delta_table_exists()`

Solo per `write_mode in (append, overwrite)`.

1. Costruisce `schema_override` (schema con tipi reali invece di `StringType`):
   - Da `header.csv` via `build_struct_from_header_dict`
   - Da DDL registry via `build_schema_from_ddl`
2. Chiama `ensure_delta_table_exists(table_path, df, schema_override)`:
   - **Tabella esiste** → controlla mismatch tipi e logga warning; non ricrea
   - **Tabella non esiste** → crea vuota (0 righe) con `schema_override` o `df.schema`, con `partitionBy("partition_date")`

---

### Fase 6 — Preprocess DataFrame

**Funzione**: `_preprocess_df()` — branch su `write_mode`

#### Branch `append` / `overwrite` → `prepare_and_align_df()`

Passi in sequenza:

```
1. resolve header mode (inline / header_csv / DDL)
2. _normalize_columns()  → lowercase + eventuale rename DDL
3. partition_date         → aggiunta SOLO se non già presente nel df
                            (il guard evita double-add: già aggiunta in Fase 4)
4. leggi schema target Delta (o crea se non esiste)
5. cast tipi col-per-col  → ogni colonna del df castata al tipo della target
6. select finale          → solo colonne del target schema + preserve_cols extra
7. business transforms    → es. normalizzazione REGIONE per matrice_copertura
```

> **Nota sul guard partition_date**: se `partition_date` è già nel df (aggiunta in Fase 4), il passo 3 è saltato. Il cast al passo 5 usa il tipo della target (che coincide con quanto già impostato).

#### Branch `scd2` → `add_tecnical_cols_scd2()`

Aggiunge le colonne tecniche SCD2:
- `DATA_RIF` — data estratta dal nome file via `date_regex`
- `PROVINCIA_FILE` — provincia estratta dal nome file (se `PROV_REGEX` valorizzato)
- `_file_path_raw`, `_file_path`, `_file_base` — metadati path
- Applica `apply_expected_types()` per cast ai tipi attesi

---

### Fase 7 — Data Quality + Schema validation

**Funzione**: `_validate_schema_and_run_dq()`

Due step in sequenza:

**Step 1 — `adding_new_columns_to_target()`**
- Confronta colonne del df con schema della target Delta
- Se ci sono colonne nuove: `ALTER TABLE delta.<path> ADD COLUMNS (...)`
- Se `WRITE_ON_ERROR_TABLE_FLAG=True`: propaga ALTER anche alle tabelle errore DQ (`*_checks_scarti`, `*_reducetopk_scarti`)
- Re-check post-ALTER: mismatch residui → raise (fail-fast, non scrive)

**Step 2 — `executeDQchecks()`**
- `DQ_STRUCTURE_VALIDATION_FLAG`: verifica che le colonne del df siano compatibili con `struct_config`
- `DQ_CHECKS_VALIDATION_FLAG`: applica i check di contenuto definiti in `checks_config`
- `DQ_REDUCETOPK_FLAG`: deduplicazione su chiave primaria (`reducetopk_config`)
- Le righe scartate finiscono sulle tabelle errore se `WRITE_ON_ERROR_TABLE_FLAG=True`

---

### Fase 8 — Write

**Funzione**: `_dispatch_write()` — branch su `write_mode`

| `write_mode` | Funzione chiamata | Comportamento |
|---|---|---|
| `append` | `write_to_lakehouse_delta(mode="append")` | Aggiunge righe alla partizione |
| `overwrite` | `write_to_lakehouse_delta(mode="overwrite")` | Sovrascrive l'intera tabella |
| `scd2` | `write_to_lakehouse_scd2()` | Merge SCD2: chiude righe vecchie, apre nuove, gestisce `DATA_INIZIO/FINE_VALIDITA` e `FLAG_VALIDITA` |

Dopo la scrittura: `_cleanup_ingestion_temp()` rimuove i CSV estratti da ZIP in `_ingestion_temp/`.

---

### Fase 9 — Commit LAST_UPDATE

**Funzione**: `_decide_last_update_commit()`

Decide **cosa scrivere** in `LAST_UPDATE` della config_table:
- `delta` / `overwrite`: aggiorna con `last_update` (data del file letto)
- `scd2`: aggiorna con `scd_date`
- `static_file`: non aggiorna (il watermark non avanza)

Il commit **non avviene qui** ma è accumulato nel return dict `_last_update` e scritto in batch dopo che tutti i thread hanno terminato (evita scritture Delta concorrenti sulla config_table).

---

## Branch per write_mode

```
append / overwrite (delta)              scd2                        static_file
────────────────────────────────        ────────────────────────    ────────────────
Fase 2: blobpath / filename_regex       Fase 2: scd2 resolver       Fase 2: static resolver
Fase 3: blueprint check                 Fase 3: no-op               Fase 3: no-op
Fase 4: read_input_file_delta           Fase 4: read_input_file_scd2 Fase 4: elenca file
        + partition_date per-file               + file_source               (loop per file)
Fase 5: header CSV / DDL rename         Fase 5: header CSV          Fase 5: header CSV
Fase 5b: ensure_delta_table_exists      Fase 5b: no-op              Fase 5b: no-op
Fase 6: prepare_and_align_df            Fase 6: add_tecnical_cols   Fase 6: no-op
        cast tipi, partition_date               DATA_RIF, PROVINCIA
Fase 7: DQ checks                       Fase 7: DQ checks           Fase 7: DQ checks
Fase 8: write append/overwrite          Fase 8: write_scd2 merge    Fase 8: write
Fase 9: update LAST_UPDATE              Fase 9: update LAST_UPDATE  Fase 9: no-op
```

---

## Stack di lettura (Sezione 8)

Le funzioni di lettura sono stratificate per responsabilità singola:

```
read_input_file_delta(table_flat, data_file, data_sep, …, partition_date_value, table_path)
│
├── se ZIP: _extract_zips_to_temp()
│           ├── Download ZIP da ABFSS in /tmp/
│           ├── Estrae CSV da ZIP
│           └── Copia CSV estratti in ABFSS _ingestion_temp/
│
├── _resolve_pdate_cast_type(pdate_value, table_path)
│   ├── Se tabella esiste su Fabric con campo partition_date → usa tipo esistente
│   └── Altrimenti → DateType (date) o TimestampType (datetime)
│
└── _read_csvs_to_df(paths, …, partition_date_value, partition_date_cast_type)
    │
    ├── Configura spark.read con opzioni CSV (header, sep, encoding, mode, …)
    │
    ├── [add_source_path=True]  per-file loop → union
    │   ├── reader.csv(p)
    │   ├── .withColumn("file_source", F.lit(p))
    │   ├── _add_recovery_columns()   → recovery_flag, recovery_timestamp (se True)
    │   └── .withColumn("partition_date", F.lit(value).cast(type))  (se not None)
    │
    └── [add_source_path=False] single-read atomico
        ├── reader.csv(paths)
        ├── _add_recovery_columns()
        └── .withColumn("partition_date", …)   (se not None)
```

---

## Colonne tecniche (TECH_COLS_REGISTRY)

Le colonne aggiunte dal framework (non presenti nel file sorgente):

| Colonna | Quando | Tipo | Note |
|---|---|---|---|
| `partition_date` | `append`/`overwrite` con `ADD_PARTITION_DATE=True` | `DateType` / `TimestampType` | Chiave di partizione Delta; aggiunta per-file in fase di read |
| `file_source` | `ADD_FILE_SOURCE=True` | `StringType` | Path del file sorgente; aggiunta per-file in fase di read |
| `recovery_flag` | `ADD_COLUMNS_RECOVERY_INGESTION_DETAILS_FLAG=True` | `StringType` (NULL) | Popolata in fase di recovery |
| `recovery_timestamp` | stesso flag sopra | `TimestampType` (NULL) | Popolata in fase di recovery |
| `DATA_INIZIO_VALIDITA` | SCD2 | `DateType` | Inizio validità riga |
| `DATA_FINE_VALIDITA` | SCD2 | `DateType` (NULL se attiva) | Fine validità riga |
| `FLAG_VALIDITA` | SCD2 | `BooleanType` | `True` = riga attiva |
| `__dq_data_scarto` | DQ quarantena | `TimestampType` | Timestamp scarto |
| `__dq_run_id` | DQ quarantena | `StringType` | Run id pipeline |
| `__dq_failed_checks` | DQ quarantena | `ArrayType` | Check falliti |
| `__dq_chiave_partizione` | DQ quarantena | `StringType` | Chiave partizione per join |

> `file_source` è esclusa dal filtro `technical_cols` perché deve passare attraverso `adding_new_columns_to_target` → `ALTER TABLE ADD COLUMNS` sulla target se non già presente.

---

## Esecuzione parallela

```python
with ThreadPoolExecutor(max_workers=GLOBAL_MAX_CONCURRENCY) as pool:
    futures = {pool.submit(process_single_table, row, RUN_ID): row["TARGET_TABLE"]
               for row in rows}

# Batch post-pool (thread-safe: pool già terminato)
for result in futures:
    log_records.append(result._log)
    if result._last_update:
        commit_last_update(result._last_update)

flush_pipeline_logs(log_records)   # un'unica scrittura Delta per tutti i log
```

**Garanzie**:
- Ogni tabella è processata da un thread indipendente (nessuna dipendenza tra tabelle)
- `LAST_UPDATE` e log scritti in batch dopo il pool → zero scritture Delta concorrenti sulla config_table
- Errori in un thread non bloccano gli altri: ritornano un dict `{status: "Error", …}`

---

## Mappa funzioni per sezione

| Sezione | Funzioni principali | Responsabilità |
|---|---|---|
| **0** | `TECH_COLS_REGISTRY`, `_dbg_df` | Costanti e debug helpers |
| **1** | `str_to_spark_type`, `_to_bool` | Conversioni tipo |
| **2** | `create_dq_table`, `upsert_config`, `write_*_config_table` | CRUD tabelle config DQ |
| **3** | `executeDQchecks`, `structure_validation`, `check_content`, `check_dedup` | Data Quality |
| **4** | `resolve_next_partition*`, `_files_for_day` | Ricerca file sul blob |
| **5** | `check_blueprint`, `check_metadata`, `check_all_related_files` | Verifica quadrupletta file |
| **6** | `read_header_file`, `build_struct_from_header_dict`, `alter_table_*` | Schema / Header |
| **7** | `resolve_partition_date`, `_extract_date_from_*` | Calcolo data partizione |
| **8** | `_extract_zips_to_temp`, `_add_recovery_columns`, `_resolve_pdate_cast_type`, `_read_csvs_to_df`, `read_input_file_delta`, `read_input_file_scd2`, `read_input_file_static` | Lettura file → DataFrame |
| **9** | `prepare_and_align_df`, `add_tecnical_cols_scd2` | Preprocess e allineamento schema |
| **10** | `normalize_colname`, `apply_expected_types` | Utility Spark condivise |
| **11** | `ensure_delta_table_exists`, `write_to_lakehouse_delta`, `write_to_lakehouse_scd2` | Scrittura Delta |
| **12** | `get_today_rome`, `rename_file_processed` | Filesystem utility |
| **13** | `write_pipeline_log`, `build_pipeline_log_record`, `flush_pipeline_logs` | Logging |
| **14a** | `_validate_run_combination`, `_setup_scd2_params`, `_resolve_blueprint_and_data_path`, `_apply_rename_or_header`, `_ensure_target_schema`, `_preprocess_df`, `_validate_schema_and_run_dq`, `_dispatch_write`, `_cleanup_ingestion_temp`, `_decide_last_update_commit` | Orchestration helpers atomici |
| **14b** | `PARTITION_DATE_RESOLVERS`, `_resolve_source_files` | Registry resolver source files |
| **14c** | `WRITE_MODE_DISPATCHERS`, `_dispatch_write` | Registry writer |
| **14d** | `INITIAL_LOAD_STRATEGIES`, `_classify_load_strategy`, `_load_initial_df` | Registry load strategies |
