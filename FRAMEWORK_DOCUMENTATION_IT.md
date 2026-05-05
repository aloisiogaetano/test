# Framework Delta Ingestion — Documentazione Completa (IT)

## Indice
1. [Panoramica](#panoramica)
2. [Architettura](#architettura)
3. [Componenti Core](#componenti-core)
4. [Registry delle Colonne Tecniche](#registry-delle-colonne-tecniche)
5. [Tabelle di Configurazione](#tabelle-di-configurazione)
6. [Sistema Data Quality](#sistema-data-quality)
7. [Flusso Principale della Pipeline](#flusso-principale-della-pipeline)
8. [Riferimento Completo Metodi](#riferimento-completo-metodi)
9. [Guida al Debugging](#guida-al-debugging)
10. [Problemi Comuni & Soluzioni](#problemi-comuni--soluzioni)

---

## Panoramica

### Scopo
Framework **unificato Delta Lake** che processa file da Azure Blob Storage a tabelle Delta in Fabric Lakehouse con:
- Supporto per più modalità di scrittura (append, overwrite, SCD2)
- Validazione Data Quality (DQ) integrata
- Strategie di datazione particella configurabili
- Elaborazione parallela con `ThreadPoolExecutor`
- Logging e gestione errori completi

### Stack Tecnologico
- **Runtime**: PySpark (Databricks/Azure Synapse Fabric)
- **Storage**: Azure Data Lake (protocollo ABFSS)
- **Formato**: Delta Lake
- **Orchestrazione**: Fabric/Azure Data Factory (ADF)

### Struttura File
```
INV_functions_nb.ipynb       → Funzioni framework (75 celle)
INV_main__nb.ipynb           → Orchestrazione principale (24 celle)
functions_final_nb.ipynb     → (Legacy/correlati)
main_final_nb.ipynb          → (Entry point alternativo)
```

---

## Architettura

### Flusso di Alto Livello

```
TABELLE CONFIG (Master Config)
           ↓
VALIDAZIONE PARAMETRI & SETUP SPARK
           ↓
ELABORAZIONE PARALLELA TABELLE (ThreadPoolExecutor)
    ↓
    Per ogni tabella:
    ├─ 1a. VALIDAZIONE configurazione
    ├─ 1b. PRE-CHECK log table
    ├─ 1c. PARAMETRI SCD2 (se applicabile)
    ├─ 2. RISOLUZIONE file sorgente (blob storage)
    ├─ 3. CHECK BLUEPRINT (opzionale quadrupletta file)
    ├─ 4. CARICAMENTO DF RAW
    ├─ 5. RENAME/HEADER (rinomina colonne)
    ├─ 6. AUTO-CREATE schema target
    ├─ 7. PREPROCESS DF (dati tecnici, casting)
    ├─ 8. VALIDAZIONE SCHEMA + DQ
    ├─ 9. SCRITTURA target
    ├─ 10. AGGIORNAMENTO LAST_UPDATE
    └─ 11. COMMIT & LOGGING
           ↓
RIEPILOGO RISULTATI FINALI
```

### Principi Progettuali Chiave

1. **Configuration-Driven**: Tutto controllato da `config_ingestion_table`
2. **Pattern Strategy**: Più modalità di scrittura (append/overwrite/SCD2) via dispatcher registry
3. **Error Resilience**: Pattern `(data, error)` per skip non-fatali vs. errori hard
4. **Single Source of Truth**: Costanti centralizzate
5. **Logging First**: Ogni step produce record audit trail

---

## Componenti Core

### 1. Costanti & Registry (INV_functions_nb, Celle 1-2)

#### Registry Colonne Tecniche
```python
TECH_COLS_REGISTRY = [
    "partition_date",              # Chiave partizione (quando ADD_PARTITION_DATE=true)
    "DATA_INIZIO_VALIDITA",        # SCD2: inizio validità riga (Date)
    "DATA_FINE_VALIDITA",          # SCD2: fine validità riga (Date, NULL se attiva)
    "FLAG_VALIDITA",               # SCD2: flag riga attiva (Boolean)
    "__dq_data_scarto",            # DQ quarantena: timestamp scarto
    "__dq_run_id",                 # DQ quarantena: run ID pipeline
    "__dq_failed_checks",          # DQ quarantena: array check falliti
    "__dq_chiave_partizione",      # DQ quarantena: chiave partizione
    "file_source",                 # ADD_FILE_SOURCE=true: nome file sorgente
]
```

**Case Sensitivity**: 
- Nomi colonna reali **case-sensitive** (come appaiono nello schema Delta)
- Confronti con dati utente usano **lowercase** (`technical_cols`) per robustezza

#### Convenzioni Naming
```python
SUFFIX_STRUCT_CONFIG       = "_struct_config"          # Config DDL schema
SUFFIX_CHECKS_CONFIG       = "_checks_config"          # Config DQ check
SUFFIX_REDUCETOPK_CONFIG   = "_reducetopk_config"      # Config dedup
SUFFIX_CHECKS_SCARTI       = "_checks_scarti"          # Quarantena DQ
SUFFIX_REDUCETOPK_SCARTI   = "_reducetopk_scarti"      # Quarantena dedup
NAME_INGESTION_LOGS        = "ingestion_logs"          # Log unificato
NAME_CONFIG_MASTER         = "config_ingestion_table"  # Config master
NAME_CONFIG_SCD2_DETAIL    = "config_scd2_detail"      # Parametri SCD2
```

#### Esiti e Operazioni Validi
```python
VALID_OUTCOMES = ["SUCCESS", "FAILED", "WARNING", "SKIPPED", "DDL_UPDATED"]
VALID_OPERATIONS = [
    "Cast & Validate Types",
    "Check Conditions",
    "Rimozione duplicati",
    "DDL Auto-Update",
    "Column Mismatch Detection",
    "Quarantine Write",
]
```

---

## Registry delle Colonne Tecniche

### Quando Vengono Aggiunte le Colonne Tecniche?

| Colonna | Aggiunta Quando | Impostata Da | Scopo |
|---------|-----------------|--------------|-------|
| `partition_date` | `ADD_PARTITION_DATE=true` | Regex filename o blobpath | Chiave partizione storage |
| `DATA_INIZIO_VALIDITA` | `WRITE_MODE="scd2"` | Data pipeline | Inizio validità riga (SCD2) |
| `DATA_FINE_VALIDITA` | `WRITE_MODE="scd2"` | NULL o data pipeline | Fine validità riga (SCD2) |
| `FLAG_VALIDITA` | `WRITE_MODE="scd2"` | True/False | Flag riga attiva (SCD2) |
| `__dq_data_scarto` | DQ check fallisce | Timestamp esecuzione | Timestamp scarto |
| `__dq_run_id` | DQ check fallisce | `EFFECTIVE_RUN_ID` | Identificatore run |
| `__dq_failed_checks` | DQ check fallisce | Array ID check falliti | Tracciabilità |
| `__dq_chiave_partizione` | DQ check fallisce | Valore colonna chiave | Join a target |
| `file_source` | `ADD_FILE_SOURCE=true` | Filename blob | Lineage dati |

### Regole Case Sensitivity

1. **Nomi colonna in TECH_COLS_REGISTRY**: Case-sensitive (match esatto schema Delta)
2. **Filtering in logica**: Usare lowercase (`technical_cols`) per robustezza
3. **Confronto header CSV**: Lowercase entrambi i lati

---

## Tabelle di Configurazione

### Config Master: `config_ingestion_table`

**Ubicazione**: `{LH_INPUT}/Tables/{CONFIG_MASTER_TABLE}`

| Colonna | Tipo | Scopo | Esempio |
|---------|------|-------|---------|
| `TARGET_TABLE` | STRING | Nome completo (schema.table) | `test.nni_test` |
| `TARGET_LAKEHOUSE` | STRING | Lakehouse output | `FC_DM_INV_SO_NP_LH` |
| `ACTIVE_FLAG` | BOOLEAN | Abilita/disabilita riga | `true` |
| `WRITE_MODE` | STRING | append/overwrite/scd2 | `append` |
| `PARTITION_DATE_SOURCE` | STRING | blobpath/filename_regex/static_file | `blobpath` |
| `FILE_FORMAT` | STRING | csv/csv.gz | `csv.gz` |
| `DELIMITER` | STRING | Separatore campi | `;` |
| `BLOB_PATH` | STRING | Path ingestion (blob) | `/data/inv/nni_test` |
| `HEADER` | BOOLEAN | CSV ha riga header | `true` |
| `HEADER_DELIMITER` | STRING | Separatore header (se diverso) | `,` |
| `LAST_UPDATE` | DATE | Watermark (skip se già visto) | `2025-01-01` |
| `ENCODING` | STRING | Encoding file | `UTF-8` |
| `DATE_REGEX` | STRING | Regex estrazione data | `(\d{4})(\d{2})(\d{2})` |
| `PROV_REGEX` | STRING | Regex validazione provincia | `[A-Z]{2}` |
| `DQ_STRUCTURE_VALIDATION_FLAG` | BOOLEAN | Check schema abilitato | `true` |
| `DQ_CHECKS_VALIDATION_FLAG` | BOOLEAN | Check contenuto abilitato | `true` |
| `DQ_REDUCETOPK_FLAG` | BOOLEAN | Dedup abilitato | `false` |
| `FILE_QUADRUPLETTE_CHECK_FLAG` | BOOLEAN | Check blueprint | `false` |
| `RENAME_FROM_DDL` | BOOLEAN | Rinomina da DDL | `false` |
| `FILE_INCLUDE_PATTERN` | STRING | Glob pattern inclusione | `INV_*` |
| `FILE_EXCLUDE_PATTERN` | STRING | Glob pattern esclusione | `*_TEMP_*` |
| `WRITE_ON_ERROR_TABLE_FLAG` | BOOLEAN | Scrivi su tabella errori | `false` |
| `ADD_FILE_SOURCE` | BOOLEAN | Aggiungi colonna file_source | `false` |

### Config SCD2 Detail: `config_scd2_detail`

Usata solo quando `WRITE_MODE="scd2"`. Contiene:
- Chiave colonne (per logica merge)
- Tipi attesi (per casting)
- Logica timeline (merge vs append)
- Colonne da ignorare (non tracciare cambiamenti)

### Tabelle DQ Config (Per-Schema)

Create dinamicamente al bisogno:
- `{schema}_struct_config` → DDL atteso + comportamento mismatch
- `{schema}_checks_config` → Regole validazione contenuto
- `{schema}_reducetopk_config` → Regole deduplicazione

---

## Sistema Data Quality

### Pipeline Validazione

```
Input DataFrame
    ↓
1. VALIDAZIONE STRUTTURA
   ├─ Check presenza colonne (on_missing_cols: fail/add_null)
   ├─ Check colonne extra (on_extra_cols: fail/skip/add)
   ├─ Check tipi dati (cast se necessario)
   └─ Log mismatch
    ↓
2. VALIDAZIONE CONTENUTO (Check)
   ├─ Ogni check è clausola SQL WHERE
   ├─ Threshold = % righe permesse fallire
   └─ Righe fallimento → tabella quarantena
    ↓
3. DEDUPLICAZIONE (ReduceToK)
   ├─ Group by PK, mantieni solo N più recenti
   └─ Righe rimanenti → quarantena
    ↓
Output: (clean_df, rejected_df)
```

### Tabelle Quarantena

Righe fallendo DQ vanno a:
```
{schema}__{table}__checks_scarti
{schema}__{table}__reducetopk_scarti
```

Schema include:
- Colonne business originali
- `__dq_data_scarto` (timestamp scarto)
- `__dq_run_id` (ID run)
- `__dq_failed_checks` (array ID check falliti)
- `__dq_chiave_partizione` (PK per tracciabilità)

---

## Flusso Principale della Pipeline

### Entry Point: `INV_main__nb.ipynb`

#### Fase 1: Parametri (Celle 1-5)
```python
tables  = "['test.nni_test']"              # OPPURE vuoto
schemas = "[]"                              # OPPURE lista schema (uno non-vuoto)
max_concurrency = 4                         # Dimensione ThreadPoolExecutor
LH_INPUT = "FC_DM_INV_SO_NP_LH"           # Lakehouse input
run_id = ""                                 # Auto-generato se vuoto
lookback_days = 60                          # Tolleranza late-data
```

#### Fase 2: Configurazione Spark (Cella 6)
- Imposta directory checkpoint (per SCD2 lineage)
- Configura shuffle partitions, esecuzione adattiva
- Rebasing date Parquet (formato INT96)
- Ottimizzazioni Delta (optimize write, auto-compact)

#### Fase 3: Dipendenze Notebook (Celle 7-8)
```python
%run INV_import_nb           # Importa librerie
%run INV_functions_nb        # Carica funzioni framework
```

#### Fase 4: Caricamento Configurazione (Celle 10-14)
```python
# Leggi config master (solo righe ACTIVE_FLAG=true)
df = spark.read.format("delta").load(path).filter(col("ACTIVE_FLAG"))

# Filtra per tabelle XOR schema
if tables_delta != '':
    df = df.filter(col("TARGET_TABLE").isin(tables_delta))
elif schemas_delta != '':
    df = df.filter(col("TARGET_SCHEMA").isin(schemas_delta))
else:
    raise Exception("Specifica tabelle o schema")

# Pre-carica SCD2 config solo se necessario
if any(write_mode == "scd2" for r in df.collect()):
    scd2_detail_map = {...}
```

#### Fase 5: Loop Orchestrazione Principale

Vedi sezione "Riferimento Completo Metodi" per dettagli su `process_single_table()`.

#### Fase 6: Esecuzione Parallela

```python
with ThreadPoolExecutor(max_workers=max_concurrency) as executor:
    futures = [
        executor.submit(process_single_table, row, EFFECTIVE_RUN_ID)
        for row in rows
    ]
    results = [f.result() for f in as_completed(futures)]
```

---

## Riferimento Completo Metodi

### Sezione 1: Conversioni di Tipo

#### `str_to_spark_type(type_str: str) -> DataType`
**Scopo**: Converte stringa tipo in PySpark DataType object

**Input**:
- `type_str` (STRING): Nome tipo (es. `"StringType"`, `"DecimalType(18,6)"`, `"DecimalType_18_6"`)

**Output**:
- `DataType`: Tipo Spark corrispondente

**Comportamento**:
- **Lenient mode**: Tipi sconosciuti → `StringType()` + warning (non fallisce)
- Supporta DecimalType con entrambi formati: `DecimalType(18,6)` e `DecimalType_18_6`
- Mapping fisso: StringType, IntegerType, LongType, DoubleType, FloatType, BooleanType, DateType, TimestampType

**Usato da**: `parse_types_json()`, `apply_expected_types()` (SCD2)

---

#### `parse_types_json(types_json: str) -> dict`
**Scopo**: Deserializza JSON stringa tipo → dizionario {colonna: PySpark DataType}

**Input**:
- `types_json` (STRING): JSON con formato `{"col_name": "type_str", ...}`

**Output**:
- `dict`: Dizionario {nome_colonna: DataType}

**Esempio**:
```python
types_json = '{"age": "IntegerType", "salary": "DecimalType(10,2)"}'
result = parse_types_json(types_json)
# result = {"age": IntegerType(), "salary": DecimalType(10,2)}
```

---

#### `_to_bool(val) -> bool`
**Scopo**: Converte safe qualsiasi tipo in bool (evita bug stringa "false" = True)

**Input**:
- `val`: Qualsiasi tipo (bool, int, str, etc.)

**Output**:
- `bool`: Valore boolean

**Logica**:
- `bool` → return come-è
- `int` → `val != 0`
- `str` → se strip().lower() in ("false", "0", "", "no", "none") → `False`, altrimenti `True`
- Altro → `bool(val)`

---

### Sezione 2: CRUD Tabelle Configurazione

#### `create_dq_table(schema_table: str, table: str, schema_ddl: StructType, mode: str) -> None`
**Scopo**: Crea idempotente tabella DQ (skip se esiste)

**Input**:
- `schema_table` (STRING): Nome schema (es. `"test"`)
- `table` (STRING): Nome tabella (es. `"data_quality_log"`)
- `schema_ddl` (StructType): Schema DDL Spark
- `mode` (STRING): Modalità write ("overwrite", "ignore", etc.)

**Output**: None (crea tabella side-effect)

**Validazioni**:
- Verifica che schema esista (raise se no)
- Skip creazione se tabella già esiste

---

#### `upsert_config(cfg_df: DataFrame, full_table_name: str, key_column: str) -> None`
**Scopo**: MERGE Delta su colonna chiave singola

**Input**:
- `cfg_df` (DataFrame): Righe di configurazione nuove/aggiornate
- `full_table_name` (STRING): Nome tabella completo (schema.table)
- `key_column` (STRING): Nome colonna chiave (PK)

**Output**: None (merge side-effect)

**Operazione**:
- Se chiave match → UPDATE SET * 
- Se chiave non match → INSERT *

---

#### `write_structure_config_table(schema_name: str, table_name: str, rows: StructType, on_missing_cols: str, on_extra_cols: str) -> None`
**Scopo**: Scrivi/aggiorna configurazione struttura tabella

**Input**:
- `schema_name` (STRING): Nome schema (es. `"test"`)
- `table_name` (STRING): Nome tabella (es. `"nni_test"`)
- `rows` (StructType): Schema DDL atteso
- `on_missing_cols` (STRING): Comportamento colonne mancanti ("fail" | "add_null")
- `on_extra_cols` (STRING): Comportamento colonne extra ("fail" | "skip" | "add")

**Output**: None (write side-effect)

**Tabella Target**: `{schema_name}_struct_config`

**Schema scritto**:
```
table_name (PK)
expected_schema_ddl (JSON)
on_missing_cols
on_extra_cols
last_updated (timestamp Roma)
version (incremento automatico)
```

---

#### `read_structure_config_table(schema_name: str, table_name: str, df: DataFrame = None, write_log_fl: bool = False, ...) -> Row`
**Scopo**: Leggi configurazione struttura per una tabella

**Input**:
- `schema_name` (STRING): Nome schema
- `table_name` (STRING): Nome tabella
- `df` (DataFrame, opzionale): DataFrame input (per log conteggio righe)
- `write_log_fl` (BOOL): Se scrivere log errori
- `op_cast` (STRING): Tipo operazione (per log)
- `schema_log_table`, `log_table`: Parametri log

**Output**:
- `Row`: Riga config struttura

**Errori**:
- Raise `ValueError` se tabella config non esiste
- Raise `ValueError` se nessuna riga per `table_name`
- Log FAILED se `write_log_fl=true`

---

#### `write_checks_config_table(schema_name: str, table_name: str, rows: List[Tuple]) -> None`
**Scopo**: Scrivi configurazione check DQ per tabella

**Input**:
- `schema_name` (STRING): Nome schema
- `table_name` (STRING): Nome tabella
- `rows` (List[Tuple]): Lista tuple (check_id, enabled, check_condition, check_threshold)

**Output**: None (write side-effect)

**Validazioni**:
- `check_threshold` deve essere in [0, 100]
- `check_condition` non può essere vuoto
- `check_id` univoco per tabella (no duplicati nel batch o nel DB)

**Tabella Target**: `{schema_name}_checks_config`

---

### Sezione 3: Helper Debug

#### `_dbg_df(df: DataFrame, label: str, n_show: int = 20) -> None`
**Scopo**: Print compatto schema DataFrame a checkpoint debug

**Input**:
- `df` (DataFrame): DataFrame da ispezionare
- `label` (STRING): Etichetta checkpoint (es. "post-read", "post-dq")
- `n_show` (INT): Numero colonne da mostrare (default 20)

**Output**: None (print side-effect)

**Formato Output**:
```
  [DBG post-read] 298 cols | (Pop:string) (Role:string) (Age:int) ... (20 totali)
```

**Note**:
- NON chiama `count()` (preserva lineage)
- Disabilitabile globale (body → `pass`)

---

### Sezione 4: Orchestrazione Principale

#### `process_single_table(row: Row, run_id: str) -> dict`
**Scopo**: Orchestratore per-tabella principale — instrada a branch corretto

**Input**:
- `row` (Row/dict): Riga da config_ingestion_table
- `run_id` (STRING): Run ID pipeline

**Output**: 
- `dict` con chiavi:
  - `"table"` (STRING): Nome tabella
  - `"write_mode"` (STRING): Modalità write
  - `"status"` (STRING): "Success" | "Skip" | "Error"
  - `"message"` (STRING): Dettagli
  - `"_log"` (dict): Record ingestion_logs
  - `"_last_update"` (tuple): (TARGET_TABLE, NEW_LAST_UPDATE) per commit watermark

**Fasi Interne** (sequenza ordinata):

**1a. READ CONFIG**
- Estrae parametri da riga config (case-insensitive tolleranza)
- Parse schema.table in componenti
- Costruisce path (lakehouse, blob, target Delta)

**1b. VALIDAZIONE PRE-CHECK**
- Valida combinazione write_mode × partition_date_mode
- Inizializza record log

**1c. PARAMETRI SCD2** (se write_mode="scd2")
- Carica chiavi, tipi attesi, logica timeline
- Valida vs config detail

**2. RISOLUZIONE FILE SORGENTE**
- Dispatch strategy basato on `partition_date_mode`:
  - `blobpath`: Data da struttura cartelle
  - `filename_regex`: Data da regex filename
  - `static_file`: File statico (no data dinamica)
  - `none`: Usa data default/config
- Applica pattern include/exclude
- Skip se watermark mostra nessun dato nuovo

**3. CHECK BLUEPRINT** (se `FILE_QUADRUPLETTE_CHECK_FLAG=true`)
- Verifica tutti componenti file attesi presenti

**4. CARICAMENTO DF RAW**
- Estrae ZIP se necessario
- Legge CSV(s) a DataFrame
- Applica riga header se `HEADER=true`

**5. RENAME/HEADER**
- Rinomina colonne (se `RENAME_FROM_DDL=true`)
- Allinea header CSV

**6. AUTO-CREATE SCHEMA TARGET**
- Crea tabella target se non esiste
- Aggiunge colonne mancanti (ALTER TABLE ADD COLUMNS)

**7. PREPROCESS DF**
- Aggiunge colonne tecniche (partition_date, file_source, etc.)
- Casting tipi attesi
- Allineamento schema con config

**8. VALIDAZIONE SCHEMA + DQ**
- Match vs `{schema}_struct_config` DDL
- Esegui check DQ da `{schema}_checks_config`
- Scrivi rejects quarantena table
- Dedup se `DQ_REDUCETOPK_FLAG=true`

**9. SCRITTURA TARGET**
- Dispatch strategy basato on `WRITE_MODE`:
  - `append`: `df.write.format("delta").mode("append")`
  - `overwrite`: `df.write.format("delta").mode("overwrite")`
  - `scd2`: Merge SCD2 con logica timeline

**10. AGGIORNAMENTO WATERMARK**
- Decide quale data scrivere su LAST_UPDATE

**11. COMMIT & LOGGING**
- Accumula record log (non scrive Delta nel loop)
- Return dict risultato

**Error Handling**:
- Catch `Exception` generico
- Return dict con status="Error"
- Log FAILED + stack trace

---

### Sezione 5: Validazione & Setup Delegati

#### `_validate_run_combination(write_mode: str, partition_date_mode: str, schema_table: str, ...) -> dict | None`
**Scopo**: Valida combinazione write_mode × partition_date_mode

**Input**:
- `write_mode` (STRING): "append" | "overwrite" | "scd2"
- `partition_date_mode` (STRING): "blobpath" | "filename_regex" | "static_file" | "none"
- `schema_table` (STRING): schema.table per log
- `current_run_id` (STRING): Run ID
- `blob_path` (STRING): Path blob
- `current_reference_date` (DATE): Data riferimento

**Output**:
- `None`: Validazione OK
- `dict` con status="Error": Combinazione invalida

**Validazioni**:
- write_mode in WRITE_MODE_STRATEGIES registry
- partition_date_mode in PARTITION_DATE_RESOLVERS registry
- Combinazioni compatibili SCD2 + partition_date_mode

---

#### `_setup_scd2_params(write_mode: str, schema_table: str, scd2_detail_map: dict, ...) -> tuple`
**Scopo**: Carica e valida parametri SCD2 se write_mode="scd2"

**Input**:
- `write_mode` (STRING): "append" | "overwrite" | "scd2"
- `schema_table` (STRING): schema.table
- `scd2_detail_map` (dict): Mappa pre-caricata {schema.table: row_config}
- `current_run_id` (STRING): Run ID
- `blob_path` (STRING): Path blob
- `current_reference_date` (DATE): Data riferimento

**Output**:
- `tuple`: (_scd2_params dict, error_dict_or_None)

**Se write_mode != "scd2"**:
- Return ({default params}, None)

**Se write_mode == "scd2"**:
- Leggi riga da scd2_detail_map[schema_table]
- Estrai: key_cols, expected_types, timeline_logic, output_cols, scd_ignore_cols
- Valida: key_cols presente in input, tipi parseable, etc.
- Se errore → return (None, error_dict)
- Se OK → return (params_dict, None)

**_scd2_params dict**: 
```
{
    "detail": row_config,
    "timeline_logic": str,
    "output_cols": list,
    "key_cols": list,
    "expected_types": dict,
    "scd_ignore_cols": list,
}
```

---

#### `_resolve_source_files(partition_date_mode: str, write_mode: str, table_source_path: str, ...) -> tuple`
**Scopo**: Risolvi file sorgente da blob storage (dispatcher strategy)

**Input**:
- `partition_date_mode` (STRING): "blobpath" | "filename_regex" | "static_file" | "none"
- `write_mode` (STRING): "append" | "overwrite" | "scd2"
- `table_source_path` (STRING): Path blob base (es. `/data/inv/nni_test`)
- `date_regex` (STRING): Regex estrazione data (es. `(\d{4})(\d{2})(\d{2})`)
- `file_include_pat` (STRING): Glob pattern inclusione (es. `INV_*`)
- `file_exclude_pat` (STRING): Glob pattern esclusione (es. `*_TEMP_*`)
- `log_table_path` (STRING): Path log ingestion
- `last_update_config` (DATE): Watermark config (skip se visto prima)
- `lookback_days` (INT): Giorni lookback late-data (es. 60)
- `schema_table`, `current_run_id`, `blob_path`, `current_reference_date`: Para log

**Output**:
- `tuple`: (_resolve_data dict, skip_dict_or_None)

**Se skip** (es. no file nuovo da data watermark):
- Return (None, {status: "Skip", message: "No new data", ...})

**Se OK**:
- Return ({source_folder, data_file_path, file_predicate, last_update, current_reference_date}, None)

**Logica Dispatch**:
- Se `partition_date_mode == "blobpath"` → Estrai data da cartelle YYYY/MM/DD
- Se `partition_date_mode == "filename_regex"` → Estrai data da regex filename
- Se `partition_date_mode == "static_file"` → Usa file statico fisso
- Se `partition_date_mode == "none"` → Usa data config o default

**Watermark Skip**:
- Se file più recente <= LAST_UPDATE config → Skip

---

#### `_load_initial_df(write_mode: str, partition_date_mode: str, ...) -> tuple`
**Scopo**: Carica DF raw da file input (CSV, ZIP, etc.)

**Input**:
- `write_mode`, `partition_date_mode`: Strategie
- `schema_table`, `schema`, `table_flat`: Identificatori tabella
- `blob_path`, `table_source_path`: Path blob
- `data_file_path` (STRING): Path file specifico
- `source_format` (STRING): "csv" | "csv.gz" | etc.
- `encoding` (STRING): Es. "UTF-8"
- `header` (BOOL): CSV ha header?
- `delimiter` (STRING): Es. ";"
- `add_file_source` (BOOL): Aggiungi colonna file_source?
- `file_predicate`, `prov_regex`, `date_regex`: Filtri/regex
- `detail`, `timeline_logic`: Para SCD2
- `file_include_pat`, `file_exclude_pat`: Pattern glob
- `current_run_id`, `source_folder`, `current_reference_date`: Para log

**Output**:
- `tuple`: (_load_data dict, skip_dict_or_None)

**Se errore read**:
- Return (None, {status: "Error", message: "Read failed", ...})

**Se OK**:
- Return ({df_raw, list_df_to_be_processed, scd_date, zip_file_base, static_files, ...}, None)

**_load_data dict**:
```
{
    "df_raw": DataFrame,                    # Raw letto
    "list_df_to_be_processed": int,         # Numero file/DF da processare
    "scd_date": date,                       # Data SCD2 (per timeline)
    "zip_file_base": str | None,            # Base ZIP estratto
    "static_files": list,                   # File statici (se partition_date_mode="static_file")
    "current_reference_date": date,         # Data riferimento aggiornata
}
```

---

#### `_preprocess_df(df: DataFrame, write_mode: str, partition_date_mode: str, ...) -> DataFrame`
**Scopo**: Preprocess DF — aggiungi colonne tecniche, casting, allineamento

**Input**:
- `df` (DataFrame): DF input
- `write_mode`, `partition_date_mode`: Strategie
- `schema`, `table_flat`, `table_path`: Identificatori
- `pref` (STRING): Prefisso (es. "") 
- `source_folder`, `data_file_path`: Path file
- `source_format`, `delimiter`: Format param
- `last_update` (DATE): Watermark corrente
- `header` (BOOL): CSV aveva header?
- `effective_header_sep` (STRING): Separator header
- `add_partition_date` (BOOL): Aggiungi partition_date?
- `pdate_source`, `date_regex`: Para extraction data
- `rename_from_ddl` (BOOL): Rinomina da DDL?
- `config_row` (Row): Riga config completa
- `ddl_cols` (list): Colonne DDL (se rename=true)
- `ddl_table_full` (STRING): Path tabella DDL
- `add_file_source` (BOOL): Aggiungi file_source?
- `output_cols`, `key_cols`, `expected_types`: Para SCD2
- `prov_regex`, `zip_file_base`: Para validazione

**Output**:
- `DataFrame`: DF preprocessato

**Operazioni**:
1. Aggiungi `partition_date` (se `add_partition_date=true`)
   - Estrai da `pdate_source` (regex filename o blobpath)
   - Cast a DATE
2. Aggiungi `file_source` (se `add_file_source=true`)
   - Basename file input
3. Applica tipi attesi (cast colonne)
4. Allinea schema (add/drop colonne per match config)
5. Se SCD2: aggiungi colonne timeline (DATA_INIZIO_VALIDITA, FLAG_VALIDITA, etc.)

---

### Sezione 6: DQ Execution

#### `_validate_schema_and_run_dq(df: DataFrame, table_path: str, schema: str, table_flat: str, ...) -> DataFrame`
**Scopo**: Validazione schema target + esecuzione completa DQ (structure + checks + dedup)

**Input**:
- `df` (DataFrame): DF preprocessato
- `table_path`, `schema`, `table_flat`: Identificatori target
- `write_on_error_table_mode` (BOOL): Scrivi su error table?
- `check_structure_flag` (BOOL): Abilita structure validation?
- `check_content_flag` (BOOL): Abilita content checks?
- `check_dedup_flag` (BOOL): Abilita dedup?
- `current_run_id` (STRING): Run ID

**Output**:
- `DataFrame`: DF cleaned (rejects rimossi)

**Side-effects**:
- Scrive rejects quarantena table (se flag=true)
- Log DQ record

**Sequenza**:
1. Leggi config struttura da `{schema}_struct_config`
2. Valida presenza/tipo colonne vs atteso
   - Aggiungi/rimuovi colonne per match (on_missing_cols/on_extra_cols)
   - Scrivi rejects quarantena se on_missing_cols="fail"
3. Esegui check contenuto (if `check_content_flag=true`)
   - Leggi `{schema}_checks_config`
   - Esegui ogni check (WHERE clause)
   - Filtra pass (>= threshold)
   - Scrivi rejects quarantena
4. Dedup (if `check_dedup_flag=true`)
   - Leggi `{schema}_reducetopk_config`
   - Group by PK, mantieni N più recenti
   - Scrivi rejects quarantena
5. Return DF cleaned

---

### Sezione 7: Write Dispatch

#### `_dispatch_write(df: DataFrame, write_mode: str, table_path: str, schema: str, table_flat: str, ...) -> None`
**Scopo**: Dispatch writer appropriato basato write_mode (append/overwrite/scd2)

**Input**:
- `df` (DataFrame): DF ready to write (cleaned from DQ)
- `write_mode` (STRING): "append" | "overwrite" | "scd2"
- `table_path` (STRING): Path target (abfss://...)
- `schema`, `table_flat` (STRING): Identificatori
- `partition_date_mode` (STRING): Para SCD2 logic
- `raw_name` (STRING | None): Nome file (se static_file mode)
- `output_cols` (list): Colonne output (para SCD2)
- `key_cols` (list): Chiavi (para SCD2)
- `scd_date` (date | None): Data SCD2 (para merge timeline)
- `scd_ignore_cols` (list | None): Colonne ignore (para SCD2)

**Output**: None (write side-effect)

**Dispatch Logic**:

**Se write_mode == "append"**:
```python
df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table_path)
```

**Se write_mode == "overwrite"**:
```python
df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(table_path)
```

**Se write_mode == "scd2"**:
```python
# Merge SCD2 logic con:
# - target table {schema}.{table_flat}
# - join condition su key_cols
# - set DATA_FINE_VALIDITA = scd_date per old versioni
# - insert righe nuove con DATA_INIZIO_VALIDITA = scd_date, FLAG_VALIDITA=true
# - ignora colonne da scd_ignore_cols nel merge
```

---

### Sezione 8: Logging & Commit

#### `build_pipeline_log_record(table_name: str, write_mode: str, run_id: str, outcome: str, source_folder: str, current_reference_date: date, error_details: str = None) -> dict`
**Scopo**: Costruisce record log per ingestion_logs table

**Input**:
- `table_name` (STRING): Nome tabella (schema.table)
- `write_mode` (STRING): Modalità write
- `run_id` (STRING): Run ID pipeline
- `outcome` (STRING): "SUCCESS" | "FAILED" | "WARNING" | "SKIPPED"
- `source_folder` (STRING): Cartella sorgente blob
- `current_reference_date` (DATE): Data elaborazione
- `error_details` (STRING, opzionale): Stack trace (max 1500 char)

**Output**:
- `dict`: Record pronto per append log

**Campi Record**:
```
{
    "table_name": table_name,
    "write_mode": write_mode,
    "run_id": run_id,
    "outcome": outcome,
    "source_folder": source_folder,
    "execution_time": datetime.now(ZoneInfo("Europe/Rome")),
    "rows_processed": (count se available, else -1),
    "rows_successful": (count se available, else -1),
    "rows_failed": (count se available, else -1),
    "error_message": error_details,
    "reference_date": current_reference_date,
}
```

---

#### `flush_pipeline_logs(spark, log_table_path: str, log_records: list) -> None`
**Scopo**: Batch write tutti log record accumulate in memoria

**Input**:
- `spark`: Sessione Spark
- `log_table_path` (STRING): Path tabella ingestion_logs (abfss://...)
- `log_records` (list[dict]): Record log accumulate

**Output**: None (write side-effect)

**Operazione**:
```python
if log_records:
    log_df = spark.createDataFrame(log_records, schema=INGESTION_LOG_SCHEMA)
    log_df.write.format("delta").mode("append").saveAsTable(log_table_path)
```

---

#### `_decide_last_update_commit(write_mode: str, partition_date_mode: str, last_update: date, scd_date: date, last_update_config: date, ...) -> tuple`
**Scopo**: Decidi quale data scrivere su LAST_UPDATE in config table

**Input**:
- `write_mode` (STRING): "append" | "overwrite" | "scd2"
- `partition_date_mode` (STRING): "blobpath" | "filename_regex" | "static_file" | "none"
- `last_update` (DATE): Data risoluta (file più recente)
- `scd_date` (DATE | None): Data SCD2
- `last_update_config` (DATE): Data config corrente
- `schema_table`, `table_flat` (STRING): Para log

**Output**:
- `tuple`: (TARGET_TABLE, NEW_LAST_UPDATE)

**Logica Decisione**:
- Se write_mode="scd2" e scd_date presente → NEW_LAST_UPDATE = scd_date
- Se partition_date_mode="static_file" → NEW_LAST_UPDATE = last_update_config (no avanza)
- Altrimenti → NEW_LAST_UPDATE = max(last_update, last_update_config)

**Return tuple** per batch MERGE update config table

---

## Guida al Debugging

### 1. Abilita Debug Logging

Helper `_dbg_df()` (sezione 3):
```python
_dbg_df(df_raw, "post-read", 20)
_dbg_df(df_preproc, "post-preprocess", 20)
_dbg_df(df_clean, "post-dq", 20)
```

### 2. Checkpoint Debugging Chiave

Aggiungi a `process_single_table()`:
```python
# Dopo READ
print(f"  [LOG] File read: {data_file_path}")
print(f"  [LOG] Rows raw: {df_raw.count()}")

# Dopo PREPROCESS
print(f"  [LOG] Rows preproc: {df_preproc.count()}")
print(f"  [LOG] Cols: {df_preproc.columns}")

# Dopo DQ
print(f"  [LOG] Rows after DQ: {df_clean.count()}")
print(f"  [LOG] Rows rejected: {df_raw.count() - df_clean.count()}")
```

### 3. Ispeziona Configurazione

```python
# Print config row readable
row_dict = row.asDict()
for key in ['TARGET_TABLE', 'WRITE_MODE', 'BLOB_PATH', 'DELIMITER', 'PARTITION_DATE_SOURCE']:
    print(f"  {key}: {row_dict[key]}")
```

### 4. Consulta Tabelle Quarantena

```python
# Righe scartate DQ
spark.table(f"{schema}__{table}__checks_scarti").display()

# Conteggio rejects per check
rejects_df.groupBy("__dq_failed_checks").count().display()
```

### 5. Esamina Log Ingestion

```python
# Ultimi 10 run per tabella
spark.table("ingestion_logs") \
    .filter(col("table_name") == "schema.table") \
    .orderBy(col("execution_time").desc()) \
    .limit(10) \
    .display()
```

### 6. Traccia Logica Watermark

```python
# Watermark corrente
spark.table("config_ingestion_table") \
    .filter(col("TARGET_TABLE") == "schema.table") \
    .select("LAST_UPDATE", "PARTITION_DATE_SOURCE", "DATE_REGEX") \
    .display()

# Manuale resolve data
from datetime import datetime, timedelta
reference_date = datetime(2025, 1, 15)
lookback_date = reference_date - timedelta(days=60)
print(f"Scan range: {lookback_date.date()} to {reference_date.date()}")
```

### 7. Debug Read Fallito

```python
# List file in blob
dbutils.fs.ls("abfss://.../{BLOB_PATH}")

# Sample read
df_sample = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("delimiter", ";") \
    .load("abfss://.../file.csv")
df_sample.printSchema()
df_sample.limit(5).display()
```

### 8. Valida Conversioni Tipo

```python
# Registry tipi attesi
for col_name, expected_type in expected_types.items():
    print(f"  {col_name}: {expected_type}")

# Manual cast test
df_test = df.withColumn(
    "test_col",
    df["source_col"].cast(DoubleType())
)
```

---

## Problemi Comuni & Soluzioni

### Problema 1: Schema Mismatch on Write

**Sintomi**:
```
AnalysisException: Cannot write to table because it has a different
schema/partitioning than the data being written
```

**Cause Radice**:
1. Mismatch `partition_date` nome colonna (case sensitivity)
2. Colonne extra in input non in target schema
3. Mismatch tipo colonna (STRING vs DECIMAL)

**Soluzioni**:
```python
# 1. Verifica nome colonna partizione (case-sensitive)
assert "partition_date" in df.columns

# 2. Check colonne extra
extra = set(df.columns) - set(expected_cols)
if extra:
    print(f"Colonne extra: {extra}")
    df = df.drop(*extra)

# 3. Verifica tipi prima write
for field in df.schema.fields:
    expected = expected_cols[field.name]
    if str(field.dataType) != str(expected):
        print(f"Mismatch tipo: {field.name}: {field.dataType} != {expected}")
```

### Problema 2: DQ Rejects Troppo Alto

**Sintomi**:
```
Maggior parte righe in quarantena, check_scarti ha 95% dati
```

**Cause Radice**:
1. Threshold check troppo stretto (es. threshold=0 → 0% fallimento permesso)
2. Check condition scritto male (nome colonna sbagliato, logica invertita)
3. Mismatch tipo dato prima esecuzione check

**Soluzioni**:
```python
# 1. Ispeziona config check
spark.table(f"{schema}_checks_config") \
    .filter(col("table_name") == table_name) \
    .select("check_id", "check_condition", "check_threshold") \
    .display()

# 2. Test condition manualmente
spark.sql(f"""
    SELECT COUNT(*) as total, 
           SUM(CASE WHEN {check_condition} THEN 1 ELSE 0 END) as passed
    FROM {temp_view}
""").display()

# 3. Verifica tipi prima
df_typed = apply_expected_types(df, expected_types)
df_typed.printSchema()
```

### Problema 3: Risoluzione Data Partizione Fallisce

**Sintomi**:
```
Unable to extract partition date from path / filename
```

**Cause Radice**:
1. Regex pattern non match convenzione naming file
2. Blobpath non ha struttura cartelle data attesa (YYYY/MM/DD)
3. Nessun file trovato in finestra lookback

**Soluzioni**:
```python
# 1. Test regex data
import re
test_filename = "INV_20250115_DATA.csv.gz"
pattern = r"_(\d{4})(\d{2})(\d{2})_"
match = re.search(pattern, test_filename)
if match:
    print(f"Data match: {match.group(1)}-{match.group(2)}-{match.group(3)}")

# 2. List file reali
files = dbutils.fs.ls("abfss://...{blob_path}")
for f in files:
    print(f.path)

# 3. Espandi finestra lookback
lookback_days = 180  # Aumenta da 60
```

### Problema 4: SCD2 Merge Fallisce

**Sintomi**:
```
MergeIntoCommand failed / No key columns found in config
```

**Cause Radice**:
1. Config SCD2 non caricata (scd2_detail_map vuota)
2. Key columns non in DataFrame input
3. Tabella target non esiste yet

**Soluzioni**:
```python
# 1. Verifica config caricata
print(f"SCD2 detail keys: {scd2_detail_map.keys()}")
if target_table not in scd2_detail_map:
    print(f"ERRORE: {target_table} not in SCD2 config")

# 2. Check key columns presenti
detail = scd2_detail_map[target_table]
key_cols = detail["KEY_COLUMNS"].split(",")
for key_col in key_cols:
    assert key_col in df.columns, f"Key column {key_col} not found"

# 3. Assicura target esiste prima merge
if not spark.catalog.tableExists(target_full_name):
    print(f"WARNING: Target {target_full_name} non esiste, creazione...")
    ensure_delta_table_exists(target_full_name, df.schema)
```

### Problema 5: Watermark Non Aggiorna

**Sintomi**:
```
Stessi dati ingeriti domani
```

**Cause Radice**:
1. Write config table non committato
2. Errore durante commit (transazione rollback)
3. Logging skipped

**Soluzioni**:
```python
# 1. Update watermark manuale (recovery)
from datetime import datetime
from dateutil.tz import ZoneInfo
new_date = datetime.now(ZoneInfo("Europe/Rome")).date()
spark.sql(f"""
    UPDATE config_ingestion_table
    SET LAST_UPDATE = '{new_date}'
    WHERE TARGET_TABLE = 'schema.table'
""")

# 2. Verifica run precedente loggato
spark.table("ingestion_logs") \
    .filter(col("table_name") == "target_table") \
    .orderBy(col("execution_time").desc()) \
    .limit(1) \
    .display()
```

### Problema 6: Out-of-Memory File Read Grandi

**Sintomi**:
```
Java heap space / Driver failed
```

**Cause Radice**:
1. Read ZIP intera memoria prima estrazione
2. DataFrame collect troppi partition
3. Shuffle partitions troppo piccoli

**Soluzioni**:
```python
# 1. Stream estrai ZIP
# (Usa streaming unzip, non zip.extractall())

# 2. Aumenta Spark memory
spark.conf.set("spark.driver.memory", "16g")
spark.conf.set("spark.executor.memory", "8g")

# 3. Repartition post-read
df = df.repartition(200)

# 4. Check shuffle config
print(spark.conf.get("spark.sql.shuffle.partitions"))
```

---

## Recovery di Emergenza

### Reset Completo

```python
# 1. Clear ingestion log
spark.sql("TRUNCATE TABLE ingestion_logs")

# 2. Clear DQ log
spark.sql("TRUNCATE TABLE data_quality_log")

# 3. Reset watermark
spark.sql("""
    UPDATE config_ingestion_table
    SET LAST_UPDATE = DATE('2000-01-01')
    WHERE TARGET_TABLE = 'schema.table'
""")

# 4. Re-run
%run INV_main__nb
```

### Retry Fallito Ingestion

```python
# Aggiorna config retry SOLO tabella fallita
spark.sql("""
    UPDATE config_ingestion_table
    SET LAST_UPDATE = DATE_SUB(CURRENT_DATE(), 1)
    WHERE TARGET_TABLE = 'schema.table'
    AND ACTIVE_FLAG = true
""")

# Run main con filter single-table
tables = "['schema.table']"
%run INV_main__nb
```

---

**Ultimo Aggiornamento**: 5 Maggio 2026  
**Versione Framework**: 2.0 (Unified Delta + Storico)  
**Lingua**: Italiano (IT)
