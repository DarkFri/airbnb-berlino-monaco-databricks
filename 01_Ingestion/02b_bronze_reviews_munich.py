# Databricks notebook source
# MAGIC %md
# MAGIC # 02b – Bronze: reviews – Monaco di Baviera
# MAGIC Legge `munich/2026-09-23/reviews.csv` (versione dettagliata Inside Airbnb) dal volume e lo carica in `bronze.reviews_raw`
# MAGIC con un **upsert (MERGE)** sulla chiave (`citta`, `id`, `listing_id`): la stessa recensione può essere attribuita a più annunci collegati,
# MAGIC quindi `id` da solo non è univoco. Aggiorna le recensioni già presenti, inserisce le nuove, non cancella quelle assenti.
# MAGIC Il merge tocca **solo** le righe di Berlino. Nessuna pulizia: tutte le colonne restano stringhe;
# MAGIC si aggiungono città, data di rilevazione, file di origine e orario di caricamento.
# MAGIC Da eseguire uno alla volta, mai in contemporanea con `02a_bronze_reviews_berlin`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Parametri
# MAGIC Città, data di rilevazione, file da leggere, tabella di destinazione, chiave del MERGE e colonne attese.
# MAGIC È l'**unica cella che cambia** tra i quattro notebook Bronze.
# MAGIC Opzioni di lettura del CSV:
# MAGIC - `header = true`: la prima riga contiene i nomi delle colonne;
# MAGIC - `multiLine`, `quote = "`, `escape = "`: descrizioni e commenti contengono virgolette, virgole e a capo; senza queste opzioni le righe si spezzerebbero;
# MAGIC - `inferSchema = false`: in Bronze tutte le colonne restano **stringhe**; la tipizzazione si fa in Silver.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

CATALOG = "esame_bigdata"
BASE = f"/Volumes/{CATALOG}/landing/data_landing"

CITTA = "munich"
DATA_RILEVAZIONE = "2026-09-23"
NOME_FILE = "reviews.csv"
TABELLA = f"{CATALOG}.bronze.reviews_raw"
CHIAVE = ["id", "listing_id"]                      # una recensione può essere attribuita a più annunci
COLONNE_ATTESE = ["listing_id", "id", "date", "reviewer_id"]

# Parametri di lettura: i commenti contengono virgolette, virgole e a capo; tutto come stringa (tipizzazione in Silver)
OPZIONI_CSV = {"header": "true", "multiLine": "true", "quote": '"', "escape": '"',
               "inferSchema": "false", "encoding": "UTF-8"}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Lettura con controlli (non scrive nulla)
# MAGIC Legge il file dal volume e aggiunge i metadati di provenienza: `citta`, `data_rilevazione`, `file_origine`, `data_caricamento`.
# MAGIC Prima di scrivere verifica che: le colonne attese siano presenti, il file non sia vuoto, le chiavi siano uniche (requisito del MERGE).
# MAGIC Se un controllo fallisce il notebook si ferma e **la tabella esistente non viene toccata**.

# COMMAND ----------

percorso = f"{BASE}/{CITTA}/{DATA_RILEVAZIONE}/{NOME_FILE}"
df = spark.read.options(**OPZIONI_CSV).csv(percorso)

# controlli: se uno fallisce il notebook si ferma e la tabella NON viene toccata
mancanti = [c for c in COLONNE_ATTESE if c not in df.columns]
if mancanti:
    raise ValueError(f"{percorso}: colonne mancanti {mancanti}. Scrittura annullata.")

n = df.count()
if n == 0:
    raise ValueError(f"{percorso}: file vuoto. Scrittura annullata.")

dati = (df
    .withColumn("citta", F.lit(CITTA))
    .withColumn("data_rilevazione", F.lit(DATA_RILEVAZIONE).cast("date"))
    .withColumn("file_origine", F.col("_metadata.file_path"))
    .withColumn("data_caricamento", F.current_timestamp()))

# il MERGE richiede chiavi uniche nel file
duplicati = dati.groupBy(*CHIAVE).count().filter("count > 1").count()
if duplicati > 0:
    raise ValueError(f"{percorso}: {duplicati} chiavi duplicate su {CHIAVE}. Scrittura annullata.")

print(f"{CITTA}: {n} righe lette da {percorso}")
print(f"Chiavi uniche su {CHIAVE}: OK")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Scrittura con upsert (MERGE)
# MAGIC Bronze è **cumulativo**: aggiorna le righe già presenti, inserisce le nuove e non cancella quelle assenti dal file.
# MAGIC Accorgimenti:
# MAGIC - la condizione del MERGE è limitata alla **sola città del notebook**: le righe dell'altra città non possono essere modificate;
# MAGIC - una riga si aggiorna solo con dati della **stessa rilevazione o più recenti**, mai con dati più vecchi;
# MAGIC - nessuna evoluzione automatica dello schema: colonne diverse dalla tabella esistente → errore.
# MAGIC
# MAGIC Alternative valutate e scartate: overwrite totale (cancellerebbe l'altra città) e `replaceWhere` (sostituisce l'istantanea, non accumula).

# COMMAND ----------

# UPSERT (MERGE): aggiorna le righe esistenti, inserisce le nuove, NON cancella quelle assenti dal file.
# Accorgimenti:
#  - la condizione limita il merge alle sole righe di questa città (t.citta = CITTA)
#  - una riga si aggiorna solo con dati della stessa rilevazione o più recenti (mai tornare indietro)
#  - nessuna evoluzione automatica dello schema: colonne diverse = errore
condizione = (f"t.citta = '{CITTA}' AND t.citta = s.citta AND "
              + " AND ".join(f"t.{c} = s.{c}" for c in CHIAVE))

(DeltaTable.forName(spark, TABELLA).alias("t")
    .merge(dati.alias("s"), condizione)
    .whenMatchedUpdateAll(condition="s.data_rilevazione >= t.data_rilevazione")
    .whenNotMatchedInsertAll()
    .execute())

print(f"Upsert di {CITTA} completato su {TABELLA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Verifica
# MAGIC Conteggio delle righe per città e rilevazione (devono comparire **entrambe** le città) e storico Delta dell'ultima operazione (righe aggiornate / inserite).
# MAGIC In caso di errore la tabella si ripristina con `RESTORE TABLE <tabella> TO VERSION AS OF <n>`.

# COMMAND ----------

# devono comparire ENTRAMBE le città: quella appena caricata e l'altra, invariata
display(spark.table(TABELLA).groupBy("citta", "data_rilevazione").count().orderBy("citta"))

# cosa ha fatto l'ultimo merge (ripristino eventuale: RESTORE TABLE <tabella> TO VERSION AS OF n)
display(spark.sql(f"DESCRIBE HISTORY {TABELLA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics.numTargetRowsUpdated").alias("aggiornate"),
                F.col("operationMetrics.numTargetRowsInserted").alias("inserite"))
        .limit(5))