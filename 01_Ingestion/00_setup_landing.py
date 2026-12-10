# Databricks notebook source
# MAGIC %md
# MAGIC # 00 – Setup del layer Landing
# MAGIC I file CSV scaricati da Inside Airbnb sono stati caricati nel volume gestito `esame_bigdata.landing.data_landing`.
# MAGIC Questo notebook li organizza per **città** e **data di rilevazione**, così il percorso stesso documenta la provenienza:
# MAGIC `/Volumes/esame_bigdata/landing/data_landing/<citta>/<AAAA-MM-GG>/<file>.csv`
# MAGIC
# MAGIC Il volume conserva i file sorgente così come sono: **non è il layer Bronze**. Eseguito una sola volta.
# MAGIC
# MAGIC **Passo 1 – Contenuto del volume dopo il caricamento**

# COMMAND ----------

CATALOG = "esame_bigdata"   # ← il tuo catalog
BASE = f"/Volumes/esame_bigdata/landing/data_landing"
display(dbutils.fs.ls(BASE))

# COMMAND ----------

# MAGIC %md
# MAGIC **Passo 2 – Spostamento nelle cartelle città/rilevazione**
# MAGIC `dbutils.fs.mv` sposta ogni file nella sua cartella (creata automaticamente se non esiste) e gli assegna il nome standard `listings.csv` / `reviews.csv`.

# COMMAND ----------

CATALOG = "esame_bigdata"
BASE = f"/Volumes/esame_bigdata/landing/data_landing"

spostamenti = {
    "listings_B.csv": "berlin/2026-09-19/listings.csv",
    "reviews_B.csv":  "berlin/2026-09-19/reviews.csv",
    "listings_M.csv": "munich/2026-09-23/listings.csv",
    "reviews_M.csv":  "munich/2026-09-23/reviews.csv",
}

for origine, destinazione in spostamenti.items():
    dbutils.fs.mv(f"{BASE}/{origine}", f"{BASE}/{destinazione}")
    print(f"{origine}  →  {destinazione}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Passo 3 – Verifica:** devono risultare due file in `berlin/2026-09-19/` e due in `munich/2026-09-23/`, e nessun file nella radice del volume.

# COMMAND ----------

for citta in dbutils.fs.ls(BASE):
    for rilevazione in dbutils.fs.ls(citta.path):
        display(dbutils.fs.ls(rilevazione.path))