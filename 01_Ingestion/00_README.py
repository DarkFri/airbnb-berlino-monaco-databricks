# Databricks notebook source
# MAGIC %md
# MAGIC # Project Work – Medallion Architecture su Databricks
# MAGIC ## Confronto Airbnb: Berlino vs Monaco di Baviera
# MAGIC
# MAGIC **Fonte dati:** Inside Airbnb (insideairbnb.com/get-the-data), file dettagliati `listings.csv.gz` e `reviews.csv.gz`, decompressi in locale prima del caricamento.
# MAGIC
# MAGIC | Città | Rilevazione | Annunci | Recensioni |
# MAGIC |---|---|---|---|
# MAGIC | Berlino (`berlin`) | 19/09/2026 | 12.376 | 708.768 |
# MAGIC | Monaco di Baviera (`munich`) | 23/09/2026 | 7.493 | 248.788 |
# MAGIC
# MAGIC **Catalog:** `esame_bigdata` – schemi `landing`, `bronze`, `silver`, `gold`. Le due città convivono nelle stesse tabelle, distinte dalla colonna `citta`.
# MAGIC
# MAGIC ### Ordine di esecuzione
# MAGIC | # | Notebook | Legge | Scrive |
# MAGIC |---|---|---|---|
# MAGIC | 1 | `00_setup_landing` | volume | organizza i file per città/rilevazione (una tantum) |
# MAGIC | 2 | `01a_bronze_listings_berlin` | volume | `bronze.listings_raw` (righe di Berlino) |
# MAGIC | 3 | `01b_bronze_listings_munich` | volume | `bronze.listings_raw` (righe di Monaco) |
# MAGIC | 4 | `02a_bronze_reviews_berlin` | volume | `bronze.reviews_raw` (righe di Berlino) |
# MAGIC | 5 | `02b_bronze_reviews_munich` | volume | `bronze.reviews_raw` (righe di Monaco) |
# MAGIC | 6 | `03_silver` | Bronze | `silver.listings`, `silver.reviews` |
# MAGIC | 7 | `04_gold` | Silver | 7 tabelle Gold |
# MAGIC | 8 | Dashboard *Airbnb – Berlino vs Monaco di Baviera* | Gold | — |
# MAGIC
# MAGIC I notebook Bronze che scrivono sulla stessa tabella vanno eseguiti **uno alla volta**, mai in contemporanea.
# MAGIC Tutta la pipeline è **rieseguibile**: Bronze usa un upsert (MERGE) per città, Silver e Gold sovrascrivono le tabelle (overwrite), quindi una nuova esecuzione non duplica i dati.