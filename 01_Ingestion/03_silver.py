# Databricks notebook source
# MAGIC %md
# MAGIC # 03 – Silver
# MAGIC Legge `bronze.listings_raw` e `bronze.reviews_raw` e produce `silver.listings` e `silver.reviews`: dati **puliti, tipizzati e con le città integrate** (colonna `citta`).
# MAGIC Struttura del notebook:
# MAGIC 1. controlli di integrità su Bronze;
# MAGIC 2. esplorazione dei dati per decidere le regole di pulizia;
# MAGIC 3. scrittura di `silver.listings` e `silver.reviews`;
# MAGIC 4. verifiche di coerenza ed esplorazione del rating (per il grafico 4).
# MAGIC
# MAGIC Per i listings si usa solo l'**ultima rilevazione** di ogni città, perché Bronze è cumulativo.
# MAGIC Ordine di esecuzione: dopo 01a, 01b, 02a, 02b; prima di `04_gold`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

CATALOG = "esame_bigdata"
# 03_silver: legge solo le tabelle Bronze e scrive solo silver.listings e silver.reviews.
# Le tabelle Bronze sono caricate dai notebook 01a, 01b, 02a, 02b.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Controlli di integrità su Bronze
# MAGIC Verifica che la lettura dei CSV sia corretta: chiavi numeriche e uniche, nessuna riga "spezzata" dagli a capo nei testi.
# MAGIC **Esito:**
# MAGIC - listings: id tutti unici e numerici (12.376 Berlino, 7.493 Monaco); prezzo mancante per circa 1/3 degli annunci (4.219 e 2.413), normale su Inside Airbnb;
# MAGIC - reviews: `listing_id` e date tutti validi, ma **id recensione ripetuti** (6.625 Berlino, 1.152 Monaco) → indagati nelle celle successive.

# COMMAND ----------

# Integrità della lettura: le chiavi devono essere numeriche e uniche
l = spark.table(f"{CATALOG}.bronze.listings_raw")
# Bronze è cumulativo (upsert): per ogni città si tiene solo l'ultima rilevazione,
# così gli annunci non più presenti nei file recenti non vengono contati.
ultima = l.groupBy("citta").agg(F.max("data_rilevazione").alias("ultima_rilevazione"))
l = (l.join(ultima, "citta")
      .filter(F.col("data_rilevazione") == F.col("ultima_rilevazione"))
      .drop("ultima_rilevazione"))
r = spark.table(f"{CATALOG}.bronze.reviews_raw")

display(l.groupBy("citta").agg(
    F.count("*").alias("righe"),
    F.countDistinct("id").alias("id_distinti"),
    F.sum((~F.col("id").rlike("^[0-9]+$")).cast("int")).alias("id_non_numerici"),
    F.sum(F.col("price").isNull().cast("int")).alias("price_null"),
))

display(r.groupBy("citta").agg(
    F.count("*").alias("righe"),
    F.countDistinct("id").alias("id_distinti"),
    F.sum((~F.col("listing_id").rlike("^[0-9]+$")).cast("int")).alias("listing_id_non_numerici"),
    F.sum(F.to_date("date").isNull().cast("int")).alias("date_non_valide"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Diagnosi degli id recensione ripetuti
# MAGIC Le righe sono tutte distinte: le recensioni con lo stesso `id` hanno stesso recensore e stessa data ma **`listing_id` diverso**.
# MAGIC Non sono errori né duplicati: è **una stessa recensione attribuita a più annunci collegati** dello stesso host (unità gemelle). Nessuna riga viene eliminata.

# COMMAND ----------

# Diagnosi dei duplicati nelle recensioni
meta = ["citta", "data_rilevazione", "file_origine", "data_caricamento"]
cols_orig = [c for c in r.columns if c not in meta]

display(r.groupBy("citta").agg(
    F.count("*").alias("righe"),
    F.sum(F.col("id").isNull().cast("int")).alias("id_null"),
    F.sum((~F.col("id").rlike("^[0-9]+$")).cast("int")).alias("id_non_numerici"),
).join(
    r.select("citta", *cols_orig).distinct().groupBy("citta").count()
     .withColumnRenamed("count", "righe_distinte_intere"),
    "citta"
))

# Esempio di id duplicati, per vederli a occhio
dup_ids = r.groupBy("citta", "id").count().filter("count > 1")
display(r.join(dup_ids.select("citta", "id"), ["citta", "id"])
         .select("citta", "id", "listing_id", "date", "reviewer_id")
         .orderBy("citta", "id")
         .limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Chiave delle recensioni
# MAGIC Le coppie (`id`, `listing_id`) sono uniche in entrambe le città → la chiave di `silver.reviews` è (`citta`, `review_id`, `listing_id`).

# COMMAND ----------

display(r.groupBy("citta").agg(
    F.count("*").alias("righe"),
    F.countDistinct("id", "listing_id").alias("coppie_id_listing_distinte"),
    F.countDistinct("id").alias("recensioni_distinte"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Esplorazione prima della pulizia
# MAGIC Si osservano i dati grezzi per fissare regole di pulizia basate sui dati, non su supposizioni.
# MAGIC **Esito:**
# MAGIC - `room_type`: solo le 4 categorie standard, nessun valore vuoto → nessuna pulizia;
# MAGIC - prezzo: mediana 129 € (Berlino) e 204 € (Monaco), massimi estremi (10.025 € e 79.600 €) → nessuna cancellazione, si segnalano i valori anomali;
# MAGIC - la rilevazione di Monaco cade durante l'**Oktoberfest**: i prezzi di Monaco sono gonfiati (limite interpretativo);
# MAGIC - `accommodates`: da 1 a 16, nessun valore mancante;
# MAGIC - rating: tra 0 e 5, con un solo annuncio a 0 (Berlino).

# COMMAND ----------

l = spark.table(f"{CATALOG}.bronze.listings_raw")
prezzo = F.expr("try_cast(regexp_replace(price, '[$,]', '') as double)")

# Tipologie di alloggio
display(l.groupBy("citta", "room_type").count().orderBy("citta", F.desc("count")))

# Prezzo: distribuzione e code
display(l.withColumn("p", prezzo).groupBy("citta").agg(
    F.count("p").alias("con_prezzo"),
    F.min("p").alias("min"),
    F.expr("percentile(p, array(0.01, 0.25, 0.5, 0.75, 0.99))").alias("percentili_1_25_50_75_99"),
    F.max("p").alias("max"),
    F.sum((F.col("p") > 1000).cast("int")).alias("sopra_1000"),
))

# Ospiti, rating, annunci per host
display(l.groupBy("citta").agg(
    F.min(F.expr("try_cast(accommodates as int)")).alias("ospiti_min"),
    F.max(F.expr("try_cast(accommodates as int)")).alias("ospiti_max"),
    F.min(F.expr("try_cast(review_scores_rating as double)")).alias("rating_min"),
    F.max(F.expr("try_cast(review_scores_rating as double)")).alias("rating_max"),
    F.sum(F.col("review_scores_rating").isNull().cast("int")).alias("rating_null"),
    F.sum(F.col("accommodates").isNull().cast("int")).alias("ospiti_null"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verifica dei rating mancanti o nulli
# MAGIC Un solo annuncio ha rating 0 (non è un voto reale su Airbnb) → verrà trattato come mancante.
# MAGIC Tutti gli annunci senza rating sono annunci **senza recensioni**: il dato è coerente e si conserva.

# COMMAND ----------

rating = F.expr("try_cast(review_scores_rating as double)")
n_rec = F.expr("try_cast(number_of_reviews as int)")

display(l.groupBy("citta").agg(
    F.sum((rating == 0).cast("int")).alias("rating_zero"),
    F.sum((F.col("review_scores_rating").isNull() & (n_rec == 0)).cast("int")).alias("rating_null_senza_recensioni"),
    F.sum((F.col("review_scores_rating").isNull() & (n_rec > 0)).cast("int")).alias("rating_null_con_recensioni"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Scrittura di `silver.listings`
# MAGIC **Una riga = un annuncio** di una città nell'ultima rilevazione. Chiave: (`citta`, `listing_id`).
# MAGIC Regole di pulizia:
# MAGIC 1. solo l'ultima rilevazione di ogni città (Bronze è cumulativo);
# MAGIC 2. conversione dei tipi con `try_cast`: un valore non convertibile diventa null invece di bloccare la pipeline;
# MAGIC 3. prezzo: `"$1,250.00"` → `1250.00` **EUR per notte** (il `$` è un'etichetta di Inside Airbnb, la valuta è quella locale);
# MAGIC 4. nessun prezzo eliminato; due indicatori: `prezzo_valido` (presente e > 0) e `prezzo_anomalo` (oltre il 99° percentile **della propria città**);
# MAGIC 5. punteggi fuori dall'intervallo 1–5 → null;
# MAGIC 6. colonne rinominate in italiano; testi lunghi (descrizioni, URL, foto) lasciati in Bronze;
# MAGIC 7. eliminate solo righe senza id o duplicate sulla chiave (0 casi).
# MAGIC
# MAGIC **Esito:** Berlino 12.376 annunci (8.157 prezzo valido, 82 anomali, 2.238 senza rating); Monaco 7.493 (5.080, 51, 1.595).

# COMMAND ----------

# SILVER LISTINGS: una riga = un annuncio di una città in una rilevazione. Chiave: (citta, listing_id)
# Regole di pulizia:
# 1. tipizzazione con try_cast: valori non convertibili -> null
# 2. prezzo: "$1,250.00" -> 1250.00 EUR/notte (il "$" è un'etichetta di Inside Airbnb, la valuta è EUR)
#    nessun prezzo eliminato; flag prezzo_valido (non null e > 0) e prezzo_anomalo (> 99° percentile della città)
# 3. punteggi fuori dall'intervallo 1-5 -> null (1 caso: rating 0 a Berlino)
# 4. eliminate solo righe senza id o duplicate sulla chiave

def num(col, tipo):
    return F.expr(f"try_cast(`{col}` as {tipo})")

def booleano(col):
    return F.when(F.col(col) == "t", True).when(F.col(col) == "f", False)

def voto(col):
    v = num(col, "double")
    return F.when(v.between(1, 5), v)

l = spark.table(f"{CATALOG}.bronze.listings_raw")

base = (l.select(
        "citta",
        "data_rilevazione",
        num("id", "bigint").alias("listing_id"),
        F.col("name").alias("nome"),
        num("host_id", "bigint").alias("host_id"),
        num("host_since", "date").alias("host_since"),
        booleano("host_is_superhost").alias("host_is_superhost"),
        F.col("neighbourhood_group_cleansed").alias("distretto"),
        F.col("neighbourhood_cleansed").alias("quartiere"),
        num("latitude", "double").alias("latitudine"),
        num("longitude", "double").alias("longitudine"),
        F.col("property_type").alias("tipo_proprieta"),
        F.col("room_type").alias("tipo_alloggio"),
        num("accommodates", "int").alias("ospiti_max"),
        num("bedrooms", "int").alias("camere"),
        num("beds", "int").alias("letti"),
        F.expr("try_cast(regexp_replace(price, '[$,]', '') as decimal(10,2))").alias("prezzo_eur_notte"),
        num("minimum_nights", "int").alias("notti_minime"),
        num("availability_365", "int").alias("disponibilita_365"),
        num("number_of_reviews", "int").alias("n_recensioni_dichiarate"),
        num("first_review", "date").alias("prima_recensione"),
        num("last_review", "date").alias("ultima_recensione"),
        voto("review_scores_rating").alias("rating"),
        voto("review_scores_accuracy").alias("rating_accuratezza"),
        voto("review_scores_cleanliness").alias("rating_pulizia"),
        voto("review_scores_checkin").alias("rating_checkin"),
        voto("review_scores_communication").alias("rating_comunicazione"),
        voto("review_scores_location").alias("rating_posizione"),
        voto("review_scores_value").alias("rating_qualita_prezzo"),
        num("reviews_per_month", "double").alias("recensioni_mese"),
        booleano("instant_bookable").alias("prenotazione_immediata"),
    )
    .filter(F.col("listing_id").isNotNull())
    .dropDuplicates(["citta", "listing_id"])
    .withColumn("prezzo_valido", F.coalesce(F.col("prezzo_eur_notte") > 0, F.lit(False)))
)

# soglia del 99° percentile calcolata per città, solo sui prezzi validi
soglie = (base.filter("prezzo_valido")
    .groupBy("citta")
    .agg(F.expr("percentile(prezzo_eur_notte, 0.99)").alias("soglia_p99")))

silver_listings = (base.join(soglie, "citta", "left")
    .withColumn("prezzo_anomalo", F.coalesce(F.col("prezzo_eur_notte") > F.col("soglia_p99"), F.lit(False)))
    .drop("soglia_p99"))

(silver_listings.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.listings"))
print("Creata silver.listings")
display(spark.table(f"{CATALOG}.silver.listings").groupBy("citta").agg(
    F.count("*").alias("annunci"),
    F.sum(F.col("prezzo_valido").cast("int")).alias("prezzo_valido"),
    F.sum(F.col("prezzo_anomalo").cast("int")).alias("prezzo_anomalo"),
    F.sum(F.col("rating").isNull().cast("int")).alias("rating_null"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scrittura di `silver.reviews`
# MAGIC **Una riga = una recensione attribuita a un annuncio.** Chiave: (`citta`, `review_id`, `listing_id`).
# MAGIC Regole:
# MAGIC 1. conversione dei tipi; scartate righe senza id o data (0 casi);
# MAGIC 2. testo del commento e nome del recensore lasciati in Bronze (non usati, dati personali);
# MAGIC 3. tenute solo le recensioni il cui annuncio esiste in `silver.listings` (verifica del join): **0 recensioni escluse**;
# MAGIC 4. `n_annunci_recensione` indica a quanti annunci è attribuita la stessa recensione (> 1 = recensione condivisa).
# MAGIC
# MAGIC **Esito:** Berlino 708.768 righe (702.143 recensioni distinte, 20/06/2009 → 20/09/2026); Monaco 248.788 (247.636 distinte, 04/06/2011 → 25/09/2026).
# MAGIC Le ultime date sono di poco successive alla rilevazione perché lo scraping dura alcuni giorni.

# COMMAND ----------

# SILVER REVIEWS: una riga = una recensione attribuita a un annuncio. Chiave: (citta, review_id, listing_id)
# Regole di pulizia:
# 1. tipizzazione con try_cast; scartate righe senza id o data
# 2. comments e reviewer_name restano solo in Bronze (non usati nelle analisi)
# 3. escluse le recensioni il cui annuncio non è presente in silver.listings (conteggio mostrato)
# 4. n_annunci_recensione = a quanti annunci è attribuita la stessa recensione (>1 = condivisa)
from pyspark.sql import Window

r = spark.table(f"{CATALOG}.bronze.reviews_raw")
annunci = spark.table(f"{CATALOG}.silver.listings").select("citta", "listing_id")

reviews_tip = (r.select(
        "citta",
        "data_rilevazione",
        num("id", "bigint").alias("review_id"),
        num("listing_id", "bigint").alias("listing_id"),
        num("date", "date").alias("data_recensione"),
        num("reviewer_id", "bigint").alias("reviewer_id"),
    )
    .filter("review_id IS NOT NULL AND listing_id IS NOT NULL AND data_recensione IS NOT NULL")
    .dropDuplicates(["citta", "review_id", "listing_id"])
)

print("Recensioni senza annuncio corrispondente (escluse):")
display(reviews_tip.join(annunci, ["citta", "listing_id"], "left_anti").groupBy("citta").count())

silver_reviews = (reviews_tip
    .join(annunci, ["citta", "listing_id"], "left_semi")
    .withColumn("n_annunci_recensione",
                F.count("*").over(Window.partitionBy("citta", "review_id")))
)

(silver_reviews.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.reviews"))
print("Creata silver.reviews")
display(spark.table(f"{CATALOG}.silver.reviews").groupBy("citta").agg(
    F.count("*").alias("righe"),
    F.countDistinct("review_id").alias("recensioni_distinte"),
    F.min("data_recensione").alias("prima"),
    F.max("data_recensione").alias("ultima"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verifica di coerenza
# MAGIC Confronto tra le recensioni **dichiarate** nei listings (`number_of_reviews`) e quelle **contate** in `silver.reviews`.
# MAGIC **Esito:** coincidono per tutti gli annunci di entrambe le città (0 differenze). Le due fonti sono indipendenti: il dataset è coerente e la pulizia non ha perso dati.
# MAGIC Il totale dichiarato è pari alle righe (non alle recensioni distinte): anche Inside Airbnb conta una recensione condivisa su ogni annuncio.

# COMMAND ----------

# Coerenza: recensioni dichiarate nei listings vs recensioni contate in silver.reviews
sl = spark.table(f"{CATALOG}.silver.listings")
sr = spark.table(f"{CATALOG}.silver.reviews")

contate = sr.groupBy("citta", "listing_id").agg(F.count("*").alias("n_contate"))

confronto = (sl.join(contate, ["citta", "listing_id"], "left")
    .withColumn("n_contate", F.coalesce("n_contate", F.lit(0)))
    .withColumn("differenza", F.col("n_recensioni_dichiarate") - F.col("n_contate")))

display(confronto.groupBy("citta").agg(
    F.sum("n_recensioni_dichiarate").alias("tot_dichiarate"),
    F.sum("n_contate").alias("tot_contate"),
    F.sum((F.col("differenza") == 0).cast("int")).alias("annunci_coincidenti"),
    F.sum((F.col("differenza") != 0).cast("int")).alias("annunci_diversi"),
    F.max(F.abs("differenza")).alias("differenza_max"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Esplorazione del rating per il grafico 4 (rating ≥ 4)
# MAGIC Confronto tra fasce da 0,1 e da 0,25 per scegliere come rappresentare la distribuzione.
# MAGIC **Esito:** 9.979 (Berlino) e 5.755 (Monaco) annunci con rating ≥ 4; punteggio pieno 25,5% contro 35,9%; mediana 4,86 contro 4,90.
# MAGIC Scelta: fasce da 0,1, che mostrano meglio dove si concentrano i dati.

# COMMAND ----------

CATALOG = 'esame_bigdata'
# Esplorazione rating >= 4: confronto fasce da 0,1 e da 0,25
r4 = spark.table(f"{CATALOG}.silver.listings").filter("rating >= 4")

# arrotondo prima a 2 decimali per evitare errori di virgola mobile (es. 4.3 letto come 4.2999...)
centesimi = F.round(F.col("rating") * 100)

display(r4.groupBy("citta").agg(
    F.count("*").alias("annunci_rating_ge4"),
    F.sum((F.col("rating") == 5).cast("int")).alias("esattamente_5"),
    F.expr("percentile(rating, array(0.1, 0.25, 0.5, 0.75, 0.9))").alias("percentili_10_25_50_75_90"),
))

# fasce da 0,1 (5,0 a parte)
display(r4.withColumn("fascia_01", F.when(F.col("rating") == 5, F.lit(5.0))
                                     .otherwise(F.floor(centesimi / 10) / 10))
          .groupBy("citta", "fascia_01").count().orderBy("citta", "fascia_01"))

# fasce da 0,25 (5,0 a parte)
display(r4.withColumn("fascia_025", F.when(F.col("rating") == 5, F.lit(5.0))
                                      .otherwise(F.floor(centesimi / 25) * 0.25))
          .groupBy("citta", "fascia_025").count().orderBy("citta", "fascia_025"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Distribuzione completa del rating (1–5)
# MAGIC Serve a valutare il filtro della traccia (solo rating ≥ 4): gli annunci con rating ≥ 4 sono il **98,4%** (Berlino) e il **97,6%** (Monaco) di quelli valutati, quindi il filtro esclude solo una coda quasi vuota.
# MAGIC Sotto il 4 si vedono solo piccoli picchi su valori tondi (1, 2, 3): annunci con pochissime recensioni, dove la media coincide con un singolo voto.

# COMMAND ----------

# Esplorazione rating: distribuzione completa da 1 a 5, fasce da 0,25
# (contesto per il grafico 4, che per traccia usa solo rating >= 4)
rt = spark.table(f"{CATALOG}.silver.listings").filter("rating IS NOT NULL")

# arrotondo prima a 2 decimali per evitare errori di virgola mobile
centesimi = F.round(F.col("rating") * 100)

# Quanti annunci hanno un rating e che quota sta da 4 in su
display(rt.groupBy("citta").agg(
    F.count("*").alias("annunci_con_rating"),
    F.sum((F.col("rating") >= 4).cast("int")).alias("rating_ge4"),
    F.round(F.avg((F.col("rating") >= 4).cast("int")) * 100, 1).alias("quota_ge4_pct"),
))

# Fasce da 0,25: 1,00-1,24 · 1,25-1,49 · … · 4,75-4,99 · 5,0 (punteggio pieno)
fasce = (rt.withColumn("fascia_025",
                       F.when(F.col("rating") == 5, F.lit(5.0))
                        .otherwise(F.floor(centesimi / 25) * 0.25))
           .groupBy("citta", "fascia_025").count())

display(fasce
    .withColumn("quota_pct", F.round(F.col("count") * 100 / F.sum("count").over(Window.partitionBy("citta")), 2))
    .orderBy("citta", "fascia_025"))