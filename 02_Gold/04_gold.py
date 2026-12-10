# Databricks notebook source
# MAGIC %md
# MAGIC # 04 – Gold
# MAGIC Legge `silver.listings` e `silver.reviews` e produce **7 tabelle Gold pronte per i 10 grafici** della dashboard.
# MAGIC Le trasformazioni sostanziali (join, conteggi, quote, classi) sono tutte qui: la dashboard legge le tabelle con `SELECT *` e si limita a filtrare e sommare.
# MAGIC
# MAGIC ### Criteri di progettazione
# MAGIC 1. **Gold pronta all'uso:** ogni tabella contiene già conteggi, quote %, ordinamenti ed etichette.
# MAGIC 2. **Organizzazione per campo di studio**, indicato dal prefisso del nome: `offerta_`, `host_`, `qualita_`, `attivita_`.
# MAGIC 3. **Una riga ha sempre lo stesso significato:** più grafici condividono una tabella solo se contano la stessa unità (annunci, host, recensioni) con la stessa granularità.
# MAGIC 4. **Confrontabilità:** Berlino ha circa 1,65 volte gli annunci di Monaco, quindi ogni distribuzione include la **quota % sul totale della città**.
# MAGIC
# MAGIC ### Le 7 tabelle
# MAGIC | Campo | Tabella | Una riga = | Grafici |
# MAGIC |---|---|---|---|
# MAGIC | Offerta | `offerta_riepilogo_citta` | città | 1 |
# MAGIC | Offerta | `offerta_composizione` | città × dimensione × modalità | 2, 7, 8 |
# MAGIC | Host | `host_distribuzione` | città × n. annunci gestiti | 3 |
# MAGIC | Qualità e prezzo | `qualita_distribuzione_rating` | città × fascia di punteggio | 4 |
# MAGIC | Qualità e prezzo | `qualita_prezzo_rating` | annuncio (dettaglio) | 6 |
# MAGIC | Attività | `attivita_recensioni_mensili` | città × mese | 5 |
# MAGIC | Attività | `attivita_annunci` | città × dimensione × modalità | 9, 10 |
# MAGIC
# MAGIC **Alternative scartate:** una tabella per grafico (sconsigliata dalla traccia, duplica logica identica: i grafici 7-8 e 9-10 hanno la stessa granularità); un'unica tabella di dettaglio (sposterebbe nella dashboard aggregazioni sostanziali); un'unica tabella lunga generica (mescolerebbe unità diverse nella stessa misura).
# MAGIC
# MAGIC Tutte le tabelle sono Delta gestite scritte in **overwrite**: il notebook è rieseguibile senza duplicare dati.
# MAGIC Ordine di esecuzione: dopo `03_silver`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configurazione
# MAGIC Lettura delle tabelle Silver e funzione `scrivi_gold()`, che salva ogni tabella sempre nello stesso modo (Delta gestita, overwrite).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

CATALOG = "esame_bigdata"
sl = spark.table(f"{CATALOG}.silver.listings")
sr = spark.table(f"{CATALOG}.silver.reviews")

def scrivi_gold(df, nome):
    """Salva df come tabella Delta gestita in gold, sovrascrivendo (pipeline rieseguibile)."""
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.gold.{nome}"))
    print(f"Creata {CATALOG}.gold.{nome}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Base comune "annunci arricchiti" (non salvata)
# MAGIC Una riga per annuncio, punto di partenza di tutte le tabelle. Il calcolo comune si fa una sola volta.
# MAGIC - **collegamento recensioni → annunci:** recensioni contate per annuncio e data della prima recensione (left join: gli annunci senza recensioni restano con 0);
# MAGIC - campi derivati: etichetta italiana e ordine della tipologia, classe di recensioni (0, 1-10, 11-20…), anno della prima recensione, fascia di rating (solo ≥ 4), numero di annunci dell'host **nel dataset**.
# MAGIC
# MAGIC **Controllo:** 12.376 / 7.493 annunci, 708.768 / 248.788 recensioni attribuite, 7.923 / 5.740 host, nessun host mancante.

# COMMAND ----------

# BASE COMUNE "annunci arricchiti" – una riga = un annuncio (citta, listing_id)
# Non viene salvata: è il punto di partenza di tutte le tabelle Gold.

# 1. recensioni per annuncio + data della prima recensione
rec_per_annuncio = (sr.groupBy("citta", "listing_id").agg(
    F.count("*").alias("n_recensioni"),
    F.min("data_recensione").alias("data_prima_recensione"),
))

# tipologia: etichetta italiana e ordine fisso
tipo_it = (F.when(F.col("tipo_alloggio") == "Entire home/apt", "Intero alloggio")
            .when(F.col("tipo_alloggio") == "Private room", "Stanza privata")
            .when(F.col("tipo_alloggio") == "Shared room", "Stanza condivisa")
            .when(F.col("tipo_alloggio") == "Hotel room", "Camera d'hotel")
            .otherwise("Altro"))
ordine_tipo = (F.when(F.col("tipo_alloggio") == "Entire home/apt", 1)
                .when(F.col("tipo_alloggio") == "Private room", 2)
                .when(F.col("tipo_alloggio") == "Shared room", 3)
                .when(F.col("tipo_alloggio") == "Hotel room", 4)
                .otherwise(5))

# rating arrotondato a 2 decimali prima di troncare (evita errori di virgola mobile)
centesimi = F.round(F.col("rating") * 100)

# 2. join annunci ↔ recensioni (left: gli annunci senza recensioni restano con 0) + campi derivati
annunci = (sl.join(rec_per_annuncio, ["citta", "listing_id"], "left")
    .withColumn("n_recensioni", F.coalesce("n_recensioni", F.lit(0)))
    .withColumn("tipo_alloggio_it", tipo_it)
    .withColumn("ordine_tipologia", ordine_tipo)
    .withColumn("classe_inizio",
                F.when(F.col("n_recensioni") == 0, F.lit(0))
                 .otherwise(F.floor((F.col("n_recensioni") - 1) / 10) * 10 + 1).cast("int"))
    .withColumn("classe_recensioni",
                F.when(F.col("n_recensioni") == 0, F.lit("Nessuna recensione"))
                 .otherwise(F.concat(F.col("classe_inizio").cast("string"), F.lit("-"),
                                     (F.col("classe_inizio") + 9).cast("string"))))
    .withColumn("anno_prima_recensione", F.year("data_prima_recensione"))
    .withColumn("fascia_rating", F.when(F.col("rating") >= 4, F.floor(centesimi / 10) / 10))
    .withColumn("n_annunci_host", F.count("*").over(Window.partitionBy("citta", "host_id")))
)

# controllo
display(annunci.groupBy("citta").agg(
    F.count("*").alias("annunci"),
    F.sum("n_recensioni").alias("recensioni_attribuite"),
    F.sum((F.col("n_recensioni") == 0).cast("int")).alias("senza_recensioni"),
    F.sum(F.col("fascia_rating").isNotNull().cast("int")).alias("con_rating_ge4"),
    F.countDistinct("host_id").alias("host_distinti"),
    F.sum(F.col("host_id").isNull().cast("int")).alias("host_id_null"),
    F.min("anno_prima_recensione").alias("primo_anno"),
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Offerta – `offerta_riepilogo_citta` (grafico 1)
# MAGIC **Una riga = una città.** Numero di annunci (grafico 1) e indicatori di sintesi: host, annunci per host, prezzo e rating **mediani** (la mediana non è influenzata dai valori estremi), recensioni **distinte**, periodo coperto.
# MAGIC **Esito:** Berlino 12.376 annunci, 7.923 host (1,56 annunci/host), prezzo mediano 129,5 €, rating mediano 4,86; Monaco 7.493, 5.740 host (1,31), 204 €, 4,89.

# COMMAND ----------

# GOLD – OFFERTA_RIEPILOGO_CITTA
# Una riga = una città. Chiave: citta
# Origine: base "annunci arricchiti" + silver.reviews
# Utilizzo: grafico 1 (annunci per città) e indicatori di sintesi della dashboard

# nome leggibile della città (riusato anche nelle tabelle successive)
nome_citta = (F.when(F.col("citta") == "berlin", "Berlino")
               .when(F.col("citta") == "munich", "Monaco di Baviera")
               .otherwise(F.col("citta")))

riepilogo_annunci = annunci.groupBy("citta", "data_rilevazione").agg(
    F.count("*").alias("n_annunci"),
    F.countDistinct("host_id").alias("n_host"),
    F.sum(F.col("prezzo_valido").cast("int")).alias("n_annunci_con_prezzo"),
    F.expr("percentile(CASE WHEN prezzo_valido THEN prezzo_eur_notte END, 0.5)").alias("prezzo_mediano_eur_notte"),
    F.expr("percentile(rating, 0.5)").alias("rating_mediano"),
    F.sum((F.col("n_recensioni") > 0).cast("int")).alias("n_annunci_con_recensioni"),
)

riepilogo_recensioni = sr.groupBy("citta").agg(
    F.countDistinct("review_id").alias("n_recensioni_distinte"),
    F.min("data_recensione").alias("prima_recensione"),
    F.max("data_recensione").alias("ultima_recensione"),
)

offerta_riepilogo_citta = (riepilogo_annunci.join(riepilogo_recensioni, "citta")
    .withColumn("citta_nome", nome_citta)
    .withColumn("annunci_per_host", F.round(F.col("n_annunci") / F.col("n_host"), 2))
    .withColumn("prezzo_mediano_eur_notte", F.round("prezzo_mediano_eur_notte", 2))
    .select(
        "citta", "citta_nome", "data_rilevazione",
        "n_annunci", "n_host", "annunci_per_host",
        "n_annunci_con_prezzo", "prezzo_mediano_eur_notte",
        "rating_mediano",
        "n_annunci_con_recensioni", "n_recensioni_distinte",
        "prima_recensione", "ultima_recensione",
    ))

scrivi_gold(offerta_riepilogo_citta, "offerta_riepilogo_citta")
display(spark.table(f"{CATALOG}.gold.offerta_riepilogo_citta"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Offerta – `offerta_composizione` (grafici 2, 7, 8)
# MAGIC **Una riga = città × dimensione × modalità**, in formato "lungo":
# MAGIC - `dimensione = 'tipologia'` → grafico 2;
# MAGIC - `dimensione = 'ospiti_max'` → grafico 7 (annunci) e grafico 8 (recensioni attribuite: seconda misura della stessa riga).
# MAGIC
# MAGIC Tipologia e capacità sono due modi di dividere la stessa offerta: le righe hanno lo stesso significato e le stesse misure.
# MAGIC Funzioni riutilizzate anche in `attivita_annunci`:
# MAGIC - `distribuzione()`: conta annunci e recensioni per modalità;
# MAGIC - `completa_e_quote()`: aggiunge con 0 le modalità mancanti in una città (barre allineate) e calcola le quote % per città e dimensione.
# MAGIC
# MAGIC Le quote sono salvate **senza arrotondamento**: arrotondandole riga per riga, la somma delle classi aggregate nella dashboard risultava falsata. Il formato a 1 decimale è applicato solo in visualizzazione.
# MAGIC Somme e quote valgono **solo all'interno di una dimensione**.
# MAGIC **Esito:** interi alloggi 68,2% (Berlino) e 66,6% (Monaco); a 2 ospiti 45,7% e 47,7%.

# COMMAND ----------

# GOLD – OFFERTA_COMPOSIZIONE (formato lungo)
# Una riga = città × dimensione × modalità. Chiave: (citta, dimensione, modalita)
# Origine: base "annunci arricchiti"
# Utilizzo: grafico 2 (dimensione = 'tipologia'), grafici 7 e 8 (dimensione = 'ospiti_max')
# Le somme e le quote valgono SOLO all'interno di una dimensione.

def distribuzione(df, dimensione, col_modalita, col_ordine):
    """Conta annunci e recensioni attribuite per ogni modalità di una dimensione."""
    return (df.groupBy("citta",
                       F.col(col_modalita).cast("string").alias("modalita"),
                       F.col(col_ordine).cast("int").alias("ordine"))
              .agg(F.count("*").alias("n_annunci"),
                   F.sum("n_recensioni").alias("n_recensioni"))
              .withColumn("dimensione", F.lit(dimensione)))

def completa_e_quote(df):
    """Aggiunge le modalità mancanti con 0 per ogni città e calcola le quote % per città e dimensione."""
    citta = df.select("citta").distinct()
    griglia = df.select("dimensione", "modalita", "ordine").distinct().crossJoin(citta)
    w = Window.partitionBy("citta", "dimensione")
    return (griglia.join(df, ["citta", "dimensione", "modalita", "ordine"], "left")
        .fillna(0, ["n_annunci", "n_recensioni"])
        .withColumn("quota_annunci_pct",
                    F.col("n_annunci") * 100 / F.sum("n_annunci").over(w))
        .withColumn("quota_recensioni_pct",
                    F.col("n_recensioni") * 100 / F.sum("n_recensioni").over(w)))

offerta_composizione = (completa_e_quote(
        distribuzione(annunci, "tipologia", "tipo_alloggio_it", "ordine_tipologia")
        .unionByName(distribuzione(annunci, "ospiti_max", "ospiti_max", "ospiti_max")))
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "dimensione", "modalita", "ordine",
            "n_annunci", "quota_annunci_pct", "n_recensioni", "quota_recensioni_pct")
    .orderBy("dimensione", "citta", "ordine"))

scrivi_gold(offerta_composizione, "offerta_composizione")

# controllo: per città e dimensione i totali devono tornare e le quote sommare a ~100
oc = spark.table(f"{CATALOG}.gold.offerta_composizione")
display(oc.groupBy("citta", "dimensione").agg(
    F.count("*").alias("modalita"),
    F.sum("n_annunci").alias("tot_annunci"),
    F.sum("n_recensioni").alias("tot_recensioni"),
    F.round(F.sum("quota_annunci_pct"), 1).alias("somma_quote_annunci"),
).orderBy("dimensione", "citta"))
display(oc.filter("dimensione = 'tipologia'").orderBy("citta", "ordine"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Host – `host_distribuzione` (grafico 3)
# MAGIC **Una riga = città × numero esatto di annunci gestiti.** Unità contata: l'**host**, motivo per cui la tabella è separata.
# MAGIC Doppia aggregazione nel notebook: prima annunci per host, poi host per numero di annunci.
# MAGIC `classe_host` / `ordine_classe` raggruppano per leggibilità (1 … 9, "10 o più") senza cambiare la granularità, che resta esatta.
# MAGIC `quota_annunci_pct` misura la **concentrazione** dell'offerta.
# MAGIC **Esito:** host con 1 annuncio 83,7% (Berlino) e 87,1% (Monaco); gli host con 10 o più annunci (1,1% e 0,4%) gestiscono il **15,6%** e il **5,9%** degli annunci; massimo 199 e 78 annunci per host.

# COMMAND ----------

# GOLD – HOST_DISTRIBUZIONE
# Una riga = città × numero esatto di annunci gestiti. Chiave: (citta, n_annunci_gestiti)
# Origine: base "annunci arricchiti" (n_annunci_host = annunci dell'host presenti nel dataset)
# Utilizzo: grafico 3 (host per numero di annunci gestiti). Unità contata: l'HOST.
# classe_host raggruppa per leggibilità: 1 … 9 e "10 o più" (la granularità della tabella resta esatta)

host = annunci.select("citta", "host_id", "n_annunci_host").distinct()
w = Window.partitionBy("citta")

host_distribuzione = (host
    .groupBy("citta", F.col("n_annunci_host").alias("n_annunci_gestiti"))
    .agg(F.count("*").alias("n_host"))
    .withColumn("n_annunci", F.col("n_host") * F.col("n_annunci_gestiti"))
        .withColumn("quota_host_pct", F.col("n_host") * 100 / F.sum("n_host").over(w))
    .withColumn("quota_annunci_pct", F.col("n_annunci") * 100 / F.sum("n_annunci").over(w))
    .withColumn("classe_host",
                F.when(F.col("n_annunci_gestiti") >= 10, F.lit("10 o più"))
                 .otherwise(F.col("n_annunci_gestiti").cast("string")))
    .withColumn("ordine_classe", F.least(F.col("n_annunci_gestiti"), F.lit(10)))
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "n_annunci_gestiti", "classe_host", "ordine_classe",
            "n_host", "quota_host_pct", "n_annunci", "quota_annunci_pct")
    .orderBy("citta", "n_annunci_gestiti"))

scrivi_gold(host_distribuzione, "host_distribuzione")

# controllo: come apparirà il grafico (raggruppato per classe)
hd = spark.table(f"{CATALOG}.gold.host_distribuzione")
display(hd.groupBy("citta", "classe_host", "ordine_classe").agg(
        F.sum("n_host").alias("n_host"),
        F.round(F.sum("quota_host_pct"), 2).alias("quota_host_pct"),
        F.sum("n_annunci").alias("n_annunci"),
        F.round(F.sum("quota_annunci_pct"), 2).alias("quota_annunci_pct"))
    .orderBy("citta", "ordine_classe"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualità e prezzo – `qualita_distribuzione_rating` (grafico 4)
# MAGIC **Una riga = città × fascia di punteggio.** Solo annunci con rating ≥ 4, come richiesto dalla traccia (98,4% e 97,6% degli annunci valutati).
# MAGIC Fasce da 0,1 troncate (4,0 … 4,9) più 5,0 (punteggio pieno). Tutte le 11 fasce sono presenti per entrambe le città (0 se vuote).
# MAGIC Quota % calcolata sugli annunci con rating ≥ 4 della città.
# MAGIC **Esito:** 9.979 / 5.755 annunci; punteggio pieno 25,5% (Berlino) contro 35,9% (Monaco).
# MAGIC Nella dashboard il grafico è a **linee**: l'Area chart consente solo aree impilate, che sommerebbero le quote delle due città.

# COMMAND ----------

# GOLD – QUALITA_DISTRIBUZIONE_RATING
# Una riga = città × fascia di punteggio. Chiave: (citta, fascia_rating)
# Origine: base "annunci arricchiti" (fascia_rating = rating troncato al decimo, solo rating >= 4)
# Utilizzo: grafico 4 (area sovrapposta: X = fascia_rating, Y = quota_pct, colore = città)
# Fasce: 4,0 … 4,9 (ampiezza 0,1) + 5,0 (punteggio pieno). Quota % sugli annunci con rating >= 4 della città.
# Tutte le fasce presenti per entrambe le città (0 se vuote).

# griglia completa: 11 fasce (in decimi: 40 … 50) × città
griglia = (spark.range(40, 51).withColumnRenamed("id", "decimi")
           .crossJoin(annunci.select("citta").distinct()))

conteggi = (annunci.filter(F.col("fascia_rating").isNotNull())
    .withColumn("decimi", F.round(F.col("fascia_rating") * 10).cast("long"))
    .groupBy("citta", "decimi").agg(F.count("*").alias("n_annunci")))

w = Window.partitionBy("citta")
valore = F.format_string("%.1f", F.col("fascia_rating"))
fine_fascia = F.format_string("%.2f", F.col("fascia_rating") + F.lit(0.09))

qualita_distribuzione_rating = (griglia.join(conteggi, ["citta", "decimi"], "left")
    .fillna(0, ["n_annunci"])
    .withColumn("fascia_rating", (F.col("decimi") / 10).cast("double"))
    .withColumn("etichetta",
                F.when(F.col("decimi") == 50, F.lit("5,0 (pieno)"))
                 .otherwise(F.regexp_replace(F.concat(valore, F.lit(" – "), fine_fascia), r"\.", ",")))
    .withColumn("quota_pct", F.round(F.col("n_annunci") * 100 / F.sum("n_annunci").over(w), 2))
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "fascia_rating", "etichetta", "n_annunci", "quota_pct")
    .orderBy("citta", "fascia_rating"))

scrivi_gold(qualita_distribuzione_rating, "qualita_distribuzione_rating")

# controllo: 11 fasce per città, totali = annunci con rating >= 4, quote che sommano a ~100
qr = spark.table(f"{CATALOG}.gold.qualita_distribuzione_rating")
display(qr.groupBy("citta").agg(
    F.count("*").alias("fasce"),
    F.sum("n_annunci").alias("tot_annunci"),
    F.round(F.sum("quota_pct"), 1).alias("somma_quote"),
))
display(qr.orderBy("citta", "fascia_rating"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Qualità e prezzo – `qualita_prezzo_rating` (grafico 6)
# MAGIC **Una riga = un annuncio.** Unica tabella di **dettaglio**: lo scatter rappresenta singole osservazioni, e aggregare eliminerebbe la relazione da analizzare.
# MAGIC Inclusi solo annunci con prezzo valido, **non anomalo** (≤ 99° percentile della città) e con rating; il criterio è applicato una sola volta, qui.
# MAGIC **Esito:** inclusi 6.821 annunci su 12.376 (Berlino) e 3.904 su 7.493 (Monaco). Esclusi: senza prezzo 4.219 / 2.413, anomali 82 / 51, senza rating 1.254 / 1.125.
# MAGIC Correlazione punteggio-prezzo **0,047** e **0,042**: nessuna relazione.

# COMMAND ----------

# GOLD – QUALITA_PREZZO_RATING (tabella di dettaglio)
# Una riga = un annuncio. Chiave: (citta, listing_id)
# Origine: base "annunci arricchiti"
# Utilizzo: grafico 6 (scatter: X = rating, Y = prezzo_eur_notte in EUR per notte, colore = città)
# Inclusi solo annunci con: prezzo valido (> 0), prezzo non anomalo (<= 99° percentile della città), rating presente.
# Limite: rilevazione di Monaco durante l'Oktoberfest -> prezzi di Monaco gonfiati.

qualita_prezzo_rating = (annunci
    .filter(F.col("prezzo_valido") & ~F.col("prezzo_anomalo") & F.col("rating").isNotNull())
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "listing_id",
            "rating", "prezzo_eur_notte",
            "tipo_alloggio_it", "ospiti_max", "n_recensioni"))

scrivi_gold(qualita_prezzo_rating, "qualita_prezzo_rating")

# controllo: esclusioni per motivo (in sequenza, non sovrapposte) + inclusi = totale
esclusioni = annunci.groupBy("citta").agg(
    F.count("*").alias("annunci_totali"),
    F.sum((~F.col("prezzo_valido")).cast("int")).alias("esclusi_senza_prezzo"),
    F.sum((F.col("prezzo_valido") & F.col("prezzo_anomalo")).cast("int")).alias("esclusi_prezzo_anomalo"),
    F.sum((F.col("prezzo_valido") & ~F.col("prezzo_anomalo") & F.col("rating").isNull()).cast("int")).alias("esclusi_senza_rating"),
)
inclusi = spark.table(f"{CATALOG}.gold.qualita_prezzo_rating").groupBy("citta").agg(
    F.count("*").alias("inclusi"),
    F.min("prezzo_eur_notte").alias("prezzo_min"),
    F.max("prezzo_eur_notte").alias("prezzo_max"),
    F.round(F.corr("rating", F.col("prezzo_eur_notte").cast("double")), 3).alias("correlazione_rating_prezzo"),
)
display(esclusioni.join(inclusi, "citta").orderBy("citta"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attività – `attivita_recensioni_mensili` (grafico 5)
# MAGIC **Una riga = città × mese.** Unica tabella che conta **recensioni distinte**: una recensione attribuita a più annunci collegati è contata una volta.
# MAGIC Calendario completo dal primo all'ultimo mese, con 0 nei mesi senza recensioni (altrimenti la linea nasconderebbe i buchi).
# MAGIC `mese_completo = false` segnala settembre 2026, rilevato solo in parte: è tenuto in tabella e dichiarato nella dashboard.
# MAGIC **Esito:** 702.143 / 247.636 recensioni distinte, 208 / 184 mesi. Berlino ha il picco in estate, Monaco a settembre-ottobre (Oktoberfest); crollo nel 2020 (COVID) in entrambe.
# MAGIC Le recensioni sono un indicatore **indiretto** dell'attività, non dei flussi turistici.

# COMMAND ----------

# GOLD – ATTIVITA_RECENSIONI_MENSILI
# Una riga = città × mese. Chiave: (citta, mese)
# Origine: silver.reviews
# Utilizzo: grafico 5 (linea: X = mese, Y = n_recensioni, colore = città)
# n_recensioni = recensioni DISTINTE (una recensione attribuita a più annunci conta una volta).
# Calendario completo: tutti i mesi dalla prima all'ultima recensione, 0 se vuoti.
# mese_completo = false se il mese finisce dopo l'ultima recensione rilevata (settembre 2026).
# Limite: le recensioni sono un indicatore indiretto dell'attività, non dei flussi turistici.

rec_mese = sr.withColumn("mese", F.trunc("data_recensione", "month"))

conteggi_mese = (rec_mese.groupBy("citta", "mese")
    .agg(F.countDistinct("review_id").alias("n_recensioni")))

# primo e ultimo mese per città + ultima data rilevata
limiti = rec_mese.groupBy("citta").agg(
    F.min("mese").alias("primo_mese"),
    F.max("mese").alias("ultimo_mese"),
    F.max("data_recensione").alias("ultima_data"),
)

# calendario completo dei mesi per ogni città
calendario = limiti.select(
    "citta", "ultima_data",
    F.explode(F.expr("sequence(primo_mese, ultimo_mese, interval 1 month)")).alias("mese"),
)

attivita_recensioni_mensili = (calendario.join(conteggi_mese, ["citta", "mese"], "left")
    .fillna(0, ["n_recensioni"])
    .withColumn("anno", F.year("mese"))
    .withColumn("mese_num", F.month("mese"))
    .withColumn("mese_completo", F.last_day("mese") <= F.col("ultima_data"))
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "mese", "anno", "mese_num", "n_recensioni", "mese_completo")
    .orderBy("citta", "mese"))

scrivi_gold(attivita_recensioni_mensili, "attivita_recensioni_mensili")

# controllo: totale = recensioni distinte, mesi vuoti, mesi incompleti
am = spark.table(f"{CATALOG}.gold.attivita_recensioni_mensili")
display(am.groupBy("citta").agg(
    F.count("*").alias("mesi"),
    F.min("mese").alias("primo_mese"),
    F.max("mese").alias("ultimo_mese"),
    F.sum("n_recensioni").alias("tot_recensioni"),
    F.sum((F.col("n_recensioni") == 0).cast("int")).alias("mesi_vuoti"),
    F.sum((~F.col("mese_completo")).cast("int")).alias("mesi_incompleti"),
))
display(am.filter("anno >= 2025").orderBy("citta", "mese"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Attività – `attivita_annunci` (grafici 9, 10)
# MAGIC **Una riga = città × dimensione × modalità**, formato lungo. Unità contata: l'**annuncio**.
# MAGIC - `dimensione = 'classe_recensioni'` → grafico 9; `classe_grafico` / `ordine_grafico` raggruppano oltre 100 recensioni ("oltre 100") per leggibilità, la tabella resta esatta (111 classi);
# MAGIC - `dimensione = 'anno_prima_recensione'` → grafico 10; solo annunci con almeno una recensione (10.139 / 5.898).
# MAGIC
# MAGIC **Esito:** annunci con oltre 100 recensioni 16,6% (Berlino) contro 7,6% (Monaco); il 72% degli annunci recensiti di Monaco ha la prima recensione dal 2022 in poi, contro il 52% di Berlino.
# MAGIC Limiti: il grafico 10 riguarda solo gli annunci presenti oggi (non misura quelli attivi in passato); il 2026 è un anno parziale.

# COMMAND ----------

# GOLD – ATTIVITA_ANNUNCI (formato lungo)
# Una riga = città × dimensione × modalità. Chiave: (citta, dimensione, modalita). Unità contata: l'ANNUNCIO.
# Origine: base "annunci arricchiti" (recensioni contate da silver.reviews)
# Utilizzo:
#   grafico 9  -> dimensione = 'classe_recensioni'      (Nessuna recensione, 1-10, 11-20, …)
#   grafico 10 -> dimensione = 'anno_prima_recensione'  (solo annunci con almeno una recensione)
# classe_grafico / ordine_grafico: raggruppamento di leggibilità per il grafico 9
#   (classi da 10 fino a 100 + "oltre 100"); per gli anni coincidono con modalita / ordine.
#   La granularità della tabella resta esatta.
# Le somme e le quote valgono SOLO all'interno di una dimensione.
# Limiti grafico 10: proxy dell'avvio dell'attività degli annunci presenti oggi,
# non il numero storico di annunci attivi né la data di creazione; il 2026 è un anno parziale (fino a settembre).

oltre_100 = (F.col("dimensione") == "classe_recensioni") & (F.col("ordine") > 100)

attivita_annunci = (completa_e_quote(
        distribuzione(annunci, "classe_recensioni", "classe_recensioni", "classe_inizio")
        .unionByName(distribuzione(annunci.filter(F.col("anno_prima_recensione").isNotNull()),
                                   "anno_prima_recensione", "anno_prima_recensione", "anno_prima_recensione")))
    .withColumn("classe_grafico", F.when(oltre_100, F.lit("oltre 100")).otherwise(F.col("modalita")))
    .withColumn("ordine_grafico", F.when(oltre_100, F.lit(101)).otherwise(F.col("ordine")))
    .withColumn("citta_nome", nome_citta)
    .select("citta", "citta_nome", "dimensione", "modalita", "ordine",
            "classe_grafico", "ordine_grafico", "n_annunci", "quota_annunci_pct")
    .orderBy("dimensione", "citta", "ordine"))

scrivi_gold(attivita_annunci, "attivita_annunci")

# controllo: come apparirà il grafico 9 (raggruppato per classe_grafico)
aa = spark.table(f"{CATALOG}.gold.attivita_annunci")
display(aa.filter("dimensione = 'classe_recensioni'")
    .groupBy("citta", "classe_grafico", "ordine_grafico")
    .agg(F.sum("n_annunci").alias("n_annunci"),
         F.round(F.sum("quota_annunci_pct"), 2).alias("quota_annunci_pct"))
    .orderBy("citta", "ordine_grafico"))

# COMMAND ----------

display(spark.sql("""
    SELECT citta, SUM(n_host) AS host, SUM(quota_host_pct) AS quota
    FROM esame_bigdata.gold.host_distribuzione
    WHERE n_annunci_gestiti >= 10
    GROUP BY citta
"""))