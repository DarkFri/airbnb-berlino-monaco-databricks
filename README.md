# Airbnb: Berlino vs Monaco di Baviera – pipeline Medallion su Databricks

Esame di Big Data – ITS Academy Steve Jobs, corso "A.I. & Data Analysis" (novembre 2026). Lavoro di gruppo: Francesco Infarinato, Mirko Parisi, Domenico Milone.

Confronto dell'offerta Airbnb tra Berlino (12.376 annunci, 708.768 recensioni) e Monaco di Baviera (7.493 annunci, 248.788 recensioni), con una pipeline **bronze → silver → gold** su Databricks e una dashboard di 10 grafici.

![Anteprima della dashboard](dashboard/anteprima.png)

La dashboard completa è in [`dashboard/dashboard_completa.jpg`](dashboard/dashboard_completa.jpg).

## Architettura

| Livello | Notebook | Cosa fa |
|---|---|---|
| Landing | `01_Ingestion/00_setup_landing.py` | Organizza i file Inside Airbnb nel volume per città e data di rilevazione |
| Bronze | `01_Ingestion/01a…02b_*.py` | Carica annunci e recensioni come stringhe, con upsert (MERGE) per città: rieseguibile senza duplicati |
| Silver | `01_Ingestion/03_silver.py` | Controlli di integrità, pulizia e tipizzazione, integrazione delle due città |
| Gold | `02_Gold/04_gold.py` | 7 tabelle pronte per i grafici, organizzate per tema (offerta, host, qualità, attività) |
| Permessi | `00_Admin/00_admin_permessi.sql` | Ruoli admin, operatore dati e lettore con il principio del minimo privilegio (Unity Catalog) |
| Dashboard | `dashboard/*.lvdash.json` | Dashboard AI/BI importabile in Databricks |

L'ordine di esecuzione è descritto in `01_Ingestion/00_README.py`.

## Alcuni risultati

- Berlino ha 1,65 volte gli annunci di Monaco, ma la composizione per tipologia è quasi identica (circa 2/3 alloggi interi).
- In entrambe le città la maggior parte degli host gestisce un solo annuncio; a Berlino l'offerta è più concentrata.
- I punteggi sono molto alti ovunque e non dipendono dal prezzo (correlazione circa 0,05).
- Si vedono la stagionalità (Oktoberfest a Monaco), il crollo del 2020 e la ripresa dal 2022.

## Il mio ruolo

Ho partecipato all'organizzazione del lavoro, alla realizzazione della pipeline e alla verifica dei risultati. Ho amministrato l'ambiente Databricks: catalog, volumi e permessi.

## Dati

[Inside Airbnb](https://insideairbnb.com/get-the-data/) (licenza CC BY 4.0), rilevazioni del 19/09/2026 (Berlino) e del 23/09/2026 (Monaco). I dati non sono inclusi nel repository.

## Tecnologie

Databricks · PySpark · Delta Lake · Unity Catalog · SQL · dashboard AI/BI
