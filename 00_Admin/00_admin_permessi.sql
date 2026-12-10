-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 – Notebook amministrativo: ruoli e permessi
-- MAGIC Eseguito solo dall'**admin** (proprietario del catalog `esame_bigdata`).
-- MAGIC
-- MAGIC | Profilo | Utente | Accesso |
-- MAGIC |---|---|---|
-- MAGIC | Admin | admin@esempio.it | proprietario del catalog: tutto |
-- MAGIC | Lettore / fruitore | lettore@esempio.it | solo lettura dello schema `gold` + dashboard condivisa |
-- MAGIC | Operatore dati | operatore@esempio.it | volume, `bronze`, `silver` in lettura e scrittura; nessun accesso a `gold` |
-- MAGIC
-- MAGIC Principio del **minimo privilegio**: nessun `ALL PRIVILEGES` né `SELECT` sull'intero catalog ai profili limitati, permessi assegnati schema per schema.

-- COMMAND ----------

SHOW GRANTS ON SCHEMA esame_bigdata.landing;

-- COMMAND ----------

SHOW GRANTS ON SCHEMA esame_bigdata.bronze;

-- COMMAND ----------

SHOW GRANTS ON SCHEMA esame_bigdata.silver;

-- COMMAND ----------

SHOW GRANTS ON SCHEMA esame_bigdata.gold;

-- COMMAND ----------

SHOW GRANTS ON VOLUME esame_bigdata.landing.data_landing;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Revoca dei permessi in eccesso
-- MAGIC Permessi assegnati durante lo sviluppo e non coerenti con i ruoli: accesso totale al volume per entrambi, schema `landing` al lettore, `BROWSE` sul catalog a tutti gli utenti dell'account.

-- COMMAND ----------

REVOKE ALL PRIVILEGES ON VOLUME esame_bigdata.landing.data_landing FROM `lettore@esempio.it`;

-- COMMAND ----------

REVOKE MANAGE ON VOLUME esame_bigdata.landing.data_landing FROM `lettore@esempio.it`;

-- COMMAND ----------

REVOKE ALL PRIVILEGES ON VOLUME esame_bigdata.landing.data_landing FROM `operatore@esempio.it`;

-- COMMAND ----------

REVOKE MANAGE ON VOLUME esame_bigdata.landing.data_landing FROM `operatore@esempio.it`;

-- COMMAND ----------

REVOKE USE SCHEMA ON SCHEMA esame_bigdata.landing FROM `lettore@esempio.it`;

-- COMMAND ----------

REVOKE BROWSE ON CATALOG esame_bigdata FROM `account users`;

-- COMMAND ----------

REVOKE READ METADATA ON VOLUME esame_bigdata.landing.data_landing FROM `lettore@esempio.it`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Lettore / fruitore – solo Gold
-- MAGIC `USE CATALOG` (già presente) + `USE SCHEMA` e `SELECT` sul solo schema `gold`. Nessun accesso a landing, bronze, silver e al volume.

-- COMMAND ----------

GRANT USE SCHEMA, SELECT ON SCHEMA esame_bigdata.gold TO `lettore@esempio.it`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Lettore / fruitore – solo Gold
-- MAGIC `USE CATALOG` (già presente) + `USE SCHEMA` e `SELECT` sul solo schema `gold`. Nessun accesso a landing, bronze, silver e al volume.

-- COMMAND ----------

GRANT USE SCHEMA, SELECT ON SCHEMA esame_bigdata.gold TO `lettore@esempio.it`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Operatore dati – Landing, Bronze, Silver
-- MAGIC `USE CATALOG` e `USE SCHEMA` su landing (già presenti); lettura e scrittura del volume; `USE SCHEMA`, `SELECT`, `MODIFY`, `CREATE TABLE` su bronze e silver (necessari per l'upsert in Bronze e la scrittura di Silver). Nessun permesso su `gold`.

-- COMMAND ----------

GRANT READ VOLUME, WRITE VOLUME ON VOLUME esame_bigdata.landing.data_landing TO `operatore@esempio.it`;

-- COMMAND ----------

GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA esame_bigdata.bronze TO `operatore@esempio.it`;

-- COMMAND ----------

GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA esame_bigdata.silver TO `operatore@esempio.it`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Verifica finale dei permessi

-- COMMAND ----------

SHOW GRANTS ON VOLUME esame_bigdata.landing.data_landing;

-- COMMAND ----------

SELECT grantee, table_schema, table_name, privilege_type
FROM esame_bigdata.information_schema.table_privileges
WHERE grantee IN ('lettore@esempio.it', 'operatore@esempio.it', 'account users')
ORDER BY grantee, table_schema, table_name;