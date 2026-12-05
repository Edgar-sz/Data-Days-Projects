# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7832913c-ae05-4ce1-82ef-3bfced417f51",
# META       "default_lakehouse_name": "LH_Crossref",
# META       "default_lakehouse_workspace_id": "2bf1a1ea-75fa-46f2-bf39-abe6e27cb5f4",
# META       "known_lakehouses": [
# META         {
# META           "id": "7832913c-ae05-4ce1-82ef-3bfced417f51"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB02 · Bronze → Silver
# 
# **Capa Silver del Observatorio de revistas científicas.** Interpreta los registros que Bronze guardó en la ejecución actual, aplica las reglas de calidad y mantiene `silver.crossref_publicaciones` con **un DOI por obra**, actualizado mediante **MERGE**. Así una ventana solapada o un reintento nunca duplican publicaciones.
# 
# **Antes de ejecutar:** Lakehouse predeterminado `LH03_Publicaciones`; NB01 terminado bien. Este notebook no recibe la ejecución a mano: la lee de `Files/bronze/_control/crossref/current_run.json`.
# 
# **Qué deja este notebook**
# 
# | Destino | Contenido |
# |---|---|
# | `silver.crossref_publicaciones` | Una fila por DOI con fechas, revista, editorial, banderas de completitud, licencia, tiempos de revisión y financiadores |
# | `silver.crossref_rechazos` | Registros descartados, con el motivo (append) |
# | `Files/bronze/_control/crossref/silver_ready.json` | Autorización para que Gold procese esta ejecución |
# | `…/run_id=…/failure.json` | Solo si el lote se bloquea por calidad |


# MARKDOWN ********************

# ## Parámetros
# 
# `umbral_rechazo_pct` es el porcentaje máximo de registros rechazados que se tolera. Por encima, Silver **se bloquea**: no se escribe nada, el watermark no avanza y el pipeline avisa. Se usa un umbral y no «cero rechazos» porque Crossref es una fuente viva. Un único registro defectuoso que reaparece en cada ventana solapada dejaría el proceso detenido para siempre; un aumento real de errores sí tiene que frenarlo.

# PARAMETERS CELL ********************

umbral_rechazo_pct = 1.0   # Si se rechaza más de este % del lote, Silver se bloquea.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Sesión y ejecución a procesar
# 
# **Entrada:** `current_run.json`, el puntero que dejó Bronze. **Decisión:** se filtra `bronze.crossref_items` por ese `run_id`, para no mezclar extracciones, y se comprueba que el recuento coincide con el manifiesto. **Salida:** el DataFrame `bronze` y el recuento `recibidas`. Una carga inicial sin registros se detiene: no se crea un Silver vacío.

# CELL ********************

import json
import re
from datetime import date, datetime, timezone

import notebookutils
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "LH_Crossref"
lakehouse_actual = notebookutils.runtime.context.get("defaultLakehouseName")
if lakehouse_actual != LAKEHOUSE:
    raise ValueError(f"Asocia {LAKEHOUSE} como Lakehouse predeterminado (ahora: {lakehouse_actual}).")

CONTROL_DIR = "Files/bronze/_control/crossref"
TABLA = "silver.crossref_publicaciones"
manifiesto = json.loads(notebookutils.fs.head(f"{CONTROL_DIR}/current_run.json", 10 * 1024 * 1024))
run_id = manifiesto["run_id"]

bronze = spark.table("bronze.crossref_items").where(F.col("run_id") == run_id)
recibidas = bronze.count()
if recibidas != manifiesto["filas"]:
    raise ValueError(f"Bronze inconsistente: {recibidas} registros de {manifiesto['filas']} esperados.")
if recibidas == 0 and not spark.catalog.tableExists(TABLA):
    raise ValueError("La carga inicial no trajo registros: no se crea Silver vacío.")
print(f"run_id={run_id} · {recibidas} registros recibidos de Bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Reglas para interpretar un registro
# 
# **Entrada:** el JSON de un registro de Crossref. **Decisión:** la función `interpretar` es Python puro, sin Spark, para poder probarla fuera de Fabric. Reglas:
# 
# | Campo | Regla |
# |---|---|
# | `doi_clave` | DOI en minúsculas: los DOI no distinguen mayúsculas, así que es la clave del MERGE |
# | `titulo` | Primer título, sin etiquetas HTML (Crossref incluye `<i>`, `<sub>`…) |
# | `creado_utc` | Fecha en que el DOI se registró **por primera vez** en Crossref. Define qué es una publicación «nueva» |
# | `depositado_utc` | Último depósito de la editorial. Decide qué versión gana en el MERGE |
# | `fecha_publicacion` | Viene como `date-parts` y a veces le faltan el mes o el día: entonces solo se conserva el año |
# | `tiene_orcid` | Al menos un autor tiene ORCID (el identificador único de investigador) |
# | `es_acceso_abierto` / `licencia` | Licencia Creative Commons (CC BY, CC BY-NC-ND, CC0…). Las licencias de minería de texto de las editoriales **no** son acceso abierto: quedan como «Otra licencia» |
# | `fecha_recibido` / `fecha_aceptado` | Hitos editoriales. Llegan como `2026-02-25` (Science) o `16 September 2025` (Springer Nature). `dias_revision` es la diferencia, solo si es coherente |
# | `financiadores` | Lista de (DOI del financiador, nombre), sin repetidos |
# 
# Motivos de rechazo: JSON ilegible, registro sin DOI, DOI con formato inválido, registro sin fecha de creación o ISSN que no corresponde a la revista consultada.
# 
# **Salida:** un diccionario con los campos de Silver y `motivo_rechazo`, vacío si el registro es válido.


# CELL ********************

PATRON_DOI = re.compile(r"^10\.\d{4,9}/\S+$")
PATRON_CC = re.compile(r"creativecommons\.org/(?:licenses/([a-z\-]+)|publicdomain/(zero|mark))", re.I)
MESES = {nombre: numero for numero, nombre in enumerate(
    ["january", "february", "march", "april", "may", "june", "july",
     "august", "september", "october", "november", "december"], 1)}
CAMPOS = ["doi_clave", "doi", "issn", "titulo", "revista_fuente", "editorial", "tipo",
          "anio_publicacion", "fecha_publicacion", "creado_utc", "depositado_utc", "url",
          "num_autores", "tiene_orcid", "tiene_resumen", "tiene_licencia", "es_acceso_abierto",
          "licencia", "fecha_recibido", "fecha_aceptado", "dias_revision", "num_referencias",
          "citas", "financiadores", "motivo_rechazo"]


def instante(valor):
    marca = (valor or {}).get("timestamp")
    return datetime.fromtimestamp(marca / 1000, timezone.utc) if marca else None


def fecha_de_partes(valor):
    # Crossref publica las fechas como date-parts: [[año, mes, día]], a veces incompletas.
    partes = ((valor or {}).get("date-parts") or [[]])[0] or []
    anio = partes[0] if partes and isinstance(partes[0], int) else None
    if len(partes) >= 3 and all(isinstance(p, int) for p in partes[:3]):
        try:
            return anio, date(partes[0], partes[1], partes[2])
        except ValueError:
            pass
    return anio, None


def fecha_de_texto(texto):
    # Hitos editoriales: '2026-02-25' (Science) o '16 September 2025' (Springer Nature).
    texto = (texto or "").strip()
    try:
        m = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})", texto)
        if m:
            return date(int(m[1]), int(m[2]), int(m[3]))
        m = re.match(r"^(\d{1,2})\s+([A-Za-z]+)\s+(\d{4})$", texto)
        if m and m[2].lower() in MESES:
            return date(int(m[3]), MESES[m[2].lower()], int(m[1]))
    except ValueError:
        pass
    return None


def texto_limpio(valor):
    if isinstance(valor, list):
        valor = valor[0] if valor else None
    if not valor:
        return None
    limpio = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", str(valor))).strip()
    return limpio or None


def clasificar_licencia(licencias):
    # Prioriza Creative Commons y, dentro de ella, la versión publicada (vor).
    candidatas = []
    for lic in licencias or []:
        m = PATRON_CC.search((lic or {}).get("URL") or "")
        if m:
            if m[2]:
                nombre = "CC0" if m[2].lower() == "zero" else "Dominio público"
            else:
                nombre = "CC " + m[1].upper().strip("-")
            prioridad = {"vor": 0, "am": 1}.get(lic.get("content-version"), 2)
            candidatas.append((prioridad, nombre))
    if candidatas:
        return min(candidatas)[1], True
    return ("Otra licencia" if licencias else "Sin licencia"), False


def interpretar(record_json, issn_consultado):
    fila = dict.fromkeys(CAMPOS)
    fila["issn"] = issn_consultado
    try:
        item = json.loads(record_json)
        if not isinstance(item, dict):
            raise ValueError
    except (TypeError, ValueError):
        fila.update(financiadores=[], motivo_rechazo="JSON ilegible")
        return fila

    doi = (item.get("DOI") or "").strip()
    autores = [a for a in item.get("author") or [] if isinstance(a, dict)]
    anio_pub, fecha_pub = fecha_de_partes(item.get("published"))
    hitos = {a.get("name"): fecha_de_texto(a.get("value"))
             for a in item.get("assertion") or []
             if isinstance(a, dict) and a.get("name") in ("received", "accepted")}
    recibido, aceptado = hitos.get("received"), hitos.get("accepted")
    licencia, abierta = clasificar_licencia(item.get("license"))

    financiadores, vistos = [], set()
    for f in item.get("funder") or []:
        nombre = texto_limpio((f or {}).get("name"))
        doi_f = ((f or {}).get("DOI") or "").strip().lower() or None
        clave = doi_f or (nombre or "").lower()
        if clave and clave not in vistos:
            vistos.add(clave)
            financiadores.append((doi_f, nombre))

    fila.update(
        doi_clave=doi.lower() or None, doi=doi or None,
        titulo=texto_limpio(item.get("title")),
        revista_fuente=texto_limpio(item.get("container-title")),
        editorial=texto_limpio(item.get("publisher")), tipo=item.get("type"),
        anio_publicacion=anio_pub, fecha_publicacion=fecha_pub,
        creado_utc=instante(item.get("created")), depositado_utc=instante(item.get("deposited")),
        url=item.get("URL"), num_autores=len(autores),
        tiene_orcid=any(bool(a.get("ORCID")) for a in autores),
        tiene_resumen=bool((item.get("abstract") or "").strip()),
        tiene_licencia=bool(item.get("license")),
        es_acceso_abierto=abierta, licencia=licencia,
        fecha_recibido=recibido, fecha_aceptado=aceptado,
        dias_revision=(aceptado - recibido).days if recibido and aceptado and aceptado >= recibido else None,
        num_referencias=item.get("references-count"), citas=item.get("is-referenced-by-count"),
        financiadores=financiadores,
    )

    issns = [str(i).strip() for i in item.get("ISSN") or []]
    if not doi:
        fila["motivo_rechazo"] = "Sin DOI"
    elif not PATRON_DOI.match(doi):
        fila["motivo_rechazo"] = "DOI con formato inválido"
    elif fila["creado_utc"] is None:
        fila["motivo_rechazo"] = "Sin fecha de creación"
    elif issns and issn_consultado not in issns:
        fila["motivo_rechazo"] = "El ISSN no corresponde a la revista consultada"
    return fila

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Interpretar el lote
# 
# **Entrada:** los registros Bronze de la ejecución. **Decisión:** `interpretar` se aplica en paralelo sobre los ejecutores de Spark, con un esquema explícito. `cache()` evita repetir el trabajo en los recuentos que siguen. **Salida:** el DataFrame `interpretado`, con una fila por registro recibido, válido o no.

# CELL ********************

SILVER_DDL = (
    "run_id string, pagina int, posicion int, doi_clave string, doi string, issn string, "
    "titulo string, revista_fuente string, editorial string, tipo string, anio_publicacion int, "
    "fecha_publicacion date, creado_utc timestamp, depositado_utc timestamp, url string, "
    "num_autores int, tiene_orcid boolean, tiene_resumen boolean, tiene_licencia boolean, "
    "es_acceso_abierto boolean, licencia string, fecha_recibido date, fecha_aceptado date, "
    "dias_revision int, num_referencias int, citas int, "
    "financiadores array<struct<doi:string,nombre:string>>, motivo_rechazo string")


def a_fila(registro):
    f = interpretar(registro["record_json"], registro["issn"])
    return (registro["run_id"], registro["pagina"], registro["posicion"]) + tuple(f[c] for c in CAMPOS)


interpretado = spark.createDataFrame(
    bronze.select("run_id", "issn", "pagina", "posicion", "record_json").rdd.map(a_fila),
    SILVER_DDL).cache()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Rechazos, conciliación y puerta de calidad
# 
# **Entrada:** el lote interpretado. **Decisión:** se separan los registros aceptados de los rechazados y se exige `recibidas = aceptadas + rechazadas`: ningún registro se pierde sin explicación. Los rechazados se guardan con su motivo en `silver.crossref_rechazos`, y su JSON original sigue en Bronze. Si el porcentaje supera el umbral, se escribe `failure.json`, la ejecución queda `FALLIDA` y el notebook se detiene **antes** de tocar Silver. **Salida:** `aceptadas_df` y los recuentos para la auditoría.

# CELL ********************

rechazadas_df = interpretado.where(F.col("motivo_rechazo").isNotNull())
aceptadas_df = interpretado.where(F.col("motivo_rechazo").isNull())
rechazadas, aceptadas = rechazadas_df.count(), aceptadas_df.count()
if aceptadas + rechazadas != recibidas:
    raise ValueError(f"Conciliación fallida: {aceptadas} + {rechazadas} ≠ {recibidas}.")
pct_rechazo = round(100.0 * rechazadas / recibidas, 3) if recibidas else 0.0

(rechazadas_df.select("run_id", "issn", "pagina", "posicion", "doi", "motivo_rechazo")
 .withColumn("registrado_utc", F.current_timestamp())
 .write.format("delta").mode("append").saveAsTable("silver.crossref_rechazos"))
if rechazadas:
    for fila in rechazadas_df.groupBy("motivo_rechazo").count().collect():
        print(f"Rechazados por «{fila['motivo_rechazo']}»: {fila['count']}")

if pct_rechazo > umbral_rechazo_pct:
    fallo = {"run_id": run_id, "estado": "BLOQUEADO_CALIDAD", "recibidas": recibidas,
             "aceptadas": aceptadas, "rechazadas": rechazadas, "pct_rechazo": pct_rechazo,
             "umbral_rechazo_pct": umbral_rechazo_pct}
    notebookutils.fs.put(f"{manifiesto['ruta_base']}/failure.json", json.dumps(fallo), True)
    DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
        condition=F.col("run_id") == run_id,
        set={"estado": F.lit("FALLIDA"), "fase": F.lit("SILVER"), "fin_utc": F.current_timestamp(),
             "detalle": F.lit(f"Bloqueada por calidad: {pct_rechazo} % rechazado (umbral {umbral_rechazo_pct} %)")})
    raise ValueError(f"Silver bloqueado: {rechazadas} de {recibidas} registros rechazados ({pct_rechazo} %).")
print(f"Aceptados {aceptadas} · rechazados {rechazadas} ({pct_rechazo} %)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Un DOI por obra dentro del lote
# 
# **Entrada:** los registros aceptados. **Decisión:** un mismo DOI puede llegar dos veces en una ejecución. Se queda la versión con el depósito más reciente y, si empatan, la última leída. **Salida:** `unicas`, con un DOI por fila, listo para el MERGE.

# CELL ********************

orden = Window.partitionBy("doi_clave").orderBy(
    F.col("depositado_utc").desc_nulls_last(), F.col("pagina").desc(), F.col("posicion").desc())
unicas = (aceptadas_df
          .withColumn("_n", F.row_number().over(orden)).where("_n = 1")
          .drop("_n", "motivo_rechazo", "pagina", "posicion")
          .withColumnRenamed("run_id", "ultimo_run_id")
          .withColumn("actualizado_silver_utc", F.current_timestamp()))
doi_unicos = unicas.count()
repetidos_en_lote = aceptadas - doi_unicos
print(f"{doi_unicos} DOI distintos · {repetidos_en_lote} repetidos dentro del lote")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. MERGE por DOI
# 
# **Entrada:** `unicas` y la tabla Silver. **Decisión:**
# 
# | Caso | Acción |
# |---|---|
# | El DOI no existe en Silver | Se inserta |
# | Existe y el nuevo depósito es **más reciente** | Se actualiza la fila completa |
# | Existe con el mismo depósito o uno más reciente | No se toca: es el solapamiento de la ventana o un reintento |
# 
# Con esto el proceso es **idempotente**: repetir la misma ventana deja Silver igual. Los recuentos de insertados y actualizados salen de las métricas de la propia operación Delta. **Salida:** `silver.crossref_publicaciones` al día.

# CELL ********************

if not spark.catalog.tableExists(TABLA):
    unicas.write.format("delta").saveAsTable(TABLA)
    insertadas, actualizadas = doi_unicos, 0
else:
    (DeltaTable.forName(spark, TABLA).alias("t")
     .merge(unicas.alias("s"), "t.doi_clave = s.doi_clave")
     .whenMatchedUpdateAll(condition="s.depositado_utc > t.depositado_utc OR t.depositado_utc IS NULL")
     .whenNotMatchedInsertAll()
     .execute())
    ultima = DeltaTable.forName(spark, TABLA).history(1).select("operation", "operationMetrics").first()
    metricas = ultima["operationMetrics"] if ultima["operation"] == "MERGE" else {}
    insertadas = int(metricas.get("numTargetRowsInserted", 0))
    actualizadas = int(metricas.get("numTargetRowsUpdated", 0))
print(f"Silver: {insertadas} DOI nuevos · {actualizadas} actualizados")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Comprobación y traspaso a Gold
# 
# **Entrada:** Silver ya escrito. **Decisión:** se exige que `silver.crossref_publicaciones` tenga **un único registro por DOI** (`COUNT(*) = COUNT(DISTINCT doi_clave)`) y que cada DOI aceptado en este lote esté en Silver. Solo entonces se escribe `silver_ready.json`, la autorización que Gold verifica. **Salida:** el estado de Silver con los recuentos que NB03 convierte en controles de calidad.

# CELL ********************

silver = spark.table(TABLA)
total_silver = silver.count()
distintos = silver.select("doi_clave").distinct().count()
if total_silver != distintos:
    raise ValueError(f"Silver tiene DOI repetidos: {total_silver} filas y {distintos} DOI distintos.")
faltantes = unicas.select("doi_clave").join(silver.select("doi_clave"), "doi_clave", "left_anti").count()
if faltantes:
    raise ValueError(f"{faltantes} DOI aceptados no quedaron en Silver.")

estado = {"run_id": run_id, "estado": "READY", "recibidas": recibidas, "aceptadas": aceptadas,
          "rechazadas": rechazadas, "pct_rechazo": pct_rechazo,
          "umbral_rechazo_pct": umbral_rechazo_pct, "repetidos_en_lote": repetidos_en_lote,
          "doi_unicos_lote": doi_unicos, "insertadas": insertadas, "actualizadas": actualizadas,
          "total_silver": total_silver}
notebookutils.fs.put(f"{CONTROL_DIR}/silver_ready.json", json.dumps(estado), True)

DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
    condition=F.col("run_id") == run_id,
    set={"fase": F.lit("SILVER"),
         "filas_aceptadas": F.lit(aceptadas).cast("long"),
         "filas_rechazadas": F.lit(rechazadas).cast("long"),
         "doi_insertados": F.lit(insertadas).cast("long"),
         "doi_actualizados": F.lit(actualizadas).cast("long")})

salida = {"fase": "Silver", **estado}
print(json.dumps(salida, ensure_ascii=False))
notebookutils.notebook.exit(json.dumps(salida, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
