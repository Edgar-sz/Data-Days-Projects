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

# # NB01 · Crossref → Bronze
# 
# **Capa Bronze del Observatorio de revistas científicas.** Consulta la API pública de Crossref para las revistas configuradas (por ISSN) y guarda **cada página JSON tal como llegó**, sin interpretarla. Solo trae los registros **creados o actualizados dentro de una ventana de tiempo** que empieza en el último watermark confirmado: es una carga incremental, no una recarga completa.
# 
# **Antes de ejecutar**
# - Lakehouse predeterminado: `LH03_Publicaciones`, con esquemas habilitados.
# - Orden obligatorio: NB01 Bronze → NB02 Silver → NB03 Gold. No lanzar dos cargas a la vez: comparten los punteros de control.
# - Todos los tiempos están en UTC.
# 
# **Qué deja este notebook**
# 
# | Destino | Contenido |
# |---|---|
# | `Files/bronze/crossref/fecha=…/run_id=…/issn=…/pagina_NNNN.json` | Respuesta original de cada página |
# | `Files/bronze/crossref/fecha=…/run_id=…/manifest.json` | Parámetros, ventana y recuentos de la ejecución |
# | `Files/bronze/_control/crossref/current_run.json` | Puntero a la ejecución que procesará Silver |
# | `bronze.crossref_paginas` | Una fila por página: registros, total que informa la API, ruta y bytes |
# | `bronze.crossref_items` | Una fila por registro, con su JSON |
# | `control.crossref_revistas` | Revistas observadas (configuración) |
# | `control.crossref_ejecuciones` | Auditoría: una fila por ejecución, también las fallidas |
# | `control.crossref_watermark` | Último watermark confirmado (solo lo escribe NB03) |
# 
# El **watermark no se toca aquí**: solo NB03 lo avanza, cuando Gold y todos los controles terminaron bien. Si algo falla antes, la siguiente ejecución vuelve a pedir la misma ventana.


# MARKDOWN ********************

# ## Parámetros
# 
# | Parámetro | Valor por defecto | Para qué sirve |
# |---|---|---|
# | `dias_historia_inicial` | 70 | Días hacia atrás de la **primera** carga, cuando todavía no hay watermark |
# | `solapamiento_horas` | 24 | Margen hacia atrás desde el watermark. Crossref indexa con retraso: sin margen se perderían registros depositados justo antes del corte. Los repetidos se eliminan en Silver con MERGE por DOI |
# | `filas_por_pagina` | 1000 | Máximo que admite Crossref con paginación por cursor |
# | `correo_contacto` | vacío | Opcional. Con un correo, Crossref atiende la consulta en su pool *polite* |
# | `replay_run_id` | vacío | Repite las páginas guardadas de una ejecución anterior **sin llamar a la API**. Sirve para probar Silver y Gold; no avanza el watermark |
# 
# El pipeline puede sustituir estos valores desde la actividad del notebook.

# PARAMETERS CELL ********************

dias_historia_inicial = 70   # Solo en la primera carga, cuando aún no hay watermark.
solapamiento_horas = 24      # Margen hacia atrás desde el watermark confirmado.
filas_por_pagina = 1000      # Máximo que admite Crossref con cursor.
correo_contacto = ""         # Opcional: activa el pool "polite" de Crossref (parámetro mailto).
replay_run_id = ""           # Repite las páginas guardadas de esa ejecución sin llamar a la API.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Sesión, Lakehouse y esquemas
# 
# **Entrada:** la sesión de Spark que da Fabric. **Decisión:** se comprueba que el Lakehouse predeterminado sea el correcto, para no escribir en otro por error, y se fija la zona horaria UTC para que Spark no convierta fechas según la región del workspace. `run_id` combina el instante UTC con un sufijo aleatorio: cada intento queda auditado por separado, incluso si se repite. **Salida:** los esquemas `control`, `bronze`, `silver` y `gold` existen en **Tables**.

# CELL ********************

import json
import time
import uuid
from datetime import datetime, timedelta, timezone

import notebookutils
import requests
from delta.tables import DeltaTable
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "LH_Crossref"
lakehouse_actual = notebookutils.runtime.context.get("defaultLakehouseName")
if lakehouse_actual != LAKEHOUSE:
    raise ValueError(f"Asocia {LAKEHOUSE} como Lakehouse predeterminado (ahora: {lakehouse_actual}).")

for esquema in ("control", "bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}")

inicio = datetime.now(timezone.utc).replace(microsecond=0)
run_id = inicio.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
modo = "REPLAY" if replay_run_id else "LIVE"
FORMATO = "%Y-%m-%dT%H:%M:%S"
CONTROL_DIR = "Files/bronze/_control/crossref"
BASE = f"Files/bronze/crossref/fecha={inicio:%Y-%m-%d}/run_id={run_id}"
print(f"run_id={run_id} · modo={modo}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Revistas observadas
# 
# **Entrada:** la tabla de configuración `control.crossref_revistas`. Si no existe, se crea con las cinco revistas del caso. **Decisión:** la lista de revistas es **dato, no código**. Para sumar una revista basta con insertar una fila, y la siguiente ejecución la incluye:
# 
# ```sql
# INSERT INTO control.crossref_revistas VALUES ('0092-8674', 'Cell', 'Élite', 'Referencia mundial en biología.', 6, true)
# ```
# 
# Una revista nueva entra desde la ventana de esa ejecución: su historial anterior no se recupera solo. Para retirarla sin borrar datos se pone `activa = false`. **Salida:** el diccionario `revistas` (ISSN → nombre) que recorre la extracción. La descripción y la categoría alimentan el tooltip del tablero.

# CELL ********************

REVISTAS_INICIALES = [
    ("0028-0836", "Nature", "Élite",
     "La revista científica más conocida del mundo. Publica investigación de todas las áreas."),
    ("0036-8075", "Science", "Élite",
     "Revista de la Asociación Estadounidense para el Avance de la Ciencia (AAAS), rival histórica de Nature."),
    ("2041-1723", "Nature Communications", "Selectiva de acceso abierto",
     "Revista multidisciplinaria de acceso abierto del grupo Nature."),
    ("2045-2322", "Scientific Reports", "Megarrevista",
     "Megarrevista de Springer Nature: acepta trabajos técnicamente correctos de cualquier área."),
    ("1932-6203", "PLOS One", "Megarrevista",
     "Megarrevista pionera del acceso abierto, de la organización sin fines de lucro PLOS."),
]

if not spark.catalog.tableExists("control.crossref_revistas"):
    (spark.createDataFrame(
        [(issn, nombre, categoria, descripcion, orden, True)
         for orden, (issn, nombre, categoria, descripcion) in enumerate(REVISTAS_INICIALES, 1)],
        "issn string, revista string, categoria string, descripcion string, orden int, activa boolean")
     .write.format("delta").saveAsTable("control.crossref_revistas"))

revistas = {f["issn"]: f["revista"] for f in
            spark.table("control.crossref_revistas").where("activa").orderBy("orden").collect()}
if not revistas:
    raise ValueError("No hay revistas activas en control.crossref_revistas.")
print(f"{len(revistas)} revistas activas: " + ", ".join(revistas.values()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Ventana de la consulta y registro de la ejecución
# 
# **Entrada:** `control.crossref_watermark`, el instante hasta el que ya se procesó todo con éxito. **Decisión:**
# 
# | Situación | Ventana que se consulta |
# |---|---|
# | Primera carga (sin watermark) | Desde hace `dias_historia_inicial` días hasta ahora |
# | Carga diaria | Desde `watermark − solapamiento_horas` hasta ahora |
# | Repetición (`replay_run_id`) | La misma ventana de la ejecución original |
# 
# La ventana es **cerrada**: el límite superior se fija al empezar, así lo que llegue durante la extracción entra en la siguiente. Si una ejecución anterior quedó `EN_CURSO` es porque falló o se canceló, y se marca como `INTERRUMPIDA`.
# 
# **Salida:** una fila `EN_CURSO` en `control.crossref_ejecuciones`. NB02 y NB03 la actualizan y NB03 la cierra como `CORRECTA`. El watermark se guarda como texto ISO en UTC para que no dependa de la zona horaria de nadie.

# CELL ********************

EJECUCIONES_SCHEMA = (
    "run_id string, modo string, replay_de string, inicio_utc timestamp, fin_utc timestamp, "
    "ventana_desde_utc timestamp, ventana_hasta_utc timestamp, estado string, fase string, "
    "paginas long, filas_leidas long, filas_aceptadas long, filas_rechazadas long, "
    "doi_insertados long, doi_actualizados long, detalle string")
WATERMARK_SCHEMA = ("proceso string, watermark_utc string, inicio_observacion_utc string, "
                    "ultimo_run_id string, actualizado_utc timestamp")
for tabla, esquema in (("control.crossref_ejecuciones", EJECUCIONES_SCHEMA),
                       ("control.crossref_watermark", WATERMARK_SCHEMA)):
    if not spark.catalog.tableExists(tabla):
        spark.createDataFrame([], esquema).write.format("delta").saveAsTable(tabla)

# Una ejecución que sigue EN_CURSO no terminó (falló o se canceló): queda como interrumpida.
DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
    condition="estado = 'EN_CURSO'", set={"estado": "'INTERRUMPIDA'"})


def a_utc(texto):
    return datetime.strptime(texto[:19], FORMATO).replace(tzinfo=timezone.utc)


estado_wm = spark.table("control.crossref_watermark").where("proceso = 'crossref'").collect()
watermark_previo = estado_wm[0]["watermark_utc"] if estado_wm else None

if replay_run_id:
    original = (spark.table("control.crossref_ejecuciones")
                .where(F.col("run_id") == replay_run_id)
                .select(F.date_format("ventana_desde_utc", "yyyy-MM-dd'T'HH:mm:ss").alias("desde"),
                        F.date_format("ventana_hasta_utc", "yyyy-MM-dd'T'HH:mm:ss").alias("hasta"))
                .collect())
    if not original:
        raise ValueError(f"No existe la ejecución {replay_run_id} en control.crossref_ejecuciones.")
    desde, hasta = a_utc(original[0]["desde"]), a_utc(original[0]["hasta"])
else:
    hasta = inicio
    desde = (a_utc(watermark_previo) - timedelta(hours=solapamiento_horas) if watermark_previo
             else hasta - timedelta(days=dias_historia_inicial))

# Inicio de la observación: se fija en la primera carga y no cambia después.
inicio_observacion = (estado_wm[0]["inicio_observacion_utc"] if estado_wm
                      else desde.strftime(FORMATO) + "Z")

(spark.createDataFrame(
    [(run_id, modo, replay_run_id or None, inicio, None, desde, hasta, "EN_CURSO", "INICIO",
      0, 0, None, None, None, None, None)], EJECUCIONES_SCHEMA)
 .write.format("delta").mode("append").saveAsTable("control.crossref_ejecuciones"))

tipo = "repetición" if replay_run_id else ("incremental" if watermark_previo else "carga inicial")
print(f"Ventana UTC: {desde:%Y-%m-%d %H:%M} → {hasta:%Y-%m-%d %H:%M} ({tipo})")
print(f"Watermark previo: {watermark_previo or 'ninguno'} · inicio de la observación: {inicio_observacion}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Cliente de la API
# 
# **Entrada:** ISSN, ventana y cursor. **Decisión:**
# - `from-update-date` y `until-update-date` filtran por fecha de **depósito** (la última vez que la editorial envió o corrigió el registro). Crossref respeta la hora: se comprobó que dos medias jornadas suman exactamente el día completo.
# - `select` pide solo los campos que se usan. Sin él, cada registro trae la lista completa de referencias bibliográficas: en PLOS One baja de unos 21 KB a 5 KB por registro.
# - El pool público admite **una consulta por segundo y de una en una**, así que se espera 1,1 s entre llamadas.
# - Solo se reintentan los errores transitorios (429, 5xx, caídas de conexión y tiempos agotados), respetando `Retry-After` o con espera exponencial. Un 400 o un 404 es un error de la consulta: se detiene sin reintentar.
# 
# **Salida:** la función `consultar_pagina`, que devuelve el texto original de la respuesta y su contenido interpretado.

# CELL ********************

URL_API = "https://api.crossref.org/journals/{issn}/works"
CAMPOS = ("DOI,title,author,container-title,publisher,type,published,created,deposited,URL,"
          "license,abstract,ISSN,assertion,funder,is-referenced-by-count,references-count")
INTERVALO_SEG = 1.1          # Pool público: una consulta de lista por segundo.
REINTENTABLES = {429, 500, 502, 503, 504}
MAX_INTENTOS = 5

sesion = requests.Session()
sesion.headers.update({"User-Agent": "DataDays-Observatorio-Crossref/1.0",
                       "Accept": "application/json"})
_ultima_llamada = [0.0]


def consultar_pagina(issn, desde_txt, hasta_txt, cursor, filas, mailto=""):
    # Devuelve (texto original, message) de una página. Reintenta solo errores transitorios.
    params = {"filter": f"from-update-date:{desde_txt},until-update-date:{hasta_txt}",
              "rows": filas, "cursor": cursor, "select": CAMPOS}
    if mailto:
        params["mailto"] = mailto
    motivo = ""
    for intento in range(1, MAX_INTENTOS + 1):
        espera = INTERVALO_SEG - (time.monotonic() - _ultima_llamada[0])
        if espera > 0:
            time.sleep(espera)
        _ultima_llamada[0] = time.monotonic()
        retry_after = ""
        try:
            respuesta = sesion.get(URL_API.format(issn=issn), params=params, timeout=(15, 120))
            if respuesta.status_code not in REINTENTABLES:
                respuesta.raise_for_status()   # 4xx distinto de 429: error de la consulta.
                cuerpo = respuesta.json()
                if cuerpo.get("status") != "ok" or not isinstance(cuerpo.get("message"), dict):
                    raise ValueError(f"Respuesta inesperada de Crossref ({issn}): {respuesta.text[:300]}")
                return respuesta.text, cuerpo["message"]
            motivo = f"HTTP {respuesta.status_code}"
            retry_after = respuesta.headers.get("Retry-After", "")
        except (requests.ConnectionError, requests.Timeout,
                requests.exceptions.ChunkedEncodingError) as error:
            motivo = type(error).__name__
        if intento < MAX_INTENTOS:
            pausa = int(retry_after) if retry_after.isdigit() else min(2 ** intento, 60)
            print(f"  {issn}: {motivo}; reintento {intento}/{MAX_INTENTOS - 1} en {pausa} s")
            time.sleep(pausa)
    raise RuntimeError(f"Crossref no respondió tras {MAX_INTENTOS} intentos (ISSN {issn}, último error: {motivo}).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Extracción página a página
# 
# **Entrada:** las revistas activas y la ventana. **Decisión:** se recorre cada revista con **cursor** (`cursor=*` en la primera página y luego `next-cursor`). Cada página se guarda en Files **antes** de seguir. `put(..., False)` no sobrescribe: si el archivo existiera, la ejecución se detiene en vez de pisar evidencia. La revista termina cuando una página trae menos registros que `filas_por_pagina` o cuando ya se leyó el total que informa la API. `MAX_PAGINAS` evita un bucle infinito si la API devolviera siempre el mismo cursor.
# 
# En una repetición no se llama a la API: se releen los JSON guardados de la ejecución original.
# 
# **Salida:** las listas `paginas` e `items` para las tablas Bronze y un resumen por revista con páginas, registros leídos y total informado. NB03 usa ese resumen en el control de paginación completa.

# CELL ********************

MAX_PAGINAS = 200
MAX_BYTES = 128 * 1024 * 1024
desde_txt, hasta_txt = desde.strftime(FORMATO), hasta.strftime(FORMATO)
paginas, items, resumen = [], [], {}


def registrar(issn, pagina, texto, mensaje, ruta):
    lote = mensaje.get("items") or []
    total_api = int(mensaje.get("total-results") or 0)
    paginas.append((run_id, issn, pagina, len(lote), total_api, ruta, len(texto.encode("utf-8"))))
    for posicion, item in enumerate(lote):
        doi = (item.get("DOI") or "").strip().lower() or None
        items.append((run_id, issn, pagina, posicion, doi,
                      json.dumps(item, ensure_ascii=False, separators=(",", ":"))))
    r = resumen.setdefault(issn, {"revista": revistas.get(issn, issn), "paginas": 0,
                                  "filas": 0, "total_api": total_api})
    r["paginas"] += 1
    r["filas"] += len(lote)
    return lote, total_api, mensaje.get("next-cursor")


if replay_run_id:
    originales = (spark.table("bronze.crossref_paginas").where(F.col("run_id") == replay_run_id)
                  .orderBy("issn", "pagina").collect())
    if not originales:
        raise ValueError(f"No hay páginas guardadas de la ejecución {replay_run_id}.")
    for p in originales:
        texto = notebookutils.fs.head(p["ruta_json"], MAX_BYTES)
        registrar(p["issn"], p["pagina"], texto, json.loads(texto)["message"], p["ruta_json"])
    for r in resumen.values():
        print(f"{r['revista']:<24} {r['filas']:>6} registros en {r['paginas']} página(s) (repetición)")
else:
    for issn, nombre in revistas.items():
        cursor, leidas = "*", 0
        for pagina in range(1, MAX_PAGINAS + 1):
            texto, mensaje = consultar_pagina(issn, desde_txt, hasta_txt, cursor,
                                              filas_por_pagina, correo_contacto)
            ruta = f"{BASE}/issn={issn}/pagina_{pagina:04d}.json"
            if not notebookutils.fs.put(ruta, texto, False):
                raise RuntimeError(f"No se pudo guardar {ruta}")
            lote, total_api, cursor = registrar(issn, pagina, texto, mensaje, ruta)
            leidas += len(lote)
            if len(lote) < filas_por_pagina or leidas >= total_api:
                break
            if not cursor:
                raise RuntimeError(f"Crossref no devolvió next-cursor ({issn}, página {pagina}).")
        else:
            raise RuntimeError(f"{issn} superó {MAX_PAGINAS} páginas: revisa la ventana antes de seguir.")
        print(f"{nombre:<24} {leidas:>6} registros en {pagina} página(s) · total informado: {total_api}")

filas_leidas = len(items)
if not paginas:
    raise RuntimeError("No se registró ninguna página.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Tablas Bronze (solo append)
# 
# **Entrada:** las páginas y los registros de la ejecución. **Decisión:** las dos tablas son de **solo append**: nunca se reemplazan ni se borran filas, así cada ejecución queda como evidencia. El esquema es explícito para que Spark no tenga que adivinar tipos. `record_json` guarda el registro sin aplicar ninguna regla de negocio; la interpretación es trabajo de Silver. **Salida:** `bronze.crossref_paginas` y `bronze.crossref_items` con las filas de este `run_id`.

# CELL ********************

PAGINAS_SCHEMA = ("run_id string, issn string, pagina int, filas int, total_api long, "
                  "ruta_json string, bytes long")
ITEMS_SCHEMA = ("run_id string, issn string, pagina int, posicion int, doi_clave string, "
                "record_json string")

(spark.createDataFrame(paginas, PAGINAS_SCHEMA).withColumn("ingestado_utc", F.lit(inicio))
 .write.format("delta").mode("append").saveAsTable("bronze.crossref_paginas"))
(spark.createDataFrame(items, ITEMS_SCHEMA).withColumn("ingestado_utc", F.lit(inicio))
 .write.format("delta").mode("append").saveAsTable("bronze.crossref_items"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Comprobación y traspaso a Silver
# 
# **Entrada:** lo que quedó escrito en Delta. **Decisión:** se cuentan otra vez las filas de este `run_id` y se comparan con lo leído de la API. Solo si coinciden se escribe el manifiesto y se actualiza `current_run.json`, el puntero que leerá Silver. **Salida:** el manifiesto de la ejecución (no se sobrescribe), el puntero actualizado y la fila de auditoría en fase `BRONZE`. Esto todavía no autoriza a publicar nada en Gold.

# CELL ********************

escritas = spark.table("bronze.crossref_items").where(F.col("run_id") == run_id).count()
paginas_escritas = spark.table("bronze.crossref_paginas").where(F.col("run_id") == run_id).count()
if escritas != filas_leidas or paginas_escritas != len(paginas):
    raise ValueError(f"Bronze incompleto: {escritas}/{filas_leidas} registros, "
                     f"{paginas_escritas}/{len(paginas)} páginas.")

manifiesto = {
    "run_id": run_id, "modo": modo, "replay_de": replay_run_id or None,
    "inicio_utc": inicio.strftime(FORMATO) + "Z",
    "ventana_desde_utc": desde_txt + "Z", "ventana_hasta_utc": hasta_txt + "Z",
    "watermark_previo_utc": watermark_previo, "inicio_observacion_utc": inicio_observacion,
    "solapamiento_horas": solapamiento_horas, "filas_por_pagina": filas_por_pagina,
    "revistas_activas": len(revistas), "revistas": resumen,
    "paginas": len(paginas), "filas": filas_leidas, "ruta_base": BASE,
}
texto_manifiesto = json.dumps(manifiesto, ensure_ascii=False, indent=2)
notebookutils.fs.put(f"{BASE}/manifest.json", texto_manifiesto, False)
notebookutils.fs.put(f"{CONTROL_DIR}/current_run.json", texto_manifiesto, True)

DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
    condition=F.col("run_id") == run_id,
    set={"fase": F.lit("BRONZE"),
         "paginas": F.lit(len(paginas)).cast("long"),
         "filas_leidas": F.lit(filas_leidas).cast("long")})

salida = {"fase": "Bronze", "run_id": run_id, "modo": modo, "paginas": len(paginas),
          "registros": filas_leidas, "ventana": f"{desde_txt}Z → {hasta_txt}Z"}
print(json.dumps(salida, ensure_ascii=False))
notebookutils.notebook.exit(json.dumps(salida, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
