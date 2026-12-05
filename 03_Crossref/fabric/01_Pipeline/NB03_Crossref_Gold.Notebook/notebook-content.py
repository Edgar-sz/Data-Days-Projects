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

# # NB03 · Silver → Gold
# 
# **Capa Gold del Observatorio de revistas científicas.** Construye el modelo en estrella para Power BI, calcula los **controles de calidad** de la ejecución y, solo si todo está en verde, **confirma el nuevo watermark**. Al final sincroniza el punto de conexión SQL y refresca el modelo semántico.
# 
# **Antes de ejecutar:** Lakehouse predeterminado `LH03_Publicaciones`; NB01 y NB02 terminados bien para la misma ejecución.
# 
# **Qué es una publicación «nueva»:** un DOI registrado por primera vez en Crossref (`creado_utc`) **dentro del periodo observado**. La consulta incremental filtra por fecha de **depósito**, así que también trae artículos antiguos que la editorial volvió a enviar (correcciones, referencias añadidas). Esos quedan en Silver, pero **no cuentan como nuevos**: si se contaran, aparecerían semanas de hace años con conteos parciales que engañan. El periodo observado empieza el **primer lunes completo** después del inicio de la observación, para que todas las semanas del tablero estén completas, salvo la semana en curso, que se marca como provisional.
# 
# | Tabla Gold | Grano |
# |---|---|
# | `dim_revista` | Una fila por revista activa |
# | `dim_semana` | Una fila por semana (lunes a domingo, UTC) del periodo observado |
# | `dim_editorial`, `dim_licencia`, `dim_financiador` | Un valor distinto por fila |
# | `fact_publicacion` | Una fila por DOI nuevo |
# | `fact_actividad_semanal` | Una fila por revista y semana, **con ceros** en las semanas sin registros |
# | `puente_publicacion_financiador` | Una fila por publicación y financiador |
# | `dim_control`, `fact_controles_actuales` | Controles C01–C10 de la última ejecución |
# | `fact_ejecuciones` | Historial de ejecuciones, incluidas las fallidas |
# | `resumen_carga` | Una fila con el estado de la carga para el tablero |


# MARKDOWN ********************

# ## Parámetros
# 
# `nombre_modelo` es el modelo semántico que se refresca al terminar; tiene que llamarse igual que el publicado en el workspace. Si se deja vacío o el modelo todavía no existe, Gold se publica igual y el refresco se omite con un aviso. Es útil en las primeras ejecuciones, antes de crear el modelo.

# PARAMETERS CELL ********************

nombre_modelo = "PBI_Crossref"   # Vacío = no refrescar el modelo semántico.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Sesión y autorización de Silver
# 
# **Entrada:** `current_run.json` y `silver_ready.json`. **Decisión:** Gold solo procesa la ejecución que Silver dejó en estado `READY`. Si los dos archivos no hablan del mismo `run_id`, el notebook se detiene. **Salida:** el manifiesto, el estado de Silver y las tablas de origen.

# CELL ********************

import json
import time
from datetime import date, datetime, timedelta, timezone

import notebookutils
import requests
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

LAKEHOUSE = "LH_Crossref"
lakehouse_actual = notebookutils.runtime.context.get("defaultLakehouseName")
if lakehouse_actual != LAKEHOUSE:
    raise ValueError(f"Asocia {LAKEHOUSE} como Lakehouse predeterminado (ahora: {lakehouse_actual}).")

CONTROL_DIR = "Files/bronze/_control/crossref"
FORMATO = "%Y-%m-%dT%H:%M:%S"
manifiesto = json.loads(notebookutils.fs.head(f"{CONTROL_DIR}/current_run.json", 10 * 1024 * 1024))
estado_silver = json.loads(notebookutils.fs.head(f"{CONTROL_DIR}/silver_ready.json", 1024 * 1024))
run_id, modo = manifiesto["run_id"], manifiesto["modo"]
if estado_silver.get("run_id") != run_id or estado_silver.get("estado") != "READY":
    raise ValueError("Silver no validó la ejecución actual: ejecuta NB02 antes que NB03.")


def a_utc(texto):
    return datetime.strptime(texto[:19], FORMATO).replace(tzinfo=timezone.utc)


hasta = a_utc(manifiesto["ventana_hasta_utc"])
desde = a_utc(manifiesto["ventana_desde_utc"])
inicio_observacion = a_utc(manifiesto["inicio_observacion_utc"])
watermark_previo = manifiesto["watermark_previo_utc"]

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
silver = spark.table("silver.crossref_publicaciones")
revistas_cfg = spark.table("control.crossref_revistas").where("activa")
print(f"run_id={run_id} · modo={modo} · datos hasta {hasta:%Y-%m-%d %H:%M} UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Calendario de semanas
# 
# **Entrada:** el inicio de la observación y el final de la ventana. **Decisión:** las semanas van de lunes a domingo en UTC y se identifican con la **semana ISO** (`S48 · 2026`). Se calculan con el calendario ISO de Python, que maneja bien los cambios de año: la semana del 29 de diciembre de 2025 es la S01 de 2026. La primera semana es el primer lunes completo; la última, la semana en curso, que queda `En curso` (provisional). `semanas_atras` vale 0 en la semana en curso, 1 en la última cerrada y así sucesivamente. Con eso, comparar la última semana cerrada con las cuatro anteriores es un filtro simple en DAX, sin depender de `TODAY()`. **Salida:** `dim_semana` y el instante `inicio_analisis` a partir del cual una publicación cuenta como nueva.

# CELL ********************

def calendario_semanas(inicio_obs, fin):
    # Semanas completas desde el primer lunes 00:00 UTC posterior o igual a inicio_obs.
    lunes_inicio = inicio_obs.date() - timedelta(days=inicio_obs.weekday())
    medianoche = datetime(lunes_inicio.year, lunes_inicio.month, lunes_inicio.day, tzinfo=timezone.utc)
    primera = lunes_inicio if inicio_obs == medianoche else lunes_inicio + timedelta(days=7)
    actual = fin.date() - timedelta(days=fin.weekday())
    filas, semana = [], primera
    while semana <= actual:
        anio_iso, numero_iso, _ = semana.isocalendar()
        fin_semana = semana + timedelta(days=6)
        en_curso = semana == actual
        filas.append((int(semana.strftime("%Y%m%d")), semana, fin_semana, anio_iso, numero_iso,
                      f"S{numero_iso:02d} · {anio_iso}",
                      f"{semana:%d/%m} – {fin_semana:%d/%m}",
                      "En curso" if en_curso else "Cerrada", not en_curso,
                      (actual - semana).days // 7))
        semana += timedelta(days=7)
    return primera, filas


# En una repetición, Silver puede tener datos más recientes que la ventana repetida:
# el calendario llega siempre hasta el watermark vigente.
fin_calendario = max(hasta, a_utc(watermark_previo)) if watermark_previo else hasta
primera_semana, filas_semana = calendario_semanas(inicio_observacion, fin_calendario)
if len(filas_semana) < 2:
    raise ValueError("El periodo observado aún no tiene una semana cerrada: amplía dias_historia_inicial.")
inicio_analisis = datetime(primera_semana.year, primera_semana.month, primera_semana.day, tzinfo=timezone.utc)
fin_analisis = inicio_analisis + timedelta(days=7 * len(filas_semana))
dim_semana = spark.createDataFrame(filas_semana,
    "semana_key int, semana_inicio date, semana_fin date, anio_iso int, semana_iso int, "
    "etiqueta string, rango string, estado string, es_cerrada boolean, semanas_atras int")
print(f"{len(filas_semana)} semanas: {filas_semana[0][5]} → {filas_semana[-1][5]} (en curso)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Dimensiones
# 
# **Entrada:** Silver y la configuración de revistas. **Decisión:**
# - Las claves se generan con `xxhash64` sobre un prefijo y el valor natural (ISSN, editorial, licencia, financiador). Son estables entre ejecuciones y no dependen del orden de las filas. Las colisiones se comprueban más abajo.
# - `nuevas` son las publicaciones de las revistas activas registradas desde `inicio_analisis`.
# - La editorial principal de cada revista es la más frecuente en Silver.
# - Un financiador se identifica por su DOI del registro de financiadores de Crossref. Si no tiene, por su nombre en minúsculas. Como nombre visible se usa la variante más frecuente: así «National Natural Science Foundation of China» y «the National Natural Science Foundation of China» cuentan como uno solo.
# 
# **Salida:** `dim_revista`, `dim_editorial`, `dim_licencia`, `dim_financiador`.

# CELL ********************

def clave(prefijo, *columnas):
    return F.xxhash64(F.lit(prefijo), *columnas)


nuevas = (silver.where((F.col("creado_utc") >= F.lit(inicio_analisis))
                       & (F.col("creado_utc") < F.lit(fin_analisis)))
          .join(revistas_cfg.select("issn"), "issn")
          .withColumn("editorial", F.coalesce("editorial", F.lit("Sin editorial")))
          .withColumn("licencia", F.coalesce("licencia", F.lit("Sin licencia"))))

editorial_principal = (silver.where(F.col("editorial").isNotNull())
    .groupBy("issn", "editorial").count()
    .withColumn("_n", F.row_number().over(
        Window.partitionBy("issn").orderBy(F.desc("count"), F.asc("editorial"))))
    .where("_n = 1").select("issn", F.col("editorial").alias("editorial_principal")))
dim_revista = (revistas_cfg.join(editorial_principal, "issn", "left")
    .select(clave("revista", "issn").alias("revista_key"), "issn", "revista", "categoria",
            "descripcion", "orden",
            F.coalesce("editorial_principal", F.lit("Sin datos")).alias("editorial_principal")))

dim_editorial = (nuevas.select("editorial").distinct()
    .select(clave("editorial", "editorial").alias("editorial_key"), "editorial"))

dim_licencia = (nuevas.groupBy("licencia").agg(F.max("es_acceso_abierto").alias("es_acceso_abierto"))
    .select(clave("licencia", "licencia").alias("licencia_key"), "licencia",
            F.when(F.col("es_acceso_abierto"), "Acceso abierto")
             .otherwise("Sin licencia abierta").alias("tipo_acceso")))

financiadores = (nuevas.select("doi_clave", F.explode("financiadores").alias("f"))
    .select("doi_clave", F.col("f.doi").alias("fin_doi"), F.col("f.nombre").alias("fin_nombre"))
    .withColumn("financiador_id", F.coalesce("fin_doi", F.lower(F.trim("fin_nombre"))))
    .where(F.col("financiador_id").isNotNull() & (F.col("financiador_id") != "")))
nombre_financiador = (financiadores.where(F.col("fin_nombre").isNotNull())
    .groupBy("financiador_id", "fin_nombre").count()
    .withColumn("_n", F.row_number().over(
        Window.partitionBy("financiador_id").orderBy(F.desc("count"), F.asc("fin_nombre"))))
    .where("_n = 1").select("financiador_id", F.col("fin_nombre").alias("financiador")))
dim_financiador = (financiadores.select("financiador_id").distinct()
    .join(nombre_financiador, "financiador_id", "left")
    .select(clave("financiador", "financiador_id").alias("financiador_key"), "financiador_id",
            F.coalesce("financiador", "financiador_id").alias("financiador")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Hechos
# 
# **Entrada:** `nuevas` y las dimensiones. **Decisión:**
# - `fact_publicacion` guarda una fila por DOI nuevo. Las banderas (`tiene_orcid`, `es_acceso_abierto`…) van como 0/1 para sumarlas directo en DAX. El título y la URL permiten un detalle con enlace al artículo.
# - `fact_actividad_semanal` cruza **todas** las revistas con **todas** las semanas y rellena con 0 las que no tuvieron registros. Así el gráfico baja a cero en vez de saltarse la semana, y la media de cuatro semanas siempre divide entre cuatro semanas reales.
# - `puente_publicacion_financiador` resuelve la relación de muchos a muchos: un artículo puede tener varios financiadores.
# 
# **Salida:** los tres hechos.

# CELL ********************

BANDERAS = ["tiene_orcid", "tiene_resumen", "tiene_licencia", "es_acceso_abierto"]
fact_publicacion = nuevas.select(
    clave("publicacion", "doi_clave").alias("publicacion_key"),
    clave("revista", "issn").alias("revista_key"),
    F.date_format(F.date_trunc("week", "creado_utc"), "yyyyMMdd").cast("int").alias("semana_key"),
    clave("editorial", "editorial").alias("editorial_key"),
    clave("licencia", "licencia").alias("licencia_key"),
    "doi", "titulo", "url",
    F.to_date("creado_utc").alias("fecha_registro"), "fecha_publicacion", "anio_publicacion",
    "num_autores", *[F.col(b).cast("int").alias(b) for b in BANDERAS],
    "fecha_recibido", "fecha_aceptado", "dias_revision", "num_referencias", "citas",
    F.when(F.col("financiadores").isNull(), 0).otherwise(F.size("financiadores")).alias("num_financiadores"))

puente_financiador = (financiadores
    .select(clave("publicacion", "doi_clave").alias("publicacion_key"),
            clave("financiador", "financiador_id").alias("financiador_key"))
    .distinct())

conteos = fact_publicacion.groupBy("revista_key", "semana_key").agg(
    F.count("*").alias("publicaciones_nuevas"),
    F.sum("tiene_orcid").alias("con_orcid"),
    F.sum("tiene_resumen").alias("con_resumen"),
    F.sum("tiene_licencia").alias("con_licencia"),
    F.sum("es_acceso_abierto").alias("con_acceso_abierto"))
METRICAS_SEMANA = ["publicaciones_nuevas", "con_orcid", "con_resumen", "con_licencia", "con_acceso_abierto"]
fact_actividad_semanal = (dim_revista.select("revista_key")
    .crossJoin(dim_semana.select("semana_key"))
    .join(conteos, ["revista_key", "semana_key"], "left")
    .fillna(0, subset=METRICAS_SEMANA)
    .select("revista_key", "semana_key", *[F.col(m).cast("long").alias(m) for m in METRICAS_SEMANA]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Fijar los resultados e integridad del modelo
# 
# **Entrada:** dimensiones y hechos. **Decisión:** `localCheckpoint` materializa cada tabla **una sola vez**: los controles y la escritura usan exactamente los mismos datos, y Spark no vuelve a calcular todo en cada recuento. Después se exige:
# - claves no nulas y únicas en cada dimensión (también detecta colisiones de hash),
# - el grano declarado en cada hecho,
# - ninguna clave de hecho sin su dimensión (huérfanos).
# 
# Una falla estructural detiene el notebook **antes** de escribir nada en Gold. **Salida:** `tablas` validadas y el número de huérfanos para el control C09.

# CELL ********************

tablas = {
    "dim_revista": dim_revista, "dim_semana": dim_semana, "dim_editorial": dim_editorial,
    "dim_licencia": dim_licencia, "dim_financiador": dim_financiador,
    "fact_publicacion": fact_publicacion, "fact_actividad_semanal": fact_actividad_semanal,
    "puente_publicacion_financiador": puente_financiador,
}
tablas = {nombre: df.localCheckpoint(eager=True) for nombre, df in tablas.items()}


def exigir_unicidad(nombre, columnas):
    df = tablas[nombre]
    if df.where(" OR ".join(f"{c} IS NULL" for c in columnas)).limit(1).count():
        raise ValueError(f"{nombre}: clave nula en {columnas}")
    if df.groupBy(*columnas).count().where("count > 1").limit(1).count():
        raise ValueError(f"{nombre}: clave repetida o colisión de hash en {columnas}")


for nombre, columnas in [("dim_revista", ["revista_key"]), ("dim_semana", ["semana_key"]),
                         ("dim_editorial", ["editorial_key"]), ("dim_licencia", ["licencia_key"]),
                         ("dim_financiador", ["financiador_key"]), ("fact_publicacion", ["publicacion_key"]),
                         ("fact_actividad_semanal", ["revista_key", "semana_key"]),
                         ("puente_publicacion_financiador", ["publicacion_key", "financiador_key"])]:
    exigir_unicidad(nombre, columnas)

RELACIONES = [("fact_publicacion", "revista_key", "dim_revista"),
              ("fact_publicacion", "semana_key", "dim_semana"),
              ("fact_publicacion", "editorial_key", "dim_editorial"),
              ("fact_publicacion", "licencia_key", "dim_licencia"),
              ("fact_actividad_semanal", "revista_key", "dim_revista"),
              ("fact_actividad_semanal", "semana_key", "dim_semana"),
              ("puente_publicacion_financiador", "publicacion_key", "fact_publicacion"),
              ("puente_publicacion_financiador", "financiador_key", "dim_financiador")]
huerfanos = 0
for hecho, columna, dimension in RELACIONES:
    sin_dim = (tablas[hecho].select(columna).distinct()
               .join(tablas[dimension].select(columna), columna, "left_anti").count())
    if sin_dim:
        print(f"Huérfanos: {hecho}.{columna} → {dimension}: {sin_dim}")
    huerfanos += sin_dim

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Controles de calidad C01–C10
# 
# **Entrada:** el manifiesto de Bronze, el estado de Silver y las tablas Gold fijadas. **Decisión:** cada control tiene un valor observado, un umbral y un resultado (`OK`, `AVISO` o `FALLO`). Un `AVISO` se publica y se ve en el tablero; un `FALLO` marca la ejecución como `FALLIDA` y detiene el notebook **sin escribir Gold y sin mover el watermark**.
# 
# | Control | Qué demuestra |
# |---|---|
# | C01 · C02 · C03 | Bronze consultó todas las revistas, recorrió todas las páginas y guardó todo lo leído |
# | C04 · C05 · C06 | Silver no perdió registros, el rechazo está bajo el umbral y hay un solo registro por DOI |
# | C07 · C08 · C09 | Gold tiene todas las semanas de cada revista, concilia con Silver y no tiene huérfanos |
# | C10 | La ventana empezó antes del watermark previo: no quedó ningún hueco sin consultar |
# 
# **Salida:** `dim_control` y `fact_controles_actuales`.

# CELL ********************

revistas_activas = tablas["dim_revista"].count()
semanas = tablas["dim_semana"].count()
bronze_escritas = spark.table("bronze.crossref_items").where(F.col("run_id") == run_id).count()
desajustes = sum(1 for r in manifiesto["revistas"].values() if r["filas"] != r["total_api"])
duplicados_silver = silver.count() - silver.select("doi_clave").distinct().count()
publicaciones_gold = tablas["fact_publicacion"].count()
nuevas_silver = nuevas.count()
filas_actividad = tablas["fact_actividad_semanal"].count()
suma_actividad = tablas["fact_actividad_semanal"].agg(F.sum("publicaciones_nuevas")).first()[0] or 0
s = estado_silver


def resultado(ok, aviso=False):
    return "OK" if ok else ("AVISO" if aviso else "FALLO")


if modo == "REPLAY":
    solapamiento_h, c10 = 0.0, "AVISO"            # Una repetición no mueve el watermark.
elif watermark_previo is None:
    solapamiento_h, c10 = 0.0, "OK"               # Carga inicial: no hay ventana previa.
else:
    solapamiento_h = round((a_utc(watermark_previo) - desde).total_seconds() / 3600, 2)
    c10 = resultado(solapamiento_h >= 0)

controles = [
    (1, "C01", "Bronze", "Revistas consultadas", "Cada revista activa respondió",
     len(manifiesto["revistas"]), revistas_activas,
     resultado(len(manifiesto["revistas"]) == revistas_activas, aviso=True)),
    (2, "C02", "Bronze", "Paginación completa", "Revistas cuyo total leído difiere del total que informa la API",
     desajustes, 0, resultado(desajustes == 0, aviso=True)),
    (3, "C03", "Bronze", "Registros guardados", "Registros en Delta = registros leídos de la API",
     bronze_escritas, manifiesto["filas"], resultado(bronze_escritas == manifiesto["filas"])),
    (4, "C04", "Silver", "Conciliación", "Recibidos = aceptados + rechazados",
     s["aceptadas"] + s["rechazadas"], s["recibidas"], resultado(s["aceptadas"] + s["rechazadas"] == s["recibidas"])),
    (5, "C05", "Silver", "Rechazos (%)", "Porcentaje de registros rechazados frente al umbral",
     s["pct_rechazo"], s["umbral_rechazo_pct"],
     "OK" if s["rechazadas"] == 0 else resultado(s["pct_rechazo"] <= s["umbral_rechazo_pct"], aviso=True)),
    (6, "C06", "Silver", "DOI únicos", "Filas repetidas por DOI en Silver",
     duplicados_silver, 0, resultado(duplicados_silver == 0)),
    (7, "C07", "Gold", "Semanas completas", "Filas de actividad = revistas × semanas",
     filas_actividad, revistas_activas * semanas, resultado(filas_actividad == revistas_activas * semanas)),
    (8, "C08", "Gold", "Conciliación con Silver", "Publicaciones nuevas en Gold = en Silver = suma semanal",
     publicaciones_gold, nuevas_silver,
     resultado(publicaciones_gold == nuevas_silver == suma_actividad)),
    (9, "C09", "Gold", "Relaciones sin huérfanos", "Claves de hechos sin su dimensión",
     huerfanos, 0, resultado(huerfanos == 0)),
    (10, "C10", "Control", "Ventana sin huecos", "Horas de solapamiento con el watermark previo",
     solapamiento_h, 0, c10),
]
controles_df = spark.createDataFrame(
    [(k, cid, fase, regla, desc, float(obs), float(umb), res) for k, cid, fase, regla, desc, obs, umb, res in controles],
    "control_key int, control_id string, fase string, regla string, descripcion string, "
    "observado double, umbral double, resultado string")
dim_control = controles_df.select("control_key", "control_id", "fase", "regla", "descripcion")
fact_controles = controles_df.select("control_key", F.lit(run_id).alias("run_id"),
                                     "observado", "umbral", "resultado")
for k, cid, fase, regla, desc, obs, umb, res in controles:
    print(f"{cid} {fase:<8} {regla:<26} observado={obs:<10} umbral={umb:<10} {res}")

fallos = [c[1] for c in controles if c[7] == "FALLO"]
if fallos:
    DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
        condition=F.col("run_id") == run_id,
        set={"estado": F.lit("FALLIDA"), "fase": F.lit("GOLD"), "fin_utc": F.current_timestamp(),
             "detalle": F.lit("Controles en FALLO: " + ", ".join(fallos))})
    raise ValueError("Gold no se publica. Controles en FALLO: " + ", ".join(fallos))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Publicar Gold
# 
# **Entrada:** las tablas validadas. **Decisión:** Gold es una capa **derivada**: se reconstruye completa desde Silver en cada ejecución (`overwrite`). Silver tiene decenas de miles de filas, así que reconstruir es barato y siempre da el mismo resultado; la parte incremental, la que ahorra tiempo y llamadas a la API, está en Bronze y Silver. Después de escribir se vuelve a contar cada tabla. **Salida:** las tablas en el esquema `gold`.

# CELL ********************

tablas["dim_control"] = dim_control
tablas["fact_controles_actuales"] = fact_controles
publicado = datetime.now(timezone.utc).replace(microsecond=0)

for nombre, df in tablas.items():
    esperadas = df.count()
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"gold.{nombre}"))
    escritas = spark.table(f"gold.{nombre}").count()
    if escritas != esperadas:
        raise ValueError(f"gold.{nombre}: se escribieron {escritas} filas de {esperadas}.")
    print(f"gold.{nombre:<32} {escritas:>8} filas")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Confirmar el watermark y cerrar la ejecución
# 
# **Entrada:** Gold publicado y controles sin `FALLO`. **Decisión:** este es el **único lugar** donde avanza el watermark, y solo después de que Bronze, Silver, Gold y los controles terminaron bien. El nuevo valor es el final de la ventana consultada; nunca retrocede, y una repetición no lo mueve. Luego la fila de auditoría pasa a `CORRECTA` y se publican `fact_ejecuciones` y `resumen_carga`, que alimentan el estado de la carga en el tablero. **Salida:** watermark confirmado, `success.json` y `latest.json`.

# CELL ********************

nuevo_watermark = watermark_previo
if modo == "LIVE":
    candidato = manifiesto["ventana_hasta_utc"]
    nuevo_watermark = max(filter(None, [watermark_previo, candidato]))
    fila_wm = spark.createDataFrame(
        [("crossref", nuevo_watermark, manifiesto["inicio_observacion_utc"], run_id, datetime.now(timezone.utc))],
        "proceso string, watermark_utc string, inicio_observacion_utc string, "
        "ultimo_run_id string, actualizado_utc timestamp")
    (DeltaTable.forName(spark, "control.crossref_watermark").alias("t")
     .merge(fila_wm.alias("s"), "t.proceso = s.proceso")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

avisos = [c[1] for c in controles if c[7] == "AVISO"]
detalle = f"{publicaciones_gold} publicaciones nuevas · {semanas} semanas"
if avisos:
    detalle += " · avisos: " + ", ".join(avisos)
DeltaTable.forName(spark, "control.crossref_ejecuciones").update(
    condition=F.col("run_id") == run_id,
    set={"estado": F.lit("CORRECTA"), "fase": F.lit("GOLD"),
         "fin_utc": F.current_timestamp(), "detalle": F.lit(detalle)})

fact_ejecuciones = (spark.table("control.crossref_ejecuciones")
    .withColumn("duracion_min", F.round(
        (F.unix_timestamp("fin_utc") - F.unix_timestamp("inicio_utc")) / 60, 1))
    .withColumn("es_ultima", F.row_number().over(Window.orderBy(F.desc("inicio_utc"))) == 1))
fact_ejecuciones.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("gold.fact_ejecuciones")

obras_antiguas = silver.where(F.col("creado_utc") < F.lit(inicio_analisis)).count()
resumen = {
    "run_id": run_id, "modo": modo, "estado": "CORRECTA",
    "watermark_utc": nuevo_watermark, "datos_hasta_utc": manifiesto["ventana_hasta_utc"],
    "inicio_observacion_utc": manifiesto["inicio_observacion_utc"],
    "inicio_analisis": str(primera_semana), "semanas": semanas,
    "doi_en_silver": silver.count(), "publicaciones_nuevas": publicaciones_gold,
    "obras_antiguas_actualizadas": obras_antiguas,
    "controles_ok": sum(1 for c in controles if c[7] == "OK"), "controles_total": len(controles),
    "avisos": avisos, "publicado_utc": publicado.strftime(FORMATO) + "Z",
}
(spark.createDataFrame([(
    run_id, modo, nuevo_watermark, manifiesto["ventana_hasta_utc"], manifiesto["inicio_observacion_utc"],
    primera_semana, semanas, resumen["doi_en_silver"], publicaciones_gold, obras_antiguas,
    resumen["controles_ok"], len(controles), publicado)],
    "run_id string, modo string, watermark_utc string, datos_hasta_utc string, "
    "inicio_observacion_utc string, inicio_analisis date, semanas int, doi_en_silver long, "
    "publicaciones_nuevas long, obras_antiguas_actualizadas long, controles_ok int, "
    "controles_total int, publicado_utc timestamp")
 .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.resumen_carga"))

texto_resumen = json.dumps(resumen, ensure_ascii=False, indent=2)
notebookutils.fs.put(f"{manifiesto['ruta_base']}/success.json", texto_resumen, True)
notebookutils.fs.mkdirs("Files/bronze/_publicacion")
notebookutils.fs.put("Files/bronze/_publicacion/latest.json", texto_resumen, True)
print(texto_resumen)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Sincronizar el punto de conexión SQL y refrescar el modelo
# 
# **Entrada:** Gold publicado y `nombre_modelo`. **Decisión:** el modelo, en modo Importar, lee Gold por el **punto de conexión SQL** del Lakehouse. Ese punto sincroniza las tablas Delta con retraso: sin forzarlo, el refresco puede terminar bien y aun así cargar los datos de ayer (pasó en el proyecto 01). Por eso se pide la sincronización de metadatos, se espera a que cada tabla Gold conste sincronizada después de `publicado` y recién entonces se refresca el modelo, esperando a que el servicio confirme `Completed`. Si `nombre_modelo` está vacío o el modelo aún no existe, se omite con un aviso. **Salida:** `Files/bronze/_publicacion/model_refresh.json` y el resumen que recibe el pipeline.

# CELL ********************

contexto = notebookutils.runtime.context
workspace_id = contexto["currentWorkspaceId"]
cabeceras = {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi")}
url_modelos = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets"
estado_refresco = {"estado": "OMITIDO", "motivo": "nombre_modelo vacío"}

modelo_id = None
if nombre_modelo:
    r = requests.get(url_modelos, headers=cabeceras, timeout=60)
    r.raise_for_status()
    coincidencias = [m for m in r.json()["value"] if m["name"] == nombre_modelo]
    if len(coincidencias) > 1:
        raise ValueError(f"Hay {len(coincidencias)} modelos llamados {nombre_modelo}: deja uno solo.")
    if not coincidencias:
        estado_refresco = {"estado": "OMITIDO", "motivo": f"No existe todavía el modelo {nombre_modelo}"}
        print("AVISO:", estado_refresco["motivo"])
    else:
        modelo_id = coincidencias[0]["id"]

if modelo_id:
    # 1) Sincronizar el punto de conexión SQL con las tablas Gold recién escritas.
    url_fabric = f"https://api.fabric.microsoft.com/v1/workspaces/{workspace_id}"
    lh = requests.get(f"{url_fabric}/lakehouses/{contexto['defaultLakehouseId']}", headers=cabeceras, timeout=60)
    lh.raise_for_status()
    sql_id = lh.json()["properties"]["sqlEndpointProperties"]["id"]
    url_sync = f"{url_fabric}/sqlEndpoints/{sql_id}/refreshMetadata"
    tablas_gold = [f"gold.{n}" for n in list(tablas) + ["fact_ejecuciones", "resumen_carga"]]
    marca = publicado.strftime(FORMATO)
    for intento in range(5):
        sync = requests.post(url_sync, headers=cabeceras, json={}, timeout=120)
        sync.raise_for_status()
        if sync.status_code == 202:
            url_operacion = sync.headers["Location"]
            for _ in range(60):
                time.sleep(int(sync.headers.get("Retry-After", 5)))
                operacion = requests.get(url_operacion, headers=cabeceras, timeout=60)
                operacion.raise_for_status()
                if operacion.json()["status"] in ("Succeeded", "Failed"):
                    break
            if operacion.json()["status"] != "Succeeded":
                raise RuntimeError("Sincronización del punto de conexión SQL: " + operacion.text)
            sync = requests.get(url_operacion + "/result", headers=cabeceras, timeout=60)
            sync.raise_for_status()
        sincronizadas = {t["tableName"]: t for t in sync.json()["value"]}
        fallidas = [n for n in tablas_gold if sincronizadas.get(n, {}).get("status") == "Failure"]
        if fallidas:
            raise RuntimeError("Tablas sin sincronizar en el punto de conexión SQL: " + ", ".join(fallidas))
        atrasadas = [n for n in tablas_gold
                     if (sincronizadas.get(n, {}).get("lastSuccessfulSyncDateTime") or "")[:19] < marca]
        if not atrasadas:
            break
        time.sleep(15)
    else:
        raise TimeoutError("El punto de conexión SQL aún no refleja Gold: " + ", ".join(atrasadas))
    print("Punto de conexión SQL sincronizado.")

    # 2) Refrescar el modelo semántico y esperar a que el servicio confirme el final.
    url_refresco = f"{url_modelos}/{modelo_id}/refreshes"
    pedido = requests.post(url_refresco, headers=cabeceras, timeout=60,
                           json={"type": "full", "commitMode": "transactional", "retryCount": 0})
    pedido.raise_for_status()
    ubicacion = pedido.headers.get("Location")
    if not ubicacion:
        raise ValueError("El servicio no devolvió la ubicación del refresco; revisa antes de repetir.")
    for _ in range(120):
        estado = requests.get(ubicacion, headers=cabeceras, timeout=60)
        estado.raise_for_status()
        datos = estado.json()
        if datos.get("status") == "Completed":
            break
        if datos.get("status") in ("Failed", "Cancelled", "Disabled"):
            raise RuntimeError("El refresco del modelo falló: " + json.dumps(datos))
        time.sleep(5)
    else:
        raise TimeoutError("El refresco del modelo sigue pendiente; no se declara completado.")
    estado_refresco = {"estado": "Completed", "modelo_id": modelo_id}
    print(f"Modelo {nombre_modelo} refrescado.")

notebookutils.fs.put("Files/bronze/_publicacion/model_refresh.json",
                     json.dumps({"run_id": run_id, **estado_refresco}, ensure_ascii=False), True)
salida = {"fase": "Gold", "run_id": run_id, "publicaciones_nuevas": publicaciones_gold,
          "controles": f"{resumen['controles_ok']}/{len(controles)} OK", "avisos": avisos,
          "watermark_utc": nuevo_watermark, "modelo": estado_refresco["estado"]}
notebookutils.notebook.exit(json.dumps(salida, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
