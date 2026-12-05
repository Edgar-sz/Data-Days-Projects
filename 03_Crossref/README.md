# 03 · Radar de Revistas Científicas

Tablero de una página que responde **¿cuánta ciencia publican las grandes revistas cada semana?** Sigue a cinco revistas científicas (Nature, Science, Nature Communications, Scientific Reports y PLOS One) con los metadatos públicos de Crossref. Los datos llegan cada día a un Lakehouse de Microsoft Fabric mediante una **carga incremental con watermark**: solo se piden los registros nuevos o modificados desde la última carga confirmada, con una ventana solapada y un `MERGE` por DOI que hace cada ejecución repetible sin duplicar nada. Diez controles de calidad deciden si la carga se publica, y el tablero los explica en lenguaje simple.

> **Réplica adaptada** del caso *Observatorio Crossref* de [Vicente Antonio Juan Magallanes](https://github.com/vicente2121/DATADAYS_DP600/tree/main/charla03/caso_03_observatorio_crossref).

![Tablero Radar de Revistas Científicas con las cinco revistas: artículos de la semana pasada, actividad semanal, reparto por revista, acceso abierto, tiempo de aprobación, financiadores y tres datos curiosos](docs/tablero.png)

*El tablero con las cinco revistas: la semana pasada se publicaron 1,547 artículos nuevos, un 7 % menos que lo habitual. Al elegir una revista, los gráficos de comparación mantienen las cinco y la resaltan, y el resto del tablero se filtra.*

![Panel «¿Por qué confiar en estos datos?» abierto sobre el tablero con Nature Communications elegida](docs/panel_calidad.png)

*El panel de calidad, que se abre desde el botón «Datos verificados»: los 10 controles de la última carga explicados en lenguaje simple, la duración, los registros revisados y los artículos antiguos descartados.*

## Qué muestra el tablero
| Bloque | Contenido |
|---|---|
| Botones de revista | Nature, Science, Nature Communications, Scientific Reports y PLOS One. Sin selección, el tablero muestra las cinco |
| La semana pasada | Artículos nuevos de la última semana cerrada, cambio frente al promedio de las cuatro anteriores, semana en curso y total del periodo |
| Semana a semana | Columnas con los artículos nuevos de cada semana; la semana pasada en azul y la que está en curso en gris claro. Se desplaza a medida que se suman semanas |
| ¿Quién publica más? | Parte de los artículos de cada revista y su cambio de la semana pasada (▲▼), hecho con Deneb (Vega-Lite) |
| ¿Se pueden leer gratis? | Porcentaje de artículos en acceso abierto por revista |
| ¿Cuánto tarda en aprobarse un artículo? | Mediana de meses entre la recepción y la aceptación |
| ¿Quién paga la investigación? | Los cinco organismos que financiaron más artículos, con su país |
| Datos curiosos | El artículo con más autores de la semana, los artículos retirados o bajo advertencia y el peso de la editorial principal |
| Datos verificados | Botón con el estado de los controles y la fecha de actualización; abre el panel «¿Por qué confiar en estos datos?» |

Cada bloque tiene un titular que cambia con la revista elegida y una información sobre herramientas propia.

## Arquitectura
```mermaid
flowchart LR
    A[API REST de Crossref<br/>5 revistas por ISSN] --> B[(Bronze<br/>cada página JSON<br/>tal como llegó)]
    B --> C[(Silver<br/>un registro por DOI<br/>MERGE)]
    C --> D[(Gold<br/>modelo en estrella<br/>y 10 controles)]
    D --> E[Modelo semántico<br/>Power BI]
    E --> F[Tablero]
    W[(control<br/>watermark y<br/>ejecuciones)] -.ventana.-> A
    D -.confirma.-> W
    P{{Pipeline PL_Crossref<br/>NB01 → NB02 → NB03}} -.orquesta.-> B
```

| Capa | Notebook | Qué hace |
|---|---|---|
| Bronze | `NB01_Crossref_Bronze` | Calcula la ventana a partir del watermark, recorre cada revista con paginación por cursor y guarda cada página JSON en `Files` y en Delta, sin interpretarla. Abre la fila de auditoría de la ejecución |
| Silver | `NB02_Crossref_Silver` | Interpreta los registros, aplica las reglas de calidad, guarda los rechazados con su motivo y actualiza `silver.crossref_publicaciones` con un `MERGE` por DOI |
| Gold | `NB03_Crossref_Gold` | Reconstruye el modelo en estrella, calcula los 10 controles y, solo si ninguno falla, confirma el nuevo watermark y refresca el modelo semántico |

El pipeline `PL_Crossref` corre todos los días a las 08:00 (hora de Lima). Encadena los tres notebooks con una sincronización del punto de conexión SQL entre cada uno, envía un correo si una etapa falla y otro con el resumen de la carga al terminar.

## Carga incremental
Este es el centro del ejercicio: no volver a descargar todo cada día, sin perder ni duplicar registros.

### La ventana de cada ejecución
| Situación | Desde | Hasta |
|---|---|---|
| Primera carga (aún no hay watermark) | Hace 70 días (`dias_historia_inicial`) | El momento en que empieza la ejecución |
| Carga diaria | Watermark confirmado − 24 h (`solapamiento_horas`) | El momento en que empieza la ejecución |

- **El watermark no es una fecha de publicación.** Es el final de la última ventana que se procesó con éxito. La API filtra con `from-update-date` y `until-update-date`, que miran la fecha de **depósito**: la última vez que la editorial envió o corrigió el registro. Así entran tanto los artículos nuevos como las correcciones de artículos anteriores.
- **El solapamiento de 24 h** cubre los registros que Crossref indexa con retraso. Los que se leen dos veces no se duplican porque Silver hace `MERGE` por DOI.
- **La ventana es cerrada.** El límite superior se fija al empezar; lo que llegue durante la extracción entra en la siguiente ejecución.

### Por qué es seguro repetir
- **Bronze solo agrega.** Cada página se guarda como un archivo nuevo en `Files/bronze/crossref/fecha=…/run_id=…/issn=…/` y nunca sobrescribe uno existente. El parámetro `replay_run_id` vuelve a procesar una ejecución guardada sin llamar a la API.
- **Silver hace `MERGE` por DOI.** Inserta los DOI nuevos y actualiza uno existente **solo si su depósito es más reciente**. Volver a leer la misma ventana no cambia nada.
- **El watermark solo avanza al final.** Lo escribe NB03, y únicamente después de que Bronze, Silver, Gold y los 10 controles terminaron bien. Nunca retrocede. Si algo falla, la siguiente ejecución vuelve a pedir la misma ventana.
- **Cada ejecución queda auditada** en `control.crossref_ejecuciones` (`EN_CURSO` → `CORRECTA`, `FALLIDA` o `INTERRUMPIDA`), con la ventana, las páginas, los registros leídos, insertados, actualizados y rechazados.

### Las dos primeras ejecuciones
| Ejecución | Ventana (UTC) | Páginas | Leídos | DOI nuevos | DOI actualizados | Duración |
|---|---|---|---|---|---|---|
| Carga inicial | 26/09 → 05/12 (70 días) | 31 | 27,846 | 27,846 | 0 | 5.3 min |
| Incremental, 22 minutos después | 04/12 17:18 → 05/12 17:40 | 5 | 275 | 0 | 0 | 4.1 min |

La segunda ejecución solo leyó el solapamiento de 24 h: 275 registros que ya estaban, con 0 inserciones y 0 actualizaciones. Es justo lo que se espera de un proceso idempotente.

### Qué cuenta como «artículo nuevo»
Crossref devuelve todo lo que se depositó en la ventana, incluidos artículos antiguos que la editorial volvió a enviar para corregir un dato. Gold cuenta como nuevo solo lo **registrado por primera vez desde el primer lunes completo de la observación** (28/09/2026). En la carga inicial, 16,034 registros eran nuevos y 11,812 eran obras antiguas actualizadas: se conservan en Silver, pero no entran en el tablero.

## Modelo semántico
Esquema en estrella en modo **Importar**, con origen en el punto de conexión SQL del Lakehouse.

| Tipo | Tablas |
|---|---|
| Dimensiones | `dim_revista`, `dim_semana` (semana ISO, hace de calendario), `dim_editorial`, `dim_licencia`, `dim_financiador`, `dim_control` |
| Hechos | `fact_publicacion`, `fact_actividad_semanal`, `fact_controles_actuales`, `fact_ejecuciones` |
| Puente | `puente_publicacion_financiador` (un artículo puede tener varios financiadores) |
| Auxiliares | `resumen_carga` (estado de la última carga) y `Revista (comparación)` (permite resaltar una revista sin ocultar las demás) |
| Medidas | 107 medidas DAX en la tabla `Medidas`, ordenadas en 14 carpetas (actividad, revistas, acceso abierto, revisión, financiadores, integridad, calidad, textos, HTML, tooltips y comparación), todas con descripción |

## Controles de calidad
| Código | Capa | Control |
|---|---|---|
| C01 | Bronze | Cada revista activa respondió |
| C02 | Bronze | Paginación completa: el total leído coincide con el total que informa la API |
| C03 | Bronze | Registros guardados en Delta = registros leídos de la API |
| C04 | Silver | Conciliación: recibidos = aceptados + rechazados |
| C05 | Silver | Rechazos por debajo del umbral (1 %); por encima, Silver se bloquea |
| C06 | Silver | Un único registro por DOI |
| C07 | Gold | Semanas completas: filas de actividad = revistas × semanas |
| C08 | Gold | Conciliación: publicaciones nuevas en Gold = en Silver = suma semanal |
| C09 | Gold | Relaciones sin huérfanos: ninguna clave de un hecho sin su dimensión |
| C10 | Control | Ventana sin huecos: la ventana empezó antes del watermark previo |

Un control en `FALLO` detiene la carga **sin publicar Gold y sin mover el watermark**; uno en `AVISO` se publica y se ve en el tablero.

## Qué cambia respecto al caso original
| Caso del docente | Esta versión |
|---|---|
| Un notebook con las tres capas | Un notebook por capa, orquestados por un pipeline con programación diaria |
| El watermark avanza si el notebook termina sin errores | El watermark avanza solo si, además, ningún control de calidad falla; nunca retrocede y una repetición no lo mueve |
| Recuento de Bronze como única validación | 10 controles de calidad repartidos en Bronze, Silver y Gold, con umbral de rechazos |
| Sin avisos | Correos de fallo por etapa y de éxito con el resumen de la carga incremental |
| Todas las obras de la ventana en el análisis | Solo los artículos nuevos; las obras antiguas actualizadas quedan fuera del tablero |
| Editoriales sin relación con las revistas | Modelo en estrella completo, con financiadores, licencias y tipos de contenido |

## Estructura de la carpeta
```
03_Crossref/
├── README.md
├── fabric/             Elementos de Fabric sincronizados con Git (no editar a mano)
│   ├── 00_Data/        Lakehouse LH_Crossref
│   ├── 01_Pipeline/    Notebooks y pipeline
│   ├── 02_Model/       Modelo semántico (formato TMDL)
│   └── 03_Report/      Informe (formato PBIR)
├── notebooks/          Los 3 notebooks en formato .ipynb, listos para importar
├── docs/               Capturas del tablero y del panel de calidad
└── powerbi/
    ├── PBI_Crossref.pbix
    ├── paleta_colores.json
    └── iconos/         Iconos del tablero (PNG y SVG)
```

## Cómo replicarlo en tu entorno
1. **Espacio de trabajo.** Crea uno en Microsoft Fabric con capacidad (sirve la prueba gratuita). No necesitas clave de API: Crossref es público.
2. **Lakehouse.** Crea un Lakehouse llamado `LH_Crossref` con **esquemas habilitados**. Si usas otro nombre, cambia la constante `LAKEHOUSE` en los tres notebooks.
3. **Notebooks.** Importa los tres archivos de `notebooks/`. Abre cada uno y asocia tu Lakehouse como predeterminado: el enlace al Lakehouse del autor no se incluye. Opcional: escribe tu correo en el parámetro `correo_contacto` de NB01 para usar el grupo de servidores *polite* de Crossref.
4. **Pipeline.** Crea el pipeline `PL_Crossref` con la definición de `fabric/01_Pipeline/PL_Crossref.DataPipeline`. Cambia los notebooks, el punto de conexión SQL, la conexión de Outlook y el correo de destino por los tuyos.
5. **Primera ejecución.** Ejecútalo. Como aún no hay watermark, NB01 crea las tablas `control.*`, registra las cinco revistas y descarga los últimos 70 días (unos 28 mil registros, unos 5 minutos). Desde la segunda ejecución la carga es incremental. Programa el pipeline una vez al día.
6. **Informe.** Abre `powerbi/PBI_Crossref.pbix` en Power BI Desktop. En *Transformar datos → Configuración del origen de datos → Cambiar origen*, escribe el punto de conexión SQL de tu Lakehouse y el nombre `LH_Crossref`. Actualiza y publícalo en tu espacio de trabajo con el nombre `PBI_Crossref`, el que busca NB03 para refrescarlo.
7. **Visuales personalizados.** El tablero usa **Deneb** para el gráfico «¿Quién publica más?» y **HTML Content (lite)** para los titulares, la tarjeta de la semana, los datos curiosos, el botón y el panel de calidad y los tooltips. Instálalos desde AppSource (*Obtener más visuales*).

Para seguir otras revistas, inserta una fila en `control.crossref_revistas` con su ISSN; la siguiente ejecución la incluye sin cambiar código.

Como alternativa, puedes conectar tu espacio de trabajo a una copia (fork) de este repositorio con la integración Git de Fabric y la carpeta `03_Crossref/fabric`. Al hacerlo, tendrás que volver a asociar el Lakehouse en los notebooks y las conexiones del pipeline.

## Diseño
Fondo claro, escala de grises y un único acento azul petróleo para el dato que cuenta la historia de cada bloque. La paleta está documentada, por elemento, en [`powerbi/paleta_colores.json`](powerbi/paleta_colores.json). Los iconos están en [`powerbi/iconos/`](powerbi/iconos/).

## Datos y recursos
- Datos obtenidos de la [API REST pública de Crossref](https://www.crossref.org/documentation/retrieve-metadata/rest-api/). Los metadatos bibliográficos de Crossref son de libre reutilización.
- Los iconos son propios del proyecto.
- Proyecto personal con fines educativos. No está afiliado a Crossref ni a las revistas o editoriales mencionadas.
