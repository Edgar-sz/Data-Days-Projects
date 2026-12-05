# fabric/

Elementos del espacio de trabajo `Crossref_03` de Microsoft Fabric, sincronizados con este repositorio mediante la **integración Git de Fabric**.

| Carpeta | Contenido |
|---|---|
| `00_Data/` | Lakehouse `LH_Crossref` con esquemas (definición; los datos no se versionan) |
| `01_Pipeline/` | Notebooks `NB01_Crossref_Bronze`, `NB02_Crossref_Silver` y `NB03_Crossref_Gold`, y el pipeline `PL_Crossref` con su programación diaria |
| `02_Model/` | Modelo semántico `PBI_Crossref` (formato TMDL) |
| `03_Report/` | Informe `PBI_Crossref` (formato PBIR), con su tema y sus páginas de información sobre herramientas |

## Qué debes saber
- **Esta carpeta la escribe Fabric.** Los cambios se hacen en Fabric y se confirman desde *Control de código fuente*; no la edites a mano.
- **Los notebooks están en formato `notebook-content.py`**, el formato de Fabric para Git. No se pueden importar tal cual como notebook con celdas. Para importarlos, usa los archivos `.ipynb` de [`../notebooks/`](../notebooks/).
- **No hay claves ni secretos.** La API de Crossref es pública; el parámetro `correo_contacto` de NB01 es opcional y está vacío.
- **El estado de la carga incremental no está aquí.** El watermark y la auditoría de ejecuciones viven en las tablas `control.*` del Lakehouse, que se crean solas en la primera ejecución.
- **No incluye datos ni salidas de celdas.** Solo definiciones.
- Los identificadores del espacio de trabajo, las conexiones y la dirección del punto de conexión SQL son los del autor. Para replicar el proyecto, sigue los pasos del [README del proyecto](../README.md).
