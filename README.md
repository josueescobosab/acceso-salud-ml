# acceso-salud-ml

Acceso a la salud en México: quién se atiende en los hospitales de la Secretaría de Salud, cuánto gastan los hogares de su bolsillo según su ingreso y qué tanto se puede predecir la duración de una hospitalización.

Pipeline en **PySpark sobre Databricks** con arquitectura medallion (bronze, silver, gold), tablas Delta y un modelo de **Spark MLlib** registrado en **MLflow**.

**Sitio del proyecto:** [josueescobosab.github.io/acceso-salud-ml](https://josueescobosab.github.io/acceso-salud-ml/)

## Preguntas

1. ¿Qué proporción de los pacientes hospitalizados no tiene seguridad social y por qué se hospitalizan?
2. ¿Cuánto gastan los hogares en salud según su nivel de ingreso y cuántos tienen gasto catastrófico?
3. ¿Cómo cambia esto entre estados?
4. ¿Qué tan bien se pueden predecir los días de estancia con la información disponible al ingreso?

## Stack

Databricks Free Edition (serverless) · PySpark · Delta Lake · Unity Catalog · Spark MLlib · MLflow · Lakeflow Jobs · Git folders

## Arquitectura

```mermaid
flowchart LR
    A[DGIS: egresos 2024<br>y catálogos] --> B[Volume raw]
    E[INEGI: ENIGH 2024] --> B
    B --> C[Bronze<br>datos crudos]
    C --> D[Silver<br>tipos, nulos y catálogos]
    D --> F[Gold<br>tablas de análisis]
    F --> G[Modelo MLlib<br>+ MLflow]
```

| Notebook | Capa | Qué hace |
|---|---|---|
| `00_configuracion` | — | Crea el esquema y el volumen, verifica que estén los archivos crudos y registra las versiones del entorno |
| `01_exploracion` | — | Revisa estructura, nulos y valores extremos de los egresos |
| `02_bronze` | Bronze | Carga egresos y catálogos como tablas Delta, limpia nombres de columnas y valida la codificación |
| `03_silver` | Silver | Tipos de datos, códigos de "no especificado" a nulos, unión con catálogos y reglas de calidad |
| `04_gold` | Gold | Egresos por estado y derechohabiencia, diagnósticos de la población sin seguridad social y tabla de variables para el modelo |
| `05_enigh_gasto_salud` | Gold | Gasto en salud por decil de ingreso, gasto catastrófico y cruce por estado |
| `06_modelo` | ML | Random Forest para días de estancia, comparación contra línea base y registro en MLflow |
| `07_graficas` | — | Genera las gráficas de `docs/` a partir de las tablas gold |

## Orquestación

Un Job de Databricks corre el pipeline completo en unos 6 minutos. Cada tarea es un notebook y empieza cuando terminan las que necesita:

```mermaid
flowchart LR
    A[00 configuración] --> B[02 bronze] --> C[03 silver]
    C --> D[04 gold] --> F[06 modelo]
    C --> E[05 ENIGH]
    E --> G[07 gráficas]
    F --> G
```

`05` corre en paralelo con `04` y `06` porque solo necesita la capa silver. `01_exploracion` no forma parte del Job: es el análisis exploratorio inicial.

El pipeline es determinista: las semillas están fijas y los ordenamientos con empates se desempatan por nombre, así que dos ejecuciones dan las mismas tablas, el mismo MAE y las mismas gráficas.

## Datos

- **Egresos hospitalarios 2024** de la Secretaría de Salud (DGIS, datos abiertos): 2,649,236 hospitalizaciones, más sus catálogos y descriptores.
- **ENIGH 2024** (INEGI), tabla `concentradohogar`: 91,414 hogares que representan 38.8 millones.

Los datos no se incluyen en el repositorio.

## Hallazgos

### 1. Casi todos los pacientes no tienen seguridad social

En los egresos de la Secretaría de Salud, 40.1% de los pacientes aparecen como "Ninguna" derechohabiencia y 27.2% como "IMSS Bienestar"; 27.1% no tiene el dato.

Los estados adheridos a IMSS Bienestar registran a la población sin seguridad social como "IMSS Bienestar" y los demás como "Ninguna". Si se usa solo "Ninguna", Tabasco parece tener 10.9% de pacientes sin seguridad social y Guanajuato 94.6%. Al sumar ambos códigos, casi todos los estados quedan entre 93% y 99%. Es la misma población con distinta etiqueta.

### 2. Partos y enfermedad renal dominan las hospitalizaciones

Entre los 1,053,573 egresos de pacientes sin seguridad social, las causas más frecuentes son partos y cesáreas. La enfermedad renal crónica y la diálisis aparecen cuatro veces entre los 12 diagnósticos más frecuentes. También destacan cáncer de mama, neumonía, apendicitis, leucemia linfoblástica aguda y dengue.

### 3. El gasto en salud pesa más en los hogares más pobres

| Decil de ingreso | Gasto trimestral en salud | % del ingreso | Gasto catastrófico (Secretaría de Salud) |
|---|---|---|---|
| 1 (más pobre) | $650 | 3.9% | 6.4% |
| 10 (más rico) | $4,888 | 2.1% | 3.3% |

![Gasto en salud como porcentaje del ingreso por decil](docs/gasto_salud_por_decil.png)

- Los hogares más ricos gastan 7.5 veces más en salud, pero como proporción de su ingreso, los más pobres gastan casi el doble.
- **Gasto catastrófico** con dos definiciones:
  - **Secretaría de Salud:** gasto en salud ≥ 30% de la capacidad de pago (gasto total menos alimentos). Afecta a 6.4% de los hogares del decil 1 y a 3.3% del decil 10.
  - **ODS 3.8.2:** gasto en salud > 10% del gasto total. Tiene forma de U: 9.7% en el decil 1, alrededor de 6–7% en los deciles medios y 10.2% en el decil 10. Esta definición no descuenta lo que se gasta en comida, por eso capta a hogares ricos que gastan mucho en salud por decisión propia.

![Gasto catastrófico por decil con las dos definiciones](docs/gasto_catastrofico_por_decil.png)

### 4. Oaxaca y Guerrero concentran el gasto catastrófico

Con la definición de la Secretaría de Salud, los estados con más hogares en gasto catastrófico son Oaxaca (8.5%), Guerrero (5.8%), Hidalgo (5.5%), Zacatecas y Michoacán (5.4%).

![Gasto catastrófico por estado](docs/gasto_catastrofico_por_estado.png)

### 5. Modelo de días de estancia

Random Forest de Spark MLlib entrenado con 2,194,284 hospitalizaciones (80% entrenamiento, 20% prueba). Excluye corta estancia y pacientes psiquiátricos.

| Modelo | MAE en prueba |
|---|---|
| Línea base: siempre predecir la mediana (2 días) | 2.85 días |
| Random Forest con días | 2.89 días |
| **Random Forest con log(1 + días)** | **2.57 días (9.8% mejor)** |

![Comparación del MAE de los tres modelos](docs/comparacion_modelos.png)

- El primer modelo perdió contra la línea base: minimiza el error al cuadrado, así que predice cerca del promedio, y la distribución de días está muy sesgada (mediana 2, máximo 1,711). Entrenar con el logaritmo lo corrige.
- Las variables clínicas explican 83% del modelo: diagnóstico (45%), servicio de ingreso (25%) y capítulo CIE-10 (13%). La derechohabiencia casi no aporta (0.2%) porque varía muy poco en esta población.
- La mejora es moderada: la duración depende de complicaciones y gravedad, que no están en los datos.

![Importancia de variables del Random Forest](docs/importancia_variables.png)

## Decisiones de calidad de datos

- **Codificación:** los egresos vienen en UTF-8 y tres catálogos en ISO-8859-1. Se valida que ninguna columna de texto tenga caracteres dañados.
- **Días de estancia:** la DGIS cuenta como 1 día una estancia que entra y sale el mismo día. Se conservan los días reportados, salvo en 269 pacientes psiquiátricos de larga estancia (ingresados entre 1959 y 1985) cuyo valor está topado en 15,000; ahí se calculan con las fechas.
- **Códigos de "no especificado":** valores como 9, 99, 999 o 88 se convierten en nulos según los descriptores oficiales.
- **Uniones con catálogos:** se eliminan duplicados antes de cada unión y se verifica que el número de filas no cambie.

## Limitaciones

- Solo incluye hospitales de la Secretaría de Salud, no del IMSS, ISSSTE ni privados.
- El diagnóstico principal se registra al egreso, no al ingreso.
- El gasto de la ENIGH es gasto monetario trimestral; no incluye lo que cubren seguros o programas.
- El cruce por estado combina residencia del paciente (egresos) con residencia del hogar (ENIGH); describe patrones, no causalidad.

## Cómo reproducirlo

### 1. Descargar los datos

Guarda cada archivo en `data/raw/` con el nombre de la segunda columna:

| Archivo original | Guardar como |
|---|---|
| [ssa_egresos_2024.zip](http://www.dgis.salud.gob.mx/descargas/datosabiertos/egresos/ssa_egresos_2024.zip?v=2025.05.22) (versión 2025.05.22) | `ssa_egresos_2024.zip` |
| [ssa_Catalogos_Egresos_2023_2025.zip](http://www.dgis.salud.gob.mx/descargas/datosabiertos/egresos/ssa_Catalogos_Egresos_2023_2025.zip?v=2026.06.05) (versión 2026.06.05) | `ssa_catalogos_egresos_2023_2025.zip` |
| [ssa_Descriptores_Bases_de_Datos_EGRESOS_2023_2025.xlsx](http://www.dgis.salud.gob.mx/descargas/datosabiertos/egresos/ssa_Descriptores_Bases_de_Datos_EGRESOS_2023_2025.xlsx?v=2026.06.05) (versión 2026.06.05) | `ssa_descriptores_egresos_2023_2025.xlsx` |
| Tabla `concentradohogar` de la [ENIGH 2024](https://www.inegi.org.mx/programas/enigh/nc/2024/) (datos abiertos, CSV) | `enigh_2024/concentradohogar.csv` |

### 2. Verificar que son los mismos archivos

El archivo [`datos.sha256`](datos.sha256) guarda la huella SHA-256 de cada archivo. Si cambia un solo byte, la huella no coincide:

```bash
cd data/raw
sha256sum -c ../../datos.sha256
```

Los cuatro archivos deben decir `OK`. Si alguno falla, la fuente publicó otra versión y los resultados pueden ser distintos.

### 3. Correr el pipeline en Databricks

1. Sube a un volumen `raw` los 6 archivos que usa el pipeline: `egresos_2024/Egresos.txt` (del zip de egresos), `catalogos/CATDEREC.csv`, `catalogos/CATENTIDADRES.csv`, `catalogos/CATCLUES.csv`, `catalogos/CAT_CIE_10_2021.csv` (del zip de catálogos) y `enigh_2024/concentradohogar.csv`.
2. Conecta este repositorio como Git folder, en la rama `main`.
3. Corre `00_configuracion`: crea el esquema `workspace.salud` y el volumen si no existen, y se detiene con un mensaje claro si falta algún archivo.
4. Crea un Job con los notebooks `00`, `02` a `07` y las dependencias del diagrama de [Orquestación](#orquestación), y córrelo.

Probado con Spark 4.2.0 y Python 3.12.3 en el modo serverless de Databricks Free Edition.

## Autor

**Josué Escobosa Burgara** · [LinkedIn](https://www.linkedin.com/in/josue-escobosa-50967a283) · [GitHub](https://github.com/josueescobosab)
