# Lakehouse de ventas multicanal — Spark (Scala) + AWS

Pipeline *batch* con arquitectura **medallion** (bronce → plata → oro) sobre ventas de tres canales
de venta en línea: **Éxito**, **Mercado Libre** y **Addi**. Cada fuente llega en un formato distinto
y con errores reales a propósito; el pipeline los limpia, los une en una sola tabla y calcula
métricas de negocio.

Los datos son **inventados**, pero imitan los problemas que aparecen al integrar marketplaces reales.

![Arquitectura del lakehouse](docs/arquitectura.png)

## Arquitectura

```
datos/bronce/                      los archivos tal como llegan
  exito.csv      CSV con «;»
  meli.json      JSON con objetos anidados
  addi.json      JSON con listas de productos
  productos.csv  catálogo (sku, nombre, marca, costo)
        │
        │  BronceAPlata.scala   tipos, limpieza, duplicados, cuarentena, unionByName
        ▼
datos/plata/ventas/fecha=AAAA-MM-DD/   Parquet particionado por fecha
        │
        │  PlataAOro.scala      agregados, join con broadcast, cache
        ▼
datos/oro/ventas_diarias           una fila por día y canal
datos/oro/ventas_detalle

DimProducto.scala                  dimensión de productos con historia (SCD tipo 2)

AWS:  S3 (plata en Parquet) ──► Glue Data Catalog ──► Athena (SQL)
```

## Lo que trae cada fuente (bronce) y cómo se resuelve

| Fuente | Problema | Solución en plata |
|---|---|---|
| Éxito | Separador `;` | `option("sep", ";")` |
| Éxito | Precios como texto: `"1.299.000"` | `regexp_replace` + `cast("long")` |
| Éxito | Fecha `dd/MM/yyyy` | `to_date(..., "dd/MM/yyyy")` |
| Éxito / Meli | El canal escrito de varias formas | Se fija con `lit("exito")`, `lit("meli")` |
| Éxito / Meli | Ventas repetidas | `dropDuplicates("id_venta")` |
| Éxito | Venta sin SKU y cantidad negativa | Regla de calidad → **cuarentena** |
| Meli | El SKU viene dentro de `item` (struct) | `$"item.sku"` |
| Meli | `quantity` nula | `isNotNull` explícito en la regla (un `NULL` no pasa ni a plata ni a cuarentena si no se controla) |
| Addi | Varios productos por pedido (lista) | `explode` → una fila por producto; llave `id_venta + sku` |
| Addi | Precios en centavos | `/ 100` |
| Addi | Fechas en UTC | `spark.sql.session.timeZone = America/Bogota` |

Las filas que no cumplen la regla de calidad **no se borran**: se apartan en una tabla de cuarentena
para revisarlas.

## Qué hace cada archivo

| Archivo | Qué hace |
|---|---|
| `BronceAPlata.scala` | Lee las 3 fuentes, las lleva al mismo esquema, aplica la regla de calidad, las une con `unionByName` y escribe la plata en Parquet con `partitionBy("fecha")`. Muestra el *partition pruning* con `explain()` (`PartitionFilters`). |
| `PlataAOro.scala` | Ventas por día y canal, utilidad por marca y top de productos. Join con `broadcast` contra productos (`BroadcastHashJoin`), `cache` para reutilizar, `spark.sql.shuffle.partitions` ajustado, `coalesce` para controlar cuántos archivos se escriben y revisión de llaves con *skew*. Al final deja la Spark UI abierta 3 minutos (localhost:4040). |
| `DimProducto.scala` | Dimensión de productos **SCD tipo 2**: detecta los SKU que cambiaron de costo, cierra la versión vieja (`vigente_hasta`, `es_actual = false`), abre una nueva y da de alta los productos nuevos. Las llaves sustitutas existentes **no cambian**; las nuevas siguen desde la mayor. |
| `Ventanas.scala` | Funciones de ventana: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, top N por canal, `LAG` y suma acumulada, también en Spark SQL con CTE. |
| `ScalaBasico.scala` | Scala básico: `case class`, colecciones, `Option` y `Dataset` tipado vs `DataFrame`. |
| `HolaSpark.scala` | Prueba de que el entorno funciona. |

## Decisiones técnicas

- **Parquet** porque es columnar: lee solo las columnas que pide la consulta, comprime mejor y
  guarda los tipos.
- **Partición por fecha** porque casi todas las consultas filtran por fecha. No se particiona por SKU
  para no generar miles de archivos pequeños.
- **Broadcast join** con la tabla de productos (pequeña): evita el *shuffle* de la tabla grande.
- **SCD tipo 2** en productos: el costo cambia en el tiempo y cada venta debe cruzarse con el costo
  vigente el día en que se hizo; si se sobrescribiera, el margen histórico saldría falso.
- **Scala 2.12.18 + Spark 3.5.3**, las mismas versiones de Amazon EMR 7: lo que corre aquí corre allá.

## En AWS

- La capa plata se subió a **S3** con la misma estructura de carpetas `fecha=...`
  (bucket con *Block Public Access* activado).
- En **Athena** se creó la base `lakehouse` y la tabla externa `lakehouse.ventas` (Parquet,
  particionada por fecha). La definición queda guardada en el **Glue Data Catalog**; las particiones
  se registraron con `MSCK REPAIR TABLE`.
- Se comprobó el *partition pruning* en Athena: al filtrar por una fecha la consulta escaneó
  0,39 KB contra 0,90 KB sin filtro. Athena cobra por dato escaneado.

## Cómo correrlo

Requisitos: Java 17 y sbt (probado en Ubuntu 24.04 sobre WSL2).

```bash
sbt "runMain ventas.BronceAPlata"   # bronce → plata
sbt "runMain ventas.PlataAOro"      # plata → oro
sbt "runMain ventas.DimProducto"    # dimensión SCD2
sbt "runMain ventas.Ventanas"       # funciones de ventana
```

## Lo que sigue

- [ ] Pruebas con ScalaTest y GitHub Actions
- [ ] Correr el pipeline en EMR Serverless
- [ ] Orquestación con Airflow
- [ ] Tabla de hechos `fact_ventas` unida a `dim_producto` por llave sustituta y fecha de vigencia
