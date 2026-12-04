package ventas

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BronceAPlata {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("bronce-a-plata")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val bronce = "datos/bronce"     // la carpeta con los archivos tal como llegan

    // ── ÉXITO: un CSV separado con «;» ─────────────────────
    val exito = spark.read
      .option("header", "true")      // la primera fila trae los nombres de las columnas
      .option("sep", ";")            // las columnas se separan con punto y coma
      .csv(s"$bronce/exito.csv")     // s"..." mete la variable: datos/bronce/exito.csv
    println("== ÉXITO (CSV)")
    exito.printSchema()              // qué columnas y de qué TIPO las leyó Spark
    exito.show(false)                // false: muestra el texto completo, sin cortarlo

    // ── MELI: JSON con un objeto dentro de otro ────────────
    val meli = spark.read.json(s"$bronce/meli.json")
    println("== MELI (JSON)")
    meli.printSchema()
    meli.show(false)

    // ── ADDI: JSON con una LISTA de productos en cada pedido ─
    val addi = spark.read.json(s"$bronce/addi.json")
    println("== ADDI (JSON)")
    addi.printSchema()
    addi.show(false)

    // ── PLATA DE ÉXITO, paso 1: tipos y formatos ────────────
    val exitoLimpio = exito.select(
      $"id_venta",
      to_date($"fecha", "dd/MM/yyyy").as("fecha"),                  // texto → fecha
      lit("exito").as("canal"),                                       // el canal sale del archivo
      $"sku",
      $"cantidad".cast("int").as("cantidad"),                         // texto → número entero
      regexp_replace($"precio", "[.]", "").cast("long").as("precio")  // "1.299.000" → 1299000
    )
    println("== ÉXITO LIMPIO (paso 1)")
    exitoLimpio.printSchema()
    exitoLimpio.show(false)

        // ── PLATA DE ÉXITO, paso 2: repetidos y filas malas ─────
    val exitoSinRepetidos = exitoLimpio.dropDuplicates("id_venta")   // EX-003 queda una sola vez

    // La regla de calidad: ¿esta fila sirve como venta?
      val sirve = $"sku".isNotNull && $"cantidad".isNotNull && $"cantidad" > 0

    val exitoPlata      = exitoSinRepetidos.filter(sirve)    // las que sirven
    val exitoCuarentena = exitoSinRepetidos.filter(!sirve)   // las que NO: se apartan para revisar

    println("== ÉXITO PLATA (las que sirven)")
    exitoPlata.orderBy("id_venta").show(false)
    println("== ÉXITO CUARENTENA (para revisar)")
    exitoCuarentena.orderBy("id_venta").show(false)
    println(s"Bronce: ${exito.count()} filas · Plata: ${exitoPlata.count()} · Cuarentena: ${exitoCuarentena.count()}")

    // ── PLATA DE MELI, paso 1: las mismas columnas que Éxito ─
    val meliLimpio = meli.select(
      $"order_id".as("id_venta"),
      to_date($"date_created").as("fecha"),      // "2026-11-01T10:15:00" → fecha
      lit("meli").as("canal"),                   // las 3 formas de escribirlo quedan en una
      $"item.sku".as("sku"),                     // el sku está DENTRO de item
      $"quantity".cast("int").as("cantidad"),
      $"unit_price".as("precio")
    )
    println("== MELI LIMPIO (paso 1)")
    meliLimpio.printSchema()
    meliLimpio.show(false)

    // ── PLATA DE MELI, paso 2: repetidos y filas malas ──────
    val meliSinRepetidos = meliLimpio.dropDuplicates("id_venta")   // MCO-1003 queda una sola vez

    val meliPlata      = meliSinRepetidos.filter(sirve)       // la MISMA regla de Éxito
    val meliCuarentena = meliSinRepetidos.filter(!sirve)

    println("== MELI PLATA (las que sirven)")
    meliPlata.orderBy("id_venta").show(false)
    println("== MELI CUARENTENA (para revisar)")
    meliCuarentena.orderBy("id_venta").show(false)
    println(s"Bronce: ${meli.count()} filas · Plata: ${meliPlata.count()} · Cuarentena: ${meliCuarentena.count()}")

    // ── PLATA DE ADDI, paso 1: una fila por producto ────────
    val addiAbierto = addi.select(
      $"orderId",
      $"creationDate",
      explode($"items").as("item")     // la lista se abre: una fila por producto
    )
    println("== ADDI ABIERTO (paso 1)")
    addiAbierto.show(false)

    // ── PLATA DE ADDI, paso 2: las mismas columnas ──────────
    spark.conf.set("spark.sql.session.timeZone", "America/Bogota")   // las fechas, en hora de Colombia

    val addiLimpio = addiAbierto.select(
      $"orderId".as("id_venta"),
      to_date(to_timestamp($"creationDate")).as("fecha"),        // UTC → día en Colombia
      lit("addi").as("canal"),                                   // el archivo no trae canal
      $"item.refId".as("sku"),
      $"item.quantity".cast("int").as("cantidad"),
      ($"item.price" / 100 ).cast("long").as("precio")            // centavos → pesos
    )
    println("== ADDI LIMPIO (paso 2)")
    addiLimpio.printSchema()
    addiLimpio.show(false)

    // ── PLATA DE ADDI, paso 3: repetidos y filas malas ──────
    val addiSinRepetidos = addiLimpio.dropDuplicates("id_venta", "sku")   // la llave es pedido + producto
    val addiPlata        = addiSinRepetidos.filter(sirve)

    // ── PLATA COMPLETA: los tres canales en una sola tabla ──
    val plata = exitoPlata
      .unionByName(meliPlata)
      .unionByName(addiPlata)

    println("== PLATA COMPLETA")
    plata.orderBy("fecha", "canal", "id_venta").show(false)
    plata.groupBy("canal").count().orderBy("canal").show()
    println(s"Total plata: ${plata.count()} filas")

    // ── GUARDAR LA PLATA: Parquet, una carpeta por fecha ────
    plata.write
      .mode("overwrite")               // si ya existe, la reemplaza (se puede correr mil veces)
      .partitionBy("fecha")            // una carpeta por cada día
      .parquet("datos/plata/ventas")
    println("== PLATA GUARDADA")

    // ── LEER LA PLATA: solo un día ──────────────────────────
    val ventas = spark.read.parquet("datos/plata/ventas")
    val unDia  = ventas.filter($"fecha" === "2026-11-02")
    println("== VENTAS DEL 2 DE NOVIEMBRE")
    unDia.show(false)
    unDia.explain()                    // el plan: cómo lo va a leer Spark

    spark.stop()
  }
}
