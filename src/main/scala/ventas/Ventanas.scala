package ventas

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window   // nuevo: para las ventanas

object Ventanas {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ventanas")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    // La plata de cada SKU en cada canal (ya agrupada).
    // La L al final del número dice que es un Long: un entero grande.
    val plataSku = Seq(
      ("meli",  "A15",  4495000L),
      ("meli",  "S24",  2999000L),
      ("meli",  "RN14", 2999000L),   // empata con S24 a propósito
      ("meli",  "A37",  1299000L),
      ("exito", "A15",  4495000L),
      ("exito", "A37",  2598000L),
      ("addi",  "A37",  3897000L),
      ("addi",  "S24",  2999000L),
      ("addi",  "A15",   899000L)
    ).toDF("canal", "sku", "plata")

    // La ventana: grupos por canal y, dentro de cada uno, de mayor a menor plata
    val w = Window.partitionBy("canal").orderBy($"plata".desc)

    // ── DEMO 1: ROW_NUMBER, RANK y DENSE_RANK ──────────────
    println("== DEMO 1: los tres rankings (mira el empate de meli)")
    plataSku
      .withColumn("row_number", row_number().over(w))
      .withColumn("rank",       rank().over(w))
      .withColumn("dense_rank", dense_rank().over(w))
      .orderBy("canal", "row_number")
      .show()

    // ── DEMO 2: el TOP 2 de cada canal ─────────────────────
    println("== DEMO 2: el top 2 de cada canal")
    plataSku
      .withColumn("puesto", row_number().over(w))
      .filter($"puesto" <= 2)
      .orderBy("canal", "puesto")
      .show()

    // ── DEMO 3: lo mismo en SQL, con una CTE ───────────────
    plataSku.createOrReplaceTempView("plata_sku")   // la tabla queda con nombre para SQL
    println("== DEMO 3: el top 2 por canal en SQL, con CTE")
    spark.sql("""
      WITH ranking AS (
        SELECT canal, sku, plata,
               ROW_NUMBER() OVER (PARTITION BY canal ORDER BY plata DESC) AS puesto
        FROM plata_sku
      )
      SELECT canal, sku, plata, puesto
      FROM ranking
      WHERE puesto <= 2
      ORDER BY canal, puesto
    """).show()

    // ── DEMO 4: LAG (el día anterior) y la suma acumulada ───
    val diario = Seq(
      ("2026-11-01", "meli",  2000000L),
      ("2026-11-02", "meli",  3500000L),
      ("2026-11-03", "meli",  2500000L),
      ("2026-11-01", "exito", 1000000L),
      ("2026-11-02", "exito", 1800000L),
      ("2026-11-03", "exito", 2200000L)
    ).toDF("fecha", "canal", "plata")

    val porDia = Window.partitionBy("canal").orderBy("fecha")
    println("== DEMO 4: el día anterior (LAG) y el acumulado")
    diario
      .withColumn("dia_anterior", lag($"plata", 1).over(porDia))
      .withColumn("cambio",       $"plata" - $"dia_anterior")
      .withColumn("acumulado",    sum($"plata").over(porDia))
      .orderBy("canal", "fecha")
      .show()

    // ══ TUS EJERCICIOS, AQUÍ ABAJO ═══════════════════════════

    // Para el ejercicio 2: los cambios de precio de cada producto
    // (el historial que al panel le falta)
    val precios = Seq(
      ("A37", 1173900L, "2026-11-01"),
      ("A37", 1299000L, "2026-11-21"),
      ("S24", 3199000L, "2026-11-05"),
      ("S24", 2999000L, "2026-11-20"),
      ("A15",  899000L, "2026-11-10")
    ).toDF("sku", "precio", "fecha")
    println("== E1: el segundo de cada grupo")
    plataSku
      .withColumn("puesto", dense_rank().over(w))
      .filter($"puesto" === 1)
      .orderBy("canal")
      .show()

    println("== E2: el precio actual de cada producto")
    val ultimo = Window.partitionBy("sku").orderBy($"fecha".asc)
    precios
      .withColumn("n", row_number().over(ultimo))
      .filter($"n" === 1)
      .show()

    // ── DEMO 3: lo mismo en SQL, con una CTE ───────────────
    plataSku.createOrReplaceTempView("plata_sku")   // la tabla queda con nombre para SQL
    println("== DEMO 3: el top 2 por canal en SQL, con CTE")
    spark.sql("""
      WITH ranking AS (
        SELECT canal, sku, plata,
               ROW_NUMBER() OVER (PARTITION BY canal ORDER BY plata DESC) AS puesto
        FROM plata_sku
      )
      SELECT canal, sku, plata, puesto
      FROM ranking
      WHERE puesto <= 1
      ORDER BY canal, puesto
    """).show()

    spark.stop()
  }
}
