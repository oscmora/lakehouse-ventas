package ventas

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object HolaSpark {
  def main(args: Array[String]): Unit = {

    // 1. La puerta de entrada a Spark
    val spark = SparkSession.builder()
      .appName("hola-spark")
      .master("local[*]")          // en tu PC, con todos los núcleos
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._       // permite escribir $"columna" y .toDF

    // 2. Unas ventas inventadas, como una tabla
    val ventas = Seq(
      ("meli",  "A15", 2,  899000),
      ("exito", "A15", 5,  899000),
      ("meli",  "S24", 1, 2999000),
      ("addi",  "A37", 3, 1299000),
      ("meli",  "A15", 3,  899000)
    ).toDF("canal", "sku", "cantidad", "precio")

    ventas.show()                  // ACCIÓN: aquí sí trabaja

    // 3. La plata por canal, de mayor a menor
    val porCanal = ventas
      .groupBy("canal")
      .agg(sum($"cantidad" * $"precio").as("plata"))
      .orderBy($"plata".desc)      // hasta aquí Spark NO ha hecho nada

    porCanal.show()                // ACCIÓN: ahora ejecuta todo el plan

    // 5. Mi ejercicio: la plata por SKU, solo de Meli, de mayor a menor
        val ventasPorCanal = ventas
      .groupBy("canal")
      .count()

    ventasPorCanal.show()
    val masDe2 = ventas
      .filter($"cantidad" > 2)         // ¿qué columna? recuerda el $

    masDe2.show()
        val canalesGrandes = ventas
      .groupBy("canal")                          // ¿por qué columna?
      .agg(sum($"cantidad" * $"precio").as("plata"))       // mira la línea 31 de tu archivo
      .filter($"plata" > 4000000)                 // ¿qué columna? la que acabas de crear

    canalesGrandes.show()

        // ── PARTE B: JOINS ──────────────────────────────
    val productos = Seq(
      ("A15",  "Samsung", "Celular"),
      ("S24",  "Samsung", "Celular"),
      ("RN14", "Xiaomi",  "Celular")
    ).toDF("sku", "marca", "tipo")

    println("== INNER: solo lo que está en las dos")
    ventas.join(productos, Seq("sku"), "inner").show()

    println("== LEFT: todas las ventas, con o sin producto")
    ventas.join(productos, Seq("sku"), "left").show()

    println("== LEFT_ANTI: ventas SIN producto en el catálogo")
    ventas.join(productos, Seq("sku"), "left_anti").show()

    println("== EL PLAN: busca la palabra BroadcastHashJoin")
    ventas.join(broadcast(productos), Seq("sku"), "left").explain()

        val plataPorMarca = ventas
      .join(productos, Seq("sku"), "inner")          // ¿qué tipo? «solo los que están en el catálogo»
      .groupBy("marca")
      .agg(sum($"cantidad" * $"precio").as("plata"))

    plataPorMarca.show()
    println("== LEFT_ANTI: PRODUCTOS DEL CATALOGO QUE NUNCA SE HAN VENDIDO")
    productos.join(ventas, Seq("sku"), "left_anti").show()

    val unidadesCanal = ventas
      .filter($"precio" > 1000000)              // arriba: el precio ya existe
      .groupBy("canal")
      .agg(sum($"cantidad").as("unidades"))     // unidades = suma de cantidad

    unidadesCanal.show()

    spark.stop()
  }
}

