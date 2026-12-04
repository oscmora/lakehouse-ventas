package ventas

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object PlataAOro {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("plata-a-oro")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
        spark.conf.set("spark.sql.shuffle.partitions", "4")

    // ── LEER LA PLATA: ya viene limpia, no se vuelve a limpiar ──
    val ventas = spark.read.parquet("datos/plata/ventas")

    // ── ORO, paso 1: ventas por día y canal ─────────────────
    val ventasDiarias = ventas
      .withColumn("total", $"cantidad" * $"precio")       // la plata de cada línea
      .groupBy("fecha", "canal")                          // una fila por día y canal
      .agg(
        countDistinct("id_venta").as("pedidos"),
        sum("cantidad").as("unidades"),
        sum("total").as("ingresos")
      )

    println("== ORO: VENTAS POR DÍA Y CANAL")
    ventasDiarias.orderBy("fecha", "canal").show(false)

    // ── GUARDAR EL ORO ──────────────────────────────────────
    ventasDiarias.write
      .mode("overwrite")
      .parquet("datos/oro/ventas_diarias")
    println("== ORO GUARDADO")

    // ── ORO, paso 2: utilidad por marca (join con broadcast) ──
    val productos = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("datos/bronce/productos.csv")

    val conProducto = ventas.join(broadcast(productos), Seq("sku"), "left").cache()

    val porMarca = conProducto
      .groupBy("marca")
      .agg(
        sum($"cantidad" * $"precio").as("ingresos"),
        sum($"cantidad" * ($"precio" - $"costo")).as("utilidad")
      )

    println("== ORO: UTILIDAD POR MARCA")
    porMarca.orderBy("marca").show(false)
    conProducto.explain()

    // ── ORO, paso 3: top de productos (reutiliza conProducto) ──
    val topProductos = conProducto
      .groupBy("sku", "nombre")
      .agg(sum("cantidad").as("unidades"))
      .orderBy(desc("unidades"))

    println("== ORO: TOP PRODUCTOS")
    topProductos.show(false)
    topProductos.explain()

    // ── Paso 5: cuántos archivos salen ──────────────────────
    conProducto
      .coalesce(1)
      .write.mode("overwrite")
      .parquet("datos/oro/ventas_detalle")
    println("== DETALLE GUARDADO")

    // ── Paso 6: ¿hay una llave que pese más que las demás? ──
    println("== FILAS POR SKU")
    ventas.groupBy("sku").count().orderBy(desc("count")).show()

    println("== SPARK UI ABIERTA 3 MINUTOS: http://localhost:4040")
    Thread.sleep(180000)

    spark.stop()
  }
}
