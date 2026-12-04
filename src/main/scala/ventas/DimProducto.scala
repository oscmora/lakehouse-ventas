package ventas

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object DimProducto {

  val hoy = to_date(lit("2026-12-01"))          // día en que llegó el cambio

  // Una versión "abierta": vigente desde una fecha y sin fecha de fin
  def abrir(df: DataFrame, desde: org.apache.spark.sql.Column): DataFrame =
    df.withColumn("vigente_desde", desde)
      .withColumn("vigente_hasta", lit(null).cast("date"))
      .withColumn("es_actual", lit(true))

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("dim-producto")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    // 1) La dimensión de hoy: una versión por SKU, con llave sustituta 1, 2, 3...
    val productos = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("datos/bronce/productos.csv")
    val dim = abrir(productos, to_date(lit("2026-01-01")))
      .withColumn("producto_key", row_number().over(Window.orderBy("sku")))

    // 2) El catálogo que llegó en diciembre: A15 bajó de costo y entró RN15
    val nuevo = Seq(
      ("A15",  "Galaxy A15",    "Samsung", 690000),
      ("A37",  "Galaxy A37",    "Samsung", 1050000),
      ("S24",  "Galaxy S24",    "Samsung", 2400000),
      ("RN14", "Redmi Note 14", "Xiaomi",  860000),
      ("RN15", "Redmi Note 15", "Xiaomi",  950000)
    ).toDF("sku", "nombre", "marca", "costo")

    // 3) ¿Qué SKU cambiaron de costo?
    val cambiados = dim.as("v").join(nuevo.as("n"), "sku")
      .filter($"v.costo" =!= $"n.costo")
      .select("sku")

    // 4) Los que NO cambiaron quedan igual
    val iguales = dim.join(cambiados, Seq("sku"), "left_anti")

    // 5) Se CIERRA la versión vieja de los que cambiaron
    val cerradas = dim.join(cambiados, "sku")
      .withColumn("vigente_hasta", date_sub(hoy, 1))
      .withColumn("es_actual", lit(false))

    // 6) Altas: versión nueva de los cambiados + productos que no existían
    val llaveMax = dim.agg(max("producto_key")).as[Int].first()
    val altas = abrir(nuevo.join(cambiados, "sku"), hoy)
      .unionByName(abrir(nuevo.join(dim, Seq("sku"), "left_anti"), hoy))
      .withColumn("producto_key", lit(llaveMax) + row_number().over(Window.orderBy("sku")))

    // 7) La dimensión completa, con su historia
    val dimNueva = iguales.unionByName(cerradas).unionByName(altas)
    dimNueva
      .select("producto_key", "sku", "costo", "vigente_desde", "vigente_hasta", "es_actual")
      .orderBy("sku", "vigente_desde")
      .show()

    spark.stop()
  }
}