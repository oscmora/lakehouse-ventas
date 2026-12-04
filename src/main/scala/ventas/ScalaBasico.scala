package ventas

import org.apache.spark.sql.SparkSession

object ScalaBasico {

  case class Venta(id: String, canal: String, sku: String, cantidad: Int, precio: Long)

  def main(args: Array[String]): Unit = {

    val ventas = List(
      Venta("EX-001", "exito", "A15", 2, 720000L),
      Venta("MCO-1001", "meli", "S24", 1, 2500000L),
      Venta("ADD-501", "addi", "A15", 1, 750000L)
    )

    // Dataset: la misma case class, pero en Spark
    val spark = SparkSession.builder()
      .appName("scala-basico")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val ds = ventas.toDS()                     // Dataset[Venta]
    ds.filter(v => v.cantidad > 1).show()

    val df = ventas.toDF()                     // DataFrame = Dataset[Row]
    df.filter($"cantidad" > 1).show()

    spark.stop()
  }
}