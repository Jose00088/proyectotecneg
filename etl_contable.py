import os
import sys
import builtins
import time

from pathlib import Path

BASE_PATH = os.path.join(
    os.getcwd(),
    "lakehouse_dyjdb"
)

PROJECT_DIR = Path(__file__).resolve().parent

TEMP_DIR = PROJECT_DIR / "tmp_spark"
TEMP_DIR.mkdir(parents=True, exist_ok=True)


def setup_windows_hadoop():
    if os.name == "nt":
        hadoop_dir = TEMP_DIR / "hadoop_dummy"
        bin_dir = hadoop_dir / "bin"
        bin_dir.mkdir(parents=True, exist_ok=True)

        winutils = bin_dir / "winutils.exe"

        if not winutils.exists():
            winutils.write_bytes(b"MZ")

        os.environ["HADOOP_HOME"] = str(hadoop_dir)
        os.environ["hadoop.home.dir"] = str(hadoop_dir)


setup_windows_hadoop()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    coalesce,
    when,
    date_format
)

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import DecisionTreeClassifier, LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator


def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("ETL_DYJDB_Contable_ML") \
        .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.3.0") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.maxResultSize", "2g") \
        .config("spark.memory.fraction", "0.6") \
        .config("spark.sql.files.maxPartitionBytes", "64MB") \
        .config("spark.local.dir", str(TEMP_DIR)) \
        .config("spark.hadoop.io.native.lib.available", "false") \
        .getOrCreate()

def main():
    print("=" * 70)
    print("🚀 ETL + ML DYJDB ---> DW_DYJDB")
    print("=" * 70)

    MYSQL_HOST = os.getenv(
        "MYSQL_HOST",
        "localhost"
    )

    MYSQL_PORT = os.getenv(
        "MYSQL_PORT",
        "3306"
    )

    MYSQL_USER = os.getenv(
        "MYSQL_USER",
        "root"
    )

    MYSQL_PASS = os.getenv(
        "MYSQL_PASSWORD",
        ""
    )

    DB_ORIGEN = "dyjdb"
    DB_DESTINO = "dw_dyjdb"

    jdbc_params = (
        "useSSL=false&"
        "allowPublicKeyRetrieval=true&"
        "serverTimezone=UTC"
    )

    url_origen = (
        f"jdbc:mysql://{MYSQL_HOST}:"
        f"{MYSQL_PORT}/{DB_ORIGEN}?{jdbc_params}"
    )

    url_destino = (
        f"jdbc:mysql://{MYSQL_HOST}:"
        f"{MYSQL_PORT}/{DB_DESTINO}?{jdbc_params}"
    )

    properties = {
        "user": MYSQL_USER,
        "password": MYSQL_PASS,
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    PATH_BRONZE = (
        PROJECT_DIR /
        "lakehouse_dyjdb" /
        "bronze"
    )

    PATH_SILVER = (
        PROJECT_DIR /
        "lakehouse_dyjdb" /
        "silver"
    )

    PATH_GOLD = (
        PROJECT_DIR /
        "lakehouse_dyjdb" /
        "gold"
    )

    PATH_BRONZE.mkdir(
        parents=True,
        exist_ok=True
    )

    PATH_SILVER.mkdir(
        parents=True,
        exist_ok=True
    )

    PATH_GOLD.mkdir(
        parents=True,
        exist_ok=True
    )

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    # Evita que Spark intente cargar tablas completas en memoria durante los JOIN
    spark.conf.set(
    "spark.sql.autoBroadcastJoinThreshold",
    "-1"
    )

    try:

        # ============================================================
        # 🥉 CAPA BRONZE
        # Extracción de tablas originales desde dyjdb
        # ============================================================

        print("\n🥉 [1/5] Cargando datos RAW desde dyjdb...")

        # -------------------------
        # DIMENSIONES ORIGEN
        # -------------------------

        df_empresa = spark.read.jdbc(
            url=url_origen,
            table="empresa",
            properties=properties
        )

        df_puntoventa = spark.read.jdbc(
            url=url_origen,
            table="puntoventa",
            properties=properties
        )

        df_nit = spark.read.jdbc(
            url=url_origen,
            table="nit",
            properties=properties
        )

        df_cuenta = spark.read.jdbc(
            url=url_origen,
            table="cuenta",
            properties=properties
        )

        df_tipofactura = spark.read.jdbc(
            url=url_origen,
            table="tipofactura",
            properties=properties
        )

        df_responsable = spark.read.jdbc(
            url=url_origen,
            table="responsable",
            properties=properties
        )

        df_persona = spark.read.jdbc(
            url=url_origen,
            table="persona",
            properties=properties
        )

        # -------------------------
        # TABLAS DE HECHOS ORIGEN
        # -------------------------
        # OJO: se usan las tablas *estandar*, que son las que tienen
        # las columnas importeTotal / subtotal / descuento(s) que el
        # bloque de Machine Learning necesita mas abajo.
        # La tabla `venta` (sin sufijo) NO tiene esas columnas, y por
        # eso fallaba con "UNRESOLVED_COLUMN.WITH_SUGGESTION".

        df_venta = spark.read.jdbc(
        url=url_origen,
        table="ventaestandar",
        column="idventa",
        lowerBound=1,
        upperBound=5000000,
        numPartitions=8,
        properties=properties
        )

        df_compra = spark.read.jdbc(
        url=url_origen,
        table="compraestandar",
        column="idcompra",
        lowerBound=1,
        upperBound=2000000,
        numPartitions=8,
        properties=properties
        )

        df_venta_estaciones = spark.read.jdbc(
            url=url_origen,
            table="ventaestaciones",
            properties=properties
        )

        print("✅ Tablas extraídas correctamente")

        # ============================================================
        # Guardar BRONZE en PARQUET
        # ============================================================

        df_empresa.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "empresa")
        )

        df_puntoventa.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "puntoventa")
        )

        df_nit.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "nit")
        )

        df_cuenta.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "cuenta")
        )

        df_tipofactura.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "tipofactura")
        )

        df_responsable.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "responsable")
        )

        df_persona.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "persona")
        )

        df_venta \
        .repartition(8) \
        .write \
        .mode("overwrite") \
        .parquet(str(PATH_BRONZE / "venta"))

        df_compra \
        .repartition(8) \
        .write \
        .mode("overwrite") \
        .parquet(str(PATH_BRONZE / "compra"))

        df_venta_estaciones.write.mode("overwrite").parquet(
            str(PATH_BRONZE / "ventaestaciones")
        )

        print("✅ CAPA BRONZE completada")

        # ============================================================
        # 🥈 CAPA SILVER
        # Limpieza y construcción de dimensiones
        # ============================================================

        print("\n🥈 [2/5] Construyendo dimensiones SILVER...")

        # Leer Bronze

        br_empresa = spark.read.parquet(
            str(PATH_BRONZE / "empresa")
        )

        br_puntoventa = spark.read.parquet(
            str(PATH_BRONZE / "puntoventa")
        )

        br_nit = spark.read.parquet(
            str(PATH_BRONZE / "nit")
        )

        br_cuenta = spark.read.parquet(
            str(PATH_BRONZE / "cuenta")
        )

        br_tipofactura = spark.read.parquet(
            str(PATH_BRONZE / "tipofactura")
        )

        br_responsable = spark.read.parquet(
            str(PATH_BRONZE / "responsable")
        )

        br_persona = spark.read.parquet(
            str(PATH_BRONZE / "persona")
        )

        # ============================================================
        # DIM EMPRESA
        # ============================================================

        dim_empresa = br_empresa.select(
            col("idempresa")
            .alias("idempresa_src"),

            coalesce(
                col("razonSocial"),
                lit("SIN RAZON SOCIAL")
            )
            .alias("razonSocial"),

            coalesce(
                col("nit"),
                lit(0)
            )
            .alias("nit"),

            col("mesCierre"),

            col("estado")
        )

        # ============================================================
        # DIM PUNTO VENTA
        # ============================================================

        dim_puntoventa = br_puntoventa.select(
            col("idPuntoVenta")
            .alias("idpuntoventa_src"),

            col("idEmpresa")
            .alias("idempresa_src"),

            col("nombre"),

            col("num_sucursall")
            .alias("num_sucursal"),

            col("direccion_suc")
        )

        # ============================================================
        # DIM TERCERO
        # ============================================================

        dim_tercero = br_nit.select(
            col("id")
            .alias("idtercero_src"),

            col("nit"),

            col("razonsocial")
            .alias("razonSocial")
        )

        # ============================================================
        # DIM CUENTA
        # ============================================================

        dim_cuenta = br_cuenta.select(
            col("idcuenta")
            .alias("idcuenta_src"),

            col("nombre"),

            col("cod"),

            col("tipo"),

            col("nivel")
        )

        # ============================================================
        # DIM TIPO FACTURA
        # ============================================================

        dim_tipofactura = br_tipofactura.select(
            col("idtipo")
            .alias("idtipofactura_src"),

            col("nombre"),

            col("abr")
        )

        # ============================================================
        # DIM RESPONSABLE
        # ============================================================

        dim_responsable = (
            br_responsable.alias("r")

            .join(
                br_persona.alias("p"),
                col("r.idPersona") ==
                col("p.idpersona"),
                "left"
            )

            .select(
                col("r.idresponsable")
                .alias("idresponsable_src"),

                col("r.tipoResponsable"),

                coalesce(
                    col("p.fullname"),
                    lit("SIN NOMBRE")
                )
                .alias("nombre_completo")
            )
        )

        # ============================================================
        # GUARDAR SILVER
        # ============================================================

        dim_empresa.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_empresa")
        )

        dim_puntoventa.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_puntoventa")
        )

        dim_tercero.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_tercero")
        )

        dim_cuenta.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_cuenta")
        )

        dim_tipofactura.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_tipofactura")
        )

        dim_responsable.write.mode("overwrite").parquet(
            str(PATH_SILVER / "dim_responsable")
        )

        print("✅ CAPA SILVER completada")

        # ============================================================
        # 🥇 [3/5] CAPA GOLD
        # Carga de tablas de hechos para Machine Learning
        # ============================================================

        print("\n🥇 [3/5] Cargando hechos GOLD...")

        br_venta = spark.read.parquet(
            "./lakehouse_dyjdb/bronze/venta")

        br_compra = spark.read.parquet(
            f"{BASE_PATH}/bronze/compra")

        df_fact_ventas = br_venta
        df_fact_compras = br_compra

        # -------------------------------------------------------------
        # 🤖 [4/5] MACHINE LEARNING: Clasificación Contable
        # -------------------------------------------------------------
        print("\n🤖 [4/5] Entrenando modelos ML sobre DW_DYJDB...")

        # =============================================================
        # UNIR HECHOS DE VENTAS Y COMPRAS
        # =============================================================

        df_ml_ventas = df_fact_ventas.select(
            col("importeTotal").cast("double").alias("monto"),
            col("subtotal").cast("double").alias("subtotal"),
            col("descuento").cast("double").alias("descuento"),
            col("debitofiscal").cast("double").alias("fiscal"),
            lit(1.0).alias("label")
        )

        df_ml_compras = df_fact_compras.select(
            col("importetotal").cast("double").alias("monto"),
            col("subtotal").cast("double").alias("subtotal"),
            col("descuentos").cast("double").alias("descuento"),
            col("creditoFiscal").cast("double").alias("fiscal"),
            lit(0.0).alias("label")
        )

        datos_ml = df_ml_ventas.unionByName(df_ml_compras)

        # eliminar nulos
        datos_ml = datos_ml.fillna(0)

        print("Datos para ML:")
        datos_ml.show(5)

        # =============================================================
        # VECTOR DE CARACTERISTICAS
        # =============================================================

        assembler = VectorAssembler(
            inputCols=[
                "monto",
                "subtotal",
                "descuento",
                "fiscal"
            ],
            outputCol="features"
        )

        dataset = assembler.transform(datos_ml)

        # =============================================================
        # EVALUADOR
        # =============================================================

        evaluator = MulticlassClassificationEvaluator(
            labelCol="label",
            predictionCol="prediction",
            metricName="accuracy"
        )

        # =============================================================
        # MODELO 1: ARBOL DE DECISION
        # =============================================================

        print("\n🌳 Entrenando Árbol de Decisión...")

        modelo_tree = DecisionTreeClassifier(
            featuresCol="features",
            labelCol="label",
            maxDepth=5,
            seed=123
        )

        tree_model = modelo_tree.fit(dataset)

        pred_tree = tree_model.transform(dataset)

        print("\nResultado Árbol:")

        pred_tree.select(
            "label",
            "prediction",
            "probability"
        ).show(10, truncate=False)

        accuracy_tree = evaluator.evaluate(pred_tree)

        print(
            "🎯 Accuracy Árbol:",
            round(accuracy_tree * 100, 2),
            "%"
        )

        # =============================================================
        # MODELO 2: REGRESIÓN LOGÍSTICA
        # =============================================================

        print("\n📈 Entrenando Regresión Logística...")

        modelo_lr = LogisticRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=50
        )

        lr_model = modelo_lr.fit(dataset)

        pred_lr = lr_model.transform(dataset)

        accuracy_lr = evaluator.evaluate(pred_lr)

        print(
            "🎯 Accuracy Regresión Logística:",
            round(accuracy_lr * 100, 2),
            "%"
        )

        # =============================================================
        # GUARDAR RESULTADOS ML EN GOLD
        # =============================================================

        pred_tree.select(
            "monto",
            "subtotal",
            "descuento",
            "fiscal",
            "label",
            "prediction"
        ).write.mode("overwrite") \
            .parquet(
            str(PATH_GOLD / "modelo_clasificacion_contable")
        )

        print(
            "\n✅ Modelo ML terminado y resultados guardados en GOLD"
        )

        print(
            "\n🎉 [5/5] PROCESO COMPLETADO EXITOSAMENTE PARA DW_DYJDB"
        )

    except Exception as e:
        print(f"\n❌ Ocurrió un error en el pipeline: {e}")
        raise e

    finally:
        spark.stop()


if __name__ == "__main__":
    main()