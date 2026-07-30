# ETL y Machine Learning: DW Contable (DYJDB)

Este proyecto ejecuta un pipeline completo de ETL con arquitectura Medallion (Bronze, Silver, Gold) utilizando PySpark, persistiendo datos en formato Parquet y cargando las dimensiones/hechos en un Data Warehouse MySQL (`dw_contable`). Finalmente, aplica modelos de Machine Learning (Árbol de Decisión y Regresión Logística) para clasificar operaciones transaccionales.

## 🛠️ Requisitos
* Docker y Docker Compose
* Python 3.x con PySpark (`pip install pyspark`)

## 🚀 Instrucciones de Ejecución

1. Iniciar los servicios de MySQL con Docker:
   ```bash
   docker compose up -d