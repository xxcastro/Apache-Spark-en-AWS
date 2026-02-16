
---

# Proyecto Comercio360: Análisis Masivo de Datos con Apache Spark

Este proyecto consiste en el despliegue de un clúster distribuido de **Apache Spark** sobre instancias **Amazon EC2** para procesar datos comerciales almacenados en un Data Lake de **Amazon S3**.

## 1. Arquitectura del Clúster

La infraestructura se compone de 5 nodos utilizando instancias **t3.large** (2 vCPUs, 8GB RAM) con Ubuntu 22.04:

* **1 Master**: Coordinador del clúster.
* **1 Submit**: Nodo dedicado al lanzamiento de aplicaciones (Driver).
* **3 Workers**: Nodos de ejecución para procesamiento en paralelo.

## 2. Requisitos e Instalación Nativa

El software se instaló directamente en el sistema operativo sin contenedores:

1. **Java JDK 11**: Entorno de ejecución para la JVM.
2. **Apache Spark 3.5.0**: Motor de procesamiento.
3. **Hadoop-AWS**: Conectores para comunicación con Amazon S3.

### Variables de Entorno (configuradas en `.bashrc`):

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export SPARK_HOME=/opt/spark
export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
export PYSPARK_PYTHON=/usr/bin/python3

```

## 3. Configuración de Red

Para la comunicación interna del clúster, se configuró el archivo `/etc/hosts` en todos los nodos con las IPs privadas de AWS:

```text
172.31.XX.XX spark-master
172.31.XX.XX spark-submit
172.31.XX.XX spark-worker-1
...

```

## 4. Ejecución del Proyecto

### Paso 1: Iniciar el Clúster

En el nodo Master:

```bash
start-master.sh

```

En los nodos Worker:

```bash
start-worker.sh spark://spark-master:7077

```

### Paso 2: Lanzamiento de Consultas

Para ejecutar los análisis, se utiliza el comando `spark-submit` incluyendo los paquetes de AWS y las credenciales temporales:

```bash
spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.access.key=TU_ACCESS_KEY \
  --conf spark.hadoop.fs.s3a.secret.key=TU_SECRET_KEY \
  --conf spark.hadoop.fs.s3a.session.token=TU_SESSION_TOKEN \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider \
  consulta.py

```

## 5. Consultas Analíticas Realizadas

* **Consulta A**: Ranking del Top 10 productos más vendidos por día.
* **Consulta B**: Facturación total agrupada por categorías de producto.
* **Consulta C**: Identificación de clientes con mayor volumen de gasto (Top Spenders).

## 6. Resultados

Los resultados se almacenan automáticamente en el bucket de S3 en dos formatos:

* **CSV**: Para lectura humana y exportación rápida.
* **Parquet**: Formato columnar optimizado para alto rendimiento en Big Data.

---

### 📂 Estructura del Repositorio

* `/scripts`: Contiene los archivos `.py` con la lógica de las consultas A, B y C.
* `/config`: Comandos de despliegue y variables de entorno.
* `README.md`: Instrucciones de reproducción.

**Autor:** Alexander Gavilanez Castro

**Fecha:** 2026
