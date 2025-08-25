"""
Procesamiento principal de datos VLT con Apache Spark (versión en español)
Diplomado Data Engineering USACH - Módulo 6
"""

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import sys
import os

# Añadir el directorio config al path (por compatibilidad si se requiere en el futuro)
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'config'))

# Utilidades con alias en español
from utils import (
    VLT_SCHEMA,
    FLOAT_COLUMNS as COLUMNAS_FLOAT,
    ensure_directory as asegurar_directorio,
    get_file_size_mb as obtener_tamano_mb,
    log_processing_step as registrar_paso,
    ProcessingMetrics as MetricasProcesamiento,
    get_processing_summary as obtener_resumen_procesamiento,
)


def crear_sesion_spark() -> SparkSession:
    """
    Crea una sesión de Spark optimizada para el procesamiento local

    Returns:
        SparkSession configurada
    """
    return (
        SparkSession.builder
        .appName("VLT Data Processing - USACH (ES)")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )


def procesar_fragmentos_csv(archivo_entrada: str, directorio_salida: str, tamano_fragmento: int = 100000) -> tuple:
    """
    Procesa el CSV en fragmentos usando pandas y los guarda como archivos Parquet

    Args:
        archivo_entrada: Archivo CSV de entrada
        directorio_salida: Directorio de salida
        tamano_fragmento: Tamaño de cada fragmento

    Returns:
        (total_filas, archivos_fragmento)
    """
    registrar_paso("FRAGMENTOS", f"Procesando CSV en fragmentos de {tamano_fragmento:,} filas")

    archivos_fragmento = []
    total_filas = 0

    try:
        for i, df_fragmento in enumerate(
            pd.read_csv(
                archivo_entrada,
                header=None,
                names=VLT_SCHEMA,
                chunksize=tamano_fragmento,
            )
        ):
            # Añadir IDs únicos (similar a monotonically_increasing_id de Spark)
            df_fragmento['oid'] = range(total_filas, total_filas + len(df_fragmento))
            total_filas += len(df_fragmento)

            # Guardar fragmento como Parquet
            archivo_fragmento = os.path.join(directorio_salida, f"fragmento_{i:03d}.parquet")
            df_fragmento.to_parquet(archivo_fragmento, index=False)
            archivos_fragmento.append(archivo_fragmento)

            registrar_paso("FRAGMENTO", f"Fragmento {i+1}: {len(df_fragmento):,} filas -> {os.path.basename(archivo_fragmento)}") # se ocupa f para formatear el string que se muestra en la consola

            # Limitar fragmentos para evitar problemas de memoria (primeros 10 ~ 1M filas)
            if i >= 9:
                break

        registrar_paso("FRAGMENTOS", f"Total procesado: {total_filas:,} filas en {len(archivos_fragmento)} fragmentos")
        return total_filas, archivos_fragmento

    except Exception as e:
        registrar_paso("ERROR", f"Error procesando fragmentos: {e}")
        return 0, []


def procesar_con_spark(archivos_fragmento: list, directorio_salida: str) -> bool:
    """
    Procesa los fragmentos con Spark siguiendo el flujo del script original

    Args:
        archivos_fragmento: Lista de archivos Parquet fragmentados
        directorio_salida: Directorio de salida

    Returns:
        True si el procesamiento fue exitoso
    """
    spark = None
    try:
        registrar_paso("SPARK", "Iniciando sesión Spark...")
        spark = crear_sesion_spark()

        # Leer y combinar fragmentos
        registrar_paso("SPARK", "Leyendo y combinando fragmentos...")
        df_list = []
        for archivo in archivos_fragmento:
            df_chunk = spark.read.parquet(archivo)
            df_list.append(df_chunk)

        # Unir todos los fragmentos
        df_0 = df_list[0]
        for df_chunk in df_list[1:]:
            df_0 = df_0.union(df_chunk)

        row_count = df_0.count()
        registrar_paso("SPARK", f"Datos combinados: {row_count:,} filas")

        # Paso 1: Guardar Parquet inicial
        parquet_inicial = os.path.join(directorio_salida, "vlt_observations_000.parquet")
        registrar_paso("SPARK", "Guardando Parquet inicial...")
        df_0.coalesce(4).write.mode("overwrite").parquet(parquet_inicial)

        # Paso 2: Leer Parquet y convertir tipos
        registrar_paso("SPARK", "Leyendo Parquet y convirtiendo tipos...")
        df_1 = spark.read.parquet(parquet_inicial)

        # Convertir columnas a float
        for nombre_col in COLUMNAS_FLOAT:
            df_1 = df_1.withColumn(nombre_col, col(nombre_col).cast("float"))

        registrar_paso("SPARK", f"Convertidas {len(COLUMNAS_FLOAT)} columnas a float")

        # Paso 3: Guardar archivos finales
        csv_final = os.path.join(directorio_salida, "vlt_observations_000.parsed.csv")
        parquet_final = os.path.join(directorio_salida, "vlt_observations_000.parsed.parquet")

        registrar_paso("SPARK", "Guardando CSV final...")
        df_1.coalesce(1).write.mode("overwrite").option("header", "true").csv(csv_final)

        registrar_paso("SPARK", "Guardando Parquet final...")
        df_1.coalesce(2).write.mode("overwrite").parquet(parquet_final)

        registrar_paso("ÉXITO", "Procesamiento Spark completado")
        return True

    except Exception as e:
        registrar_paso("ERROR", f"Error en procesamiento Spark: {e}")
        return False

    finally:
        if spark:
            spark.stop()
            registrar_paso("SPARK", "Sesión Spark cerrada")


def limpiar_fragmentos(archivos_fragmento: list) -> None:
    """
    Limpia los archivos fragmento temporales

    Args:
        archivos_fragmento: Lista de archivos fragmento a eliminar
    """
    registrar_paso("LIMPIEZA", "Eliminando archivos temporales...")
    for archivo in archivos_fragmento:
        try:
            if os.path.exists(archivo):
                os.remove(archivo)
                registrar_paso("LIMPIEZA", f"Eliminado: {os.path.basename(archivo)}")
        except Exception as e:
            registrar_paso("WARNING", f"No se pudo eliminar {archivo}: {e}")


def main():
    """
    Función principal de procesamiento (versión en español)
    """
    print("=== PROCESAMIENTO DE DATOS VLT CON SPARK (ES) ===")
    print("Diplomado Data Engineering USACH - Módulo 6")
    print()

    # Configuración
    archivo_entrada = "data/vlt_observations_000.csv"
    directorio_salida = "output"

    # Verificar archivo de entrada
    if not os.path.exists(archivo_entrada):
        print(f"Archivo no encontrado: {archivo_entrada}")
        print("Ejecutar primero: python src/descargar_datos.py")
        return

    # Crear directorio de salida
    asegurar_directorio(directorio_salida)

    # Métricas
    metricas = MetricasProcesamiento()
    metricas.start_processing()

    tamano_entrada_mb = obtener_tamano_mb(archivo_entrada)
    registrar_paso("INICIO", f"Archivo de entrada: {tamano_entrada_mb:.2f} MB")

    try:
        # Paso 1: Procesar CSV en fragmentos con pandas
        registrar_paso("INICIO", "Procesamiento de datos VLT iniciado")
        total_filas, archivos_fragmento = procesar_fragmentos_csv(archivo_entrada, directorio_salida)

        if total_filas == 0:
            print("Error en procesamiento de fragmentos")
            return

        metricas.add_rows(total_filas)
        metricas.chunks_created = len(archivos_fragmento)

        # Paso 2: Procesar con Spark
        exito = procesar_con_spark(archivos_fragmento, directorio_salida)
        if not exito:
            print("Error en procesamiento Spark")
            return

        # Paso 3: Limpiar archivos temporales
        limpiar_fragmentos(archivos_fragmento)

        # Métricas finales
        metricas.end_processing()

        # Calcular tamaño de salida
        archivos_salida = [
            os.path.join(directorio_salida, "vlt_observations_000.parquet"),
            os.path.join(directorio_salida, "vlt_observations_000.parsed.csv"),
            os.path.join(directorio_salida, "vlt_observations_000.parsed.parquet"),
        ]

        total_salida_bytes = 0
        for ruta in archivos_salida:
            if os.path.exists(ruta):
                if os.path.isdir(ruta):
                    for root, dirs, files in os.walk(ruta):
                        for file in files:
                            total_salida_bytes += os.path.getsize(os.path.join(root, file))
                else:
                    total_salida_bytes += os.path.getsize(ruta)

        salida_mb = total_salida_bytes / (1024 * 1024)

        # Resumen final
        print(obtener_resumen_procesamiento(total_filas, len(archivos_fragmento), tamano_entrada_mb, salida_mb))
        print(metricas.get_summary())

        print("PROCESAMIENTO COMPLETADO EXITOSAMENTE")
        print(f"Archivos generados en: {directorio_salida}/")
        print("Ejercicio Diplomado USACH - Modulo 6 COMPLETADO")

    except Exception as e:
        registrar_paso("ERROR", f"Error general: {e}")
        print("PROCESAMIENTO FALLIDO")


if __name__ == "__main__":
    main()
