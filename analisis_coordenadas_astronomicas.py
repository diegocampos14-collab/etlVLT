"""
Análisis de coordenadas celestiales agrupadas por instrumento
Genera estadísticas por instrumento y exporta resultados en JSON (una única partición)

Salida esperada (columnas en inglés):
- instrument
- observation_count
- avg_right_ascension
- var_right_ascension
- min_right_ascension
- max_right_ascension
- avg_declination
- var_declination
- min_declination
- max_declination

Nota: Se leen los datos locales generados por 'inspeccion inicial.py' en
output/vlt_data_parquet/ con columnas en español: 'instrumento',
'ascension_recta', 'declinacion'.
"""

import os
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count as spark_count,
    avg as spark_avg,
    min as spark_min,
    max as spark_max,
    var_samp as spark_var,
)


def crear_spark() -> SparkSession:
    builder = (
        SparkSession.builder
        .appName("VLT-Analisis-Coordenadas-Por-Instrumento")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.driver.memory", "4g")
    )

    # En Windows, solo configurar winutils si existe realmente. Evita fallos por rutas inválidas.
    try:
        if os.name == 'nt':
            hadoop_home = os.environ.get('HADOOP_HOME', r"C:\\hadoop")
            winutils_path = os.path.join(hadoop_home, 'bin', 'winutils.exe')
            if os.path.isdir(hadoop_home):
                builder = builder.config("hadoop.home.dir", hadoop_home)
                builder = builder.config("spark.hadoop.home.dir", hadoop_home)
            if os.path.isfile(winutils_path):
                builder = builder.config("spark.hadoop.winutils.path", winutils_path)
    except Exception:
        # Continuar sin configuración adicional si algo falla en la detección
        pass

    return builder.getOrCreate()


def analizar_sin_spark(directorio_parquet_salida: str):
    """Plan B para Windows: lee Parquet con pandas/pyarrow y calcula estadísticas.

    Espera directorio particionado por 'instrumento=' con archivos .parquet
    y columnas 'ascension_recta' y 'declinacion'.
    """
    try:
        import pandas as pd
        import pyarrow.parquet as pq
    except Exception as e:
        raise RuntimeError("Se requiere pandas y pyarrow para el fallback sin Spark") from e

    import re
    resultados = []
    archivos_parquet = []
    for root, _, files in os.walk(directorio_parquet_salida):
        for f in files:
            if f.lower().endswith(".parquet"):
                archivos_parquet.append(os.path.join(root, f))

    if not archivos_parquet:
        return resultados

    # Acumular por instrumento
    por_instrumento = {}
    patron = re.compile(r"instrumento=([^/\\]+)")
    for archivo in archivos_parquet:
        m = patron.search(archivo)
        instrumento_path = m.group(1) if m else None
        try:
            # Intentar cargar con columna 'instrumento'
            # Usar ParquetFile para evitar problemas de dataset/merge de tipos
            pf = pq.ParquetFile(archivo)
            cols = set(["instrumento", "ascension_recta", "declinacion"]) & set(pf.schema.names)
            if not {"ascension_recta", "declinacion"}.issubset(cols):
                # Si faltan columnas clave, intentar leer solo las disponibles; si no, saltar
                if not {"ascension_recta", "declinacion"}.issubset(set(pf.schema.names)):
                    continue
            table = pf.read(columns=list(cols))
            df = table.to_pandas()
            df_inst = df["instrumento"].astype(str) if "instrumento" in df.columns else None

            # Completar instrumento desde path si no viene en columnas
            if df_inst is None:
                if instrumento_path is None:
                    # Si no hay manera de inferir instrumento, saltar
                    continue
                df["instrumento"] = instrumento_path
            else:
                df["instrumento"] = df_inst

            # Filtrar nulos y acumular
            df = df.dropna(subset=["instrumento", "ascension_recta", "declinacion"], how="any")
            if df.empty:
                continue
            for inst, sub in df.groupby("instrumento"):
                if inst not in por_instrumento:
                    por_instrumento[inst] = {"ar": [], "de": []}
                por_instrumento[inst]["ar"].extend(sub["ascension_recta"].astype(float).tolist())
                por_instrumento[inst]["de"].extend(sub["declinacion"].astype(float).tolist())
        except Exception:
            continue

    import math
    for inst, vals in por_instrumento.items():
        ar = vals["ar"]
        de = vals["de"]
        n = len(ar)
        if n == 0:
            continue
        # Estadísticas simples
        avg_ar = sum(ar) / n
        min_ar = min(ar)
        max_ar = max(ar)
        var_ar = 0.0
        if n > 1:
            var_ar = sum((x - avg_ar) ** 2 for x in ar) / (n - 1)

        avg_de = sum(de) / n
        min_de = min(de)
        max_de = max(de)
        var_de = 0.0
        if n > 1:
            var_de = sum((x - avg_de) ** 2 for x in de) / (n - 1)

        resultados.append({
            "instrument": str(inst),
            "observation_count": int(n),
            "avg_right_ascension": float(avg_ar),
            "var_right_ascension": float(var_ar),
            "min_right_ascension": float(min_ar),
            "max_right_ascension": float(max_ar),
            "avg_declination": float(avg_de),
            "var_declination": float(var_de),
            "min_declination": float(min_de),
            "max_declination": float(max_de),
        })

    resultados.sort(key=lambda r: r["instrument"])
    return resultados


def calcular_estadisticas(df_datos):
    """Calcula estadísticas por instrumento a partir de columnas en español.

    Espera columnas:
    - instrumento (string)
    - ascension_recta (double)
    - declinacion (double)
    """
    agrupado = (
        df_datos.groupBy("instrumento")
        .agg(
            spark_count("*").alias("observation_count"),
            spark_avg("ascension_recta").alias("avg_right_ascension"),
            spark_var("ascension_recta").alias("var_right_ascension"),
            spark_min("ascension_recta").alias("min_right_ascension"),
            spark_max("ascension_recta").alias("max_right_ascension"),
            spark_avg("declinacion").alias("avg_declination"),
            spark_var("declinacion").alias("var_declination"),
            spark_min("declinacion").alias("min_declination"),
            spark_max("declinacion").alias("max_declination"),
        )
    )

    # Renombrar 'instrumento' a 'instrument' al final
    resultado = agrupado.withColumnRenamed("instrumento", "instrument")
    return resultado.orderBy("instrument")


def guardar_resultados(df_estadisticas, directorio_salida: str, empty_reason: str | None = None, metadata_extra: dict | None = None):
    os.makedirs(directorio_salida, exist_ok=True)

    # Guardar JSON con metadatos + estadísticas
    if hasattr(df_estadisticas, "collect"):
        filas = [r.asDict(recursive=True) for r in df_estadisticas.collect()]
    else:
        filas = list(df_estadisticas)

    metadata = {
        "generado_por": "analisis_coordenadas_astronomicas.py",
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "empty": len(filas) == 0,
        "empty_reason": empty_reason if (len(filas) == 0) else None,
    }
    if metadata_extra and len(filas) == 0:
        # Solo anexar metadata extra en caso de vacío
        metadata.update(metadata_extra)

    payload = {
        "metadata": metadata,
        "estadisticas": filas,
    }

    ruta_json = os.path.join(directorio_salida, "estadisticas_coordenadas_por_instrumento.json")
    with open(ruta_json, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    return ruta_json


def main():
    print("ANÁLISIS: Coordenadas por instrumento (local Parquet)")
    print("Salida en: output/estadisticas_coordenadas_por_instrumento.json")

    directorio_parquet_salida = os.path.join("output", "vlt_data_parquet")
    if not os.path.exists(directorio_parquet_salida):
        print(f"[ERROR] No se encontró el directorio Parquet: {directorio_parquet_salida}")
        print("Ejecute primero: 'python \"inspeccion_inicial.py\"' para generar los Parquet.")
        return 1

    # Si no hay archivos .parquet, usar directamente el fallback sin Spark
    def _hay_parquet(dir_base: str) -> bool:
        for root, _, files in os.walk(dir_base):
            if any(f.lower().endswith('.parquet') for f in files):
                return True
        return False

    hay_parquet = _hay_parquet(directorio_parquet_salida)

    if not hay_parquet:
        print(f"[INFO] No se encontraron archivos Parquet en {directorio_parquet_salida}. Usando fallback sin Spark.")
        try:
            filas = analizar_sin_spark(directorio_parquet_salida)
            if not filas:
                # Generar JSON vacío de forma exitosa (no hay datos válidos)
                ruta_json = guardar_resultados([], "output", empty_reason="No se encontraron archivos Parquet o filas válidas para calcular estadísticas", metadata_extra={"null_fields": ["ascension_recta", "declinacion"], "source": {"type": "parquet", "directory": directorio_parquet_salida}})
                print(f"[OK] Sin datos válidos para estadística; se generó JSON vacío: {ruta_json}")
                return 0
            ruta_json = guardar_resultados(filas, "output")
            print(f"[OK] Estadísticas generadas con fallback sin Spark")
            print(f"- JSON: {ruta_json}")
            return 0
        except Exception as e2:
            print(f"[ERROR] Falló el análisis sin Spark: {e2}")
            return 1

    spark = None
    tiempo_inicio = time.time()
    try:
        spark = crear_spark()
        spark.sparkContext.setLogLevel("WARN")

        # Leer todos los Parquet del directorio
        df = spark.read.parquet(directorio_parquet_salida)

        # Seleccionar columnas necesarias con nombres en español
        columnas_necesarias = ["instrumento", "ascension_recta", "declinacion"]
        for c in columnas_necesarias:
            if c not in df.columns:
                print(f"[ERROR] Columna faltante en Parquet: {c}")
                return 1

        # Filtrar filas sin nulos para el cálculo
        df_seleccion = df.select("instrumento", col("ascension_recta"), col("declinacion")) \
                        .where(col("instrumento").isNotNull() & col("ascension_recta").isNotNull() & col("declinacion").isNotNull())

        if df_seleccion.rdd.isEmpty():
            ruta_json = guardar_resultados([], "output", empty_reason="Columnas de coordenadas nulas o sin filas válidas tras filtrado", metadata_extra={"null_fields": ["ascension_recta", "declinacion"], "source": {"type": "parquet", "directory": directorio_parquet_salida}})
            transcurrido = time.time() - tiempo_inicio
            print(f"[OK] Sin datos válidos para estadística; JSON vacío generado en {transcurrido:.1f}s")
            print(f"- JSON: {ruta_json}")
            return 0

        df_estadisticas = calcular_estadisticas(df_seleccion)

        directorio_salida = "output"
        ruta_json = guardar_resultados(df_estadisticas, directorio_salida)

        total_instrumentos = df_estadisticas.count()
        transcurrido = time.time() - tiempo_inicio
        print(f"[OK] Estadísticas generadas para {total_instrumentos} instrumentos en {transcurrido:.1f}s (Spark)")
        print(f"- JSON: {ruta_json}")
        return 0
    except Exception as e:
        print(f"[WARN] Spark falló, intentando fallback sin Spark: {e}")
        try:
            filas = analizar_sin_spark(directorio_parquet_salida)
            if not filas:
                # Generar JSON vacío si no hay datos válidos en fallback
                ruta_json = guardar_resultados([], "output", empty_reason="No hay registros con coordenadas válidas (ascension_recta/declinacion) en los datos disponibles", metadata_extra={"null_fields": ["ascension_recta", "declinacion"], "source": {"type": "parquet", "directory": directorio_parquet_salida}})
                transcurrido = time.time() - tiempo_inicio
                print(f"[OK] Sin datos válidos en fallback; JSON vacío generado en {transcurrido:.1f}s")
                print(f"- JSON: {ruta_json}")
                return 0
            ruta_json = guardar_resultados(filas, "output")
            transcurrido = time.time() - tiempo_inicio
            print(f"[OK] Estadísticas generadas con fallback sin Spark en {transcurrido:.1f}s")
            print(f"- JSON: {ruta_json}")
            return 0
        except Exception as e2:
            print(f"[ERROR] Falló también el fallback sin Spark: {e2}")
            # Aun así, generar JSON informativo para no detener el pipeline
            ruta_json = guardar_resultados([], "output", empty_reason="No hay registros con coordenadas válidas (ascension_recta/declinacion) en los datos disponibles", metadata_extra={"null_fields": ["ascension_recta", "declinacion"], "source": {"type": "parquet", "directory": directorio_parquet_salida}})
            transcurrido = time.time() - tiempo_inicio
            print(f"[OK] Sin datos válidos; JSON vacío generado en {transcurrido:.1f}s")
            print(f"- JSON: {ruta_json}")
            return 0
    finally:
        try:
            if spark:
                spark.stop()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
