"""
Inspección y Optimización de Datos VLT - Versión en Español
Autor: Diego Campos Cardenas (RUT: 15077735-6)
Diplomado Data Engineering - USACH Módulo 6
"""

# ==================================================
# Historial de cambios
# 2025-08-16: Migración a I/O local para acelerar ejecución
# - Si el CSV no existe en data/, se descarga una sola vez desde S3 con boto3.
# - Escritura de Parquet local en output/vlt_data_parquet/ (sin S3).
# - Fallback con pandas escribe únicamente en local.
# Razón: evitar latencias y errores de compatibilidad al operar directo contra S3.
# ==================================================

import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum as spark_sum
from pyspark.sql.types import *
from config.configuracion_aws import obtener_configuracion_spark, CONFIG_S3 as S3_CONFIG, configurar_entorno_aws

class InspectorDatosVLT:
    """Inspector optimizado de datos VLT con nombres en español"""
    
    def __init__(self):
        self.spark = None
        self.df_automatico = None # Nombre del DataFrame con tipos automáticos
        self.df_optimizado = None # Nombre del DataFrame con tipos optimizados
        # Usar nombre dinámico según DV del RUT
        self.archivo_entrada = os.path.join("data", S3_CONFIG['SOURCE_FILE'])
        
    def inicializar_spark(self):# Inicializa Spark para el procesamiento de datos con el objetivo de optimizar el rendimiento de la operacion
        """Inicializa Spark"""
        # Configurar credenciales AWS en entorno SOLO para descargas con boto3.
        # Importante: NO inyectar configuración S3A en Spark local para evitar errores
        # de committers/cloud (p.ej., ClassNotFound: PathOutputCommitProtocol) al escribir Parquet local.
        configurar_entorno_aws()
        builder = (SparkSession.builder
                   .appName("VLT-InspeccionDatos")
                   .config("spark.sql.adaptive.enabled", "true")
                   .config("spark.sql.shuffle.partitions", "32")
                   .config("spark.default.parallelism", "32")
                   .config("spark.driver.memory", "6g")
                   .master("local[*]"))
        # Nota: Se omite la configuración de get_spark_config() (S3A, committers, etc.)
        # ya que esta etapa trabaja 100% en I/O local.
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN") # Configura el nivel de log a WARN para reducir la salida de logs innecesarios
        
    def cargar_e_inspeccionar(self):# Carga datos y realiza inspección inicial
        """Verifica/descarga el CSV localmente (sin leerlo aún con Spark)."""
        print("PASO 1: Verificación de datos de entrada")
        if not os.path.exists(self.archivo_entrada):
            # Descarga controlada del CSV a data/ (única vez), evitando lectura remota con Spark
            import boto3
            os.makedirs(os.path.dirname(self.archivo_entrada), exist_ok=True)
            bucket = S3_CONFIG['SOURCE_BUCKET']
            key = S3_CONFIG['SOURCE_FILE']
            print(f"Archivo local no encontrado. Descargando desde s3://{bucket}/{key} a {self.archivo_entrada}...")
            configurar_entorno_aws()
            s3 = boto3.client('s3', region_name=S3_CONFIG['REGION'])
            s3.download_file(bucket, key, self.archivo_entrada)
            print("Descarga completada.")
        else:
            tamaño = os.path.getsize(self.archivo_entrada) / (1024*1024)
            print(f"Archivo encontrado: {self.archivo_entrada} ({tamaño:.1f} MB)")
        return True
        
    def definir_esquema_optimizado(self):
        """Define esquema optimizado"""
        print("\nPASO 2: Esquema optimizado")
        
        # Esquema optimizado basado en dominio VLT
        # Un esquema sirve para definir el tipo de datos de cada columna del DataFrame
        esquema_optimizado = StructType([ # Diccionario de tipos de datos que se van a usar en el esquema optimizado
            # Identificadores y texto
            StructField("objeto", StringType(), True), # StructField sirve para definir el nombre de la columna y el tipo de datos
            StructField("ascension_recta", DoubleType(), True),
            StructField("declinacion", DoubleType(), True),
            StructField("timestamp_obs", TimestampType(), True),
            StructField("id_programa", IntegerType(), True),
            StructField("investigadores", StringType(), True),
            StructField("modo_obs", StringType(), True),
            StructField("titulo", StringType(), True),
            StructField("tipo_programa", StringType(), True),
            StructField("instrumento", StringType(), True),
            StructField("categoria", StringType(), True),
            StructField("tipo_obs", StringType(), True),
            StructField("naturaleza_obs", StringType(), True),
            StructField("id_dataset", StringType(), True),
            StructField("archivo_obs", StringType(), True),
            StructField("fecha_liberacion", TimestampType(), True),
            StructField("nombre_obs", StringType(), True),
            StructField("id_obs", IntegerType(), True),
            StructField("id_template", IntegerType(), True),
            StructField("inicio_template", TimestampType(), True),
            StructField("tiempo_exposicion", DoubleType(), True),
            StructField("lambda_min_filtro", DoubleType(), True),
            StructField("lambda_max_filtro", DoubleType(), True),
            StructField("filtro", StringType(), True),
            StructField("grism", StringType(), True),
            StructField("grating", StringType(), True),
            StructField("slit", StringType(), True),
            StructField("mjd_obs", DoubleType(), True),
            StructField("airmass", DoubleType(), True),
            StructField("seeing", DoubleType(), True),
            StructField("distancia", DoubleType(), True),
            StructField("posicion", DoubleType(), True)
        ])


        
        
        # Recargar con esquema optimizado (una sola lectura)
        tiempo_inicio = time.time()
        self.df_optimizado = self.spark.read \
            .option("header", "false") \
            .schema(esquema_optimizado) \
            .csv(self.archivo_entrada)
            # spark.read es el metodo que se encarga de leer el archivo csv
            # .option("header", "false") : Indica que el archivo no tiene encabezado. cuando es true, el archivo tiene encabezado
            # .schema(esquema_optimizado) : Indica el esquema que se va a usar para leer el archivo csv
            # .csv(self.archivo_entrada) : Indica el archivo csv que se va a leer

        # Si Spark ya aplicó los nombres del esquema, no es necesario renombrar
        # En caso de que aparezcan columnas _c0, _c1, ... las renombramos condicionalmente
        if self.df_optimizado.columns and self.df_optimizado.columns[0].startswith("_c"):
            nombres_columnas = [campo.name for campo in esquema_optimizado.fields]
            for i, nombre in enumerate(nombres_columnas):
                if i < len(self.df_optimizado.columns):
                    self.df_optimizado = self.df_optimizado.withColumnRenamed(f"_c{i}", nombre)

        # Materializar y reutilizar conteo
        self.df_optimizado = self.df_optimizado.cache()
        self.total_registros = self.df_optimizado.count()
        tiempo_carga = time.time() - tiempo_inicio
        print(f"Cargados: {self.total_registros:,} registros con esquema optimizado ({tiempo_carga:.1f}s)")
        return True
        
    def analizar_nulos(self):
        """Analiza valores nulos"""
        print("\nPASO 3: Análisis de nulos")
        
        # Cálculo vectorizado de nulos en un solo job
        total_registros = self.total_registros
        exprs = [spark_sum(when(col(c).isNull(), 1).otherwise(0)).alias(c) for c in self.df_optimizado.columns]
        nulls_row = self.df_optimizado.agg(*exprs).collect()[0]

        analisis_nulos = []
        for c in self.df_optimizado.columns:
            conteo_nulos = nulls_row[c]
            conteo_no_nulos = total_registros - conteo_nulos
            completitud = (conteo_no_nulos / total_registros) * 100 if total_registros else 0
            analisis_nulos.append({
                'columna': c,
                'conteo_no_nulos': int(conteo_no_nulos),
                'conteo_nulos': int(conteo_nulos),
                'porcentaje_completitud': round(completitud, 1)
            })
        
        # Mostrar solo columnas con nulos significativos
        print("Columnas con valores nulos:")
        for item in analisis_nulos:
            if item['conteo_nulos'] > 0:
                print(f"  {item['columna']}: {item['porcentaje_completitud']}% completo")
        
        return analisis_nulos
        
    def guardar_parquet(self):
        """Guarda datos en formato Parquet particionado"""
        print("\nPASO 4: Guardado en Parquet")
        
        tiempo_inicio = time.time()
        directorio_parquet = os.path.join("output", "vlt_data_parquet")  # Salida local
        # Asegurar directorio base local (Spark lo crea al escribir, pero para claridad)
        os.makedirs("output", exist_ok=True)
        
        # En Windows, evitar dependencia de winutils forzando la ruta de pyarrow (sin Spark)
        if os.name == "nt":
            try:
                import pyarrow as pa
                import pyarrow.parquet as pq
                import pandas as pd
            except Exception as imp_err:
                print(f"No se pudo cargar pyarrow/pandas en Windows: {imp_err}")
            else:
                print("Windows detectado: usando fallback Parquet con pyarrow para evitar dependencia de winutils...")
                out_dir = directorio_parquet
                os.makedirs(out_dir, exist_ok=True)

                columnas = self.df_optimizado.columns
                df_min = self.df_optimizado.select(*columnas)

                buffers = {}
                batch_size = 20000
                escritos = 0

                def flush_instrument(inst, rows):
                    nonlocal escritos
                    if not rows:
                        return
                    dfp = pd.DataFrame(rows, columns=columnas)
                    inst_str = 'UNKNOWN' if inst is None else str(inst)
                    subdir = os.path.join(out_dir, f"instrumento={inst_str}")
                    os.makedirs(subdir, exist_ok=True)
                    file_path = os.path.join(subdir, f"part-{int(time.time()*1000)}.parquet")
                    table = pa.Table.from_pandas(dfp, preserve_index=False)
                    pq.write_table(table, file_path, compression="snappy")
                    escritos += len(rows)

                try:
                    # Iterar filas locales y acumular por instrumento sin descartar nulos
                    for row in df_min.toLocalIterator():
                        inst = row[columnas.index('instrumento')] if 'instrumento' in columnas else 'UNKNOWN'
                        # Construir fila completa en el mismo orden de columnas, preservando None
                        fila = [row[i] for i in range(len(columnas))]
                        buf = buffers.setdefault(inst, [])
                        buf.append(fila)
                        if len(buf) >= batch_size:
                            flush_instrument(inst, buf)
                            buffers[inst] = []
                    # Flush restante
                    for inst, buf in buffers.items():
                        flush_instrument(inst, buf)
                except Exception as it_err:
                    print(f"Error durante iteración local en Windows: {it_err}")
                    return False

                if escritos == 0:
                    print("Fallback Windows no escribió filas.")
                    return False
                tiempo_guardado = time.time() - tiempo_inicio
                print(f"Fallback Windows exitoso en {out_dir} - filas escritas: {escritos} ({tiempo_guardado:.1f}s)")
                return True
        
        try:
            # Intentar guardado con Spark (evitar skew en repartition por clave)
            # Reparticionar por la clave de partición para evitar doble shuffle
            df_para_escritura = self.df_optimizado.repartition("instrumento")
            df_para_escritura.write \
                .mode("overwrite") \
                .option("compression", "snappy") \
                .option("maxRecordsPerFile", 500000) \
                .partitionBy("instrumento") \
                .parquet(directorio_parquet)

            tiempo_guardado = time.time() - tiempo_inicio
            print(f"Guardado exitoso en {directorio_parquet} ({tiempo_guardado:.1f}s)")
            return True
            # .mode("overwrite") : Indica que si el archivo ya existe, se sobreescribe
            # .partitionBy("instrumento") : Indica que se va a particionar por instrumento
            # .parquet(directorio_parquet) : Indica que se va a guardar en formato parquet
            
        except Exception as e:
            print("Error en escritura particionada, intentando estrategia alternativa...")
            print(f"Detalle: {e}")
            try:
                # Estrategia alternativa: menos particiones y sin partitionBy
                alt_dir = directorio_parquet
                self.df_optimizado.coalesce(8).write \
                    .mode("overwrite") \
                    .option("compression", "snappy") \
                    .parquet(alt_dir)
                tiempo_guardado = time.time() - tiempo_inicio
                print(f"Guardado alternativo exitoso en {alt_dir} ({tiempo_guardado:.1f}s)")
                return True
            except Exception as e2:
                print(f"Fallo también la estrategia alternativa: {e2}")
                # Fallback final: escritura sin Spark usando pyarrow en lotes por instrumento
                try:
                    import pyarrow as pa
                    import pyarrow.parquet as pq
                    import pandas as pd
                except Exception as imp_err:
                    print(f"No se pudo cargar pyarrow/pandas para fallback final: {imp_err}")
                    return False

                print("Intentando fallback final: escritura Parquet con pyarrow (sin Spark)...")
                alt_dir = directorio_parquet
                os.makedirs(alt_dir, exist_ok=True)

                # Esquema mínimo necesario y procesamiento en lotes
                columnas = ["instrumento", "ascension_recta", "declinacion"]
                df_min = self.df_optimizado.select(*columnas)

                buffers = {}
                batch_size = 100_000
                escritos = 0

                def flush_instrument(inst, rows):
                    nonlocal escritos
                    if not rows:
                        return
                    dfp = pd.DataFrame(rows, columns=columnas)
                    # Carpeta por instrumento estilo partitioning
                    subdir = os.path.join(alt_dir, f"instrumento={str(inst)}")
                    os.makedirs(subdir, exist_ok=True)
                    # Nombre de archivo incremental
                    file_path = os.path.join(subdir, f"part-{int(time.time()*1000)}.parquet")
                    table = pa.Table.from_pandas(dfp, preserve_index=False)
                    pq.write_table(table, file_path, compression="snappy")
                    escritos += len(rows)

                try:
                    for row in df_min.toLocalIterator():
                        inst = row[0]
                        ar = row[1]
                        de = row[2]
                        if inst is None or ar is None or de is None:
                            continue
                        buf = buffers.setdefault(inst, [])
                        buf.append([inst, float(ar), float(de)])
                        if len(buf) >= batch_size:
                            flush_instrument(inst, buf)
                            buffers[inst] = []
                    # Flush restante
                    for inst, buf in buffers.items():
                        flush_instrument(inst, buf)
                except Exception as it_err:
                    print(f"Error durante iteración local para fallback final: {it_err}")
                    return False

                if escritos == 0:
                    print("Fallback final no escribió filas.")
                    return False
                tiempo_guardado = time.time() - tiempo_inicio
                print(f"Fallback final exitoso en {alt_dir} - filas escritas: {escritos} ({tiempo_guardado:.1f}s)")
                return True
            
    def generar_reportes(self, analisis_nulos):
        """Genera reportes finales"""
        print("\nPASO 5: Generación de reportes")
        
        directorio_salida = "output"
        os.makedirs(directorio_salida, exist_ok=True)
        
        # Reporte de esquema
        archivo_esquema = os.path.join(directorio_salida, "reporte_optimizacion_esquema.txt")
        with open(archivo_esquema, 'w', encoding='utf-8') as f:
            f.write("REPORTE DE OPTIMIZACIÓN DE ESQUEMA VLT\n")
            f.write("="*50 + "\n\n")
            f.write("Esquema optimizado aplicado con tipos justificados:\n")
            f.write("- Strings: Identificadores y texto libre\n")
            f.write("- Integers: IDs numéricos\n")
            f.write("- Doubles: Coordenadas y mediciones físicas\n")
            f.write("- Timestamps: Fechas y tiempos\n\n")
            
            for campo in self.df_optimizado.schema.fields:
                f.write(f"{campo.name}: {campo.dataType}\n")
        
        # Reporte de inspección
        archivo_inspeccion = os.path.join(directorio_salida, "reporte_inspeccion_datos.txt")
        with open(archivo_inspeccion, 'w', encoding='utf-8') as f:
            f.write("REPORTE DE INSPECCIÓN DE DATOS VLT\n")
            f.write("="*40 + "\n\n")
            f.write(f"Total de registros: {self.total_registros:,}\n")
            f.write(f"Total de columnas: {len(self.df_optimizado.columns)}\n\n")
            f.write("ANÁLISIS DE COMPLETITUD:\n")
            
            for item in analisis_nulos:
                f.write(f"{item['columna']}: {item['porcentaje_completitud']}% completo\n")
        
        print(f"Reportes generados en {directorio_salida}/")
        
    def ejecutar_inspeccion_completa(self):
        """Ejecuta inspección completa"""
        print("INSPECCIÓN Y OPTIMIZACIÓN DE DATOS VLT")
        print("Autor: Diego Campos Cardenas (RUT: 15077735-6)")
        print("="*50)
        
        tiempo_total_inicio = time.time()
        
        try:
            self.inicializar_spark()
            
            if not self.cargar_e_inspeccionar():
                return False
                
            self.definir_esquema_optimizado()
            analisis_nulos = self.analizar_nulos()
            exito_parquet = self.guardar_parquet()
            if not exito_parquet:
                raise RuntimeError("No se pudo guardar Parquet con ninguna estrategia")
            self.generar_reportes(analisis_nulos)
            
            tiempo_total = time.time() - tiempo_total_inicio
            print(f"\nPROCESO COMPLETADO ({tiempo_total:.1f}s)")
            return True
            
        except Exception as e:
            print(f"ERROR: {e}")
            return False
            
        finally:
            if self.spark:
                self.spark.stop()

def main():
    inspector = InspectorDatosVLT()
    exito = inspector.ejecutar_inspeccion_completa()
    return 0 if exito else 1

if __name__ == "__main__":
    exit(main())
