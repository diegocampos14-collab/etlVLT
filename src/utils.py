"""
Utilidades comunes para el procesamiento de datos VLT
Diplomado Data Engineering USACH - Módulo 6
"""

import os
import pandas as pd
from typing import List, Tuple

# Esquema de datos VLT (35 columnas)
ESQUEMA_VLT = [
    "object", "ra", "dec", "u", "g", "r", "i", "z", "y", "j", "h", "k",
    "w1", "w2", "w3", "w4", "irac1", "irac2", "irac3", "irac4",
    "mips24", "mips70", "mips160", "pacs70", "pacs100", "pacs160",
    "spire250", "spire350", "spire500", "exposition_time",
    "filter_lambda_min", "filter_lambda_max", "obs_mjd", "airmass", "seeing"
]

# Columnas que deben convertirse a float
COLUMNAS_FLOAT = [
    "exposition_time", "filter_lambda_min", "filter_lambda_max", 
    "obs_mjd", "airmass", "seeing"
]

def asegurar_directorio(ruta: str) -> None:
    """Crea un directorio si no existe.

    Args:
        ruta: Ruta del directorio a crear
    """
    if not os.path.exists(ruta):
        os.makedirs(ruta)
        print(f"Directorio creado: {ruta}")

def obtener_tamano_mb(ruta_archivo: str) -> float:
    """Obtiene el tamaño de un archivo en MB.

    Args:
        ruta_archivo: Ruta del archivo

    Returns:
        Tamaño en MB
    """
    if os.path.exists(ruta_archivo):
        return os.path.getsize(ruta_archivo) / (1024 * 1024)
    return 0.0

def validar_estructura_csv(ruta_archivo: str, columnas_esperadas: int = 35) -> bool:
    """Valida la estructura básica del archivo CSV.

    Args:
        ruta_archivo: Ruta del archivo CSV
        columnas_esperadas: Número esperado de columnas

    Returns:
        True si la estructura es válida
    """
    try:
        # Leer solo la primera fila para validar estructura
        muestra = pd.read_csv(ruta_archivo, nrows=1, header=None)

        if len(muestra.columns) == columnas_esperadas:
            print(f"Estructura CSV valida: {len(muestra.columns)} columnas")
            return True
        else:
            print(f"Estructura CSV invalida: {len(muestra.columns)} columnas (esperadas: {columnas_esperadas})")
            return False

    except Exception as e:
        print(f"Error validando CSV: {e}")
        return False

def obtener_resumen_procesamiento(total_filas: int, chunks_procesados: int,
                                  tamano_entrada_mb: float, tamano_salida_mb: float) -> str:
    """Genera un resumen del procesamiento.

    Args:
        total_filas: Total de filas procesadas
        chunks_procesados: Número de chunks procesados
        tamano_entrada_mb: Tamaño de entrada en MB
        tamano_salida_mb: Tamaño de salida en MB

    Returns:
        String con el resumen formateado
    """
    ratio_compresion = tamano_entrada_mb / tamano_salida_mb if tamano_salida_mb > 0 else 0

    resumen = f"""
=== RESUMEN DE PROCESAMIENTO ===
📊 Filas procesadas: {total_filas:,}
📦 Chunks generados: {chunks_procesados}
📥 Tamaño entrada: {tamano_entrada_mb:.2f} MB
📤 Tamaño salida: {tamano_salida_mb:.2f} MB
🗜️ Ratio compresión: {ratio_compresion:.2f}x
✅ Estado: COMPLETADO
"""
    return resumen

def registrar_paso_procesamiento(paso: str, mensaje: str) -> None:
    """Registra un paso del procesamiento con formato consistente.

    Args:
        paso: Nombre del paso
        mensaje: Mensaje a registrar
    """
    print(f"[{paso}] {mensaje}")

class MetricasProcesamiento:
    """Clase para trackear métricas del procesamiento."""

    def __init__(self):
        self.start_time = None
        self.end_time = None
        self.rows_processed = 0
        self.chunks_created = 0
        self.files_generated = []

    def iniciar_procesamiento(self):
        """Inicia el tracking de tiempo"""
        import time
        self.start_time = time.time()
        registrar_paso_procesamiento("INICIO", "Procesamiento iniciado")

    def finalizar_procesamiento(self):
        """Finaliza el tracking de tiempo"""
        import time
        self.end_time = time.time()
        duration = self.end_time - self.start_time
        registrar_paso_procesamiento("FIN", f"Procesamiento completado en {duration:.2f} segundos")

    def agregar_filas(self, cantidad: int):
        """Añade filas procesadas al contador"""
        self.rows_processed += cantidad

    def agregar_chunk(self):
        """Incrementa el contador de chunks"""
        self.chunks_created += 1

    def agregar_archivo(self, ruta_archivo: str):
        """Añade un archivo generado a la lista"""
        self.files_generated.append(ruta_archivo)

    def obtener_resumen(self) -> str:
        """Retorna un resumen de las métricas"""
        duration = (self.end_time - self.start_time) if self.end_time and self.start_time else 0

        return f"""
=== MÉTRICAS DE PROCESAMIENTO ===
⏱️ Duración: {duration:.2f} segundos
📊 Filas procesadas: {self.rows_processed:,}
📦 Chunks creados: {self.chunks_created}
📁 Archivos generados: {len(self.files_generated)}
🚀 Velocidad: {self.rows_processed/duration:.0f} filas/segundo
"""

# Aliases de compatibilidad hacia atrás (mantener importaciones existentes)
VLT_SCHEMA = ESQUEMA_VLT
FLOAT_COLUMNS = COLUMNAS_FLOAT
ensure_directory = asegurar_directorio
get_file_size_mb = obtener_tamano_mb
validate_csv_structure = validar_estructura_csv
get_processing_summary = obtener_resumen_procesamiento
log_processing_step = registrar_paso_procesamiento
ProcessingMetrics = MetricasProcesamiento

# Alias de métodos (compatibilidad hacia atrás)
MetricasProcesamiento.start_processing = MetricasProcesamiento.iniciar_procesamiento
MetricasProcesamiento.end_processing = MetricasProcesamiento.finalizar_procesamiento
MetricasProcesamiento.add_rows = MetricasProcesamiento.agregar_filas
MetricasProcesamiento.add_chunk = MetricasProcesamiento.agregar_chunk
MetricasProcesamiento.add_file = MetricasProcesamiento.agregar_archivo
MetricasProcesamiento.get_summary = MetricasProcesamiento.obtener_resumen
