"""
Descarga de datos VLT desde AWS S3 (versión en español)
Diplomado Data Engineering USACH - Módulo 6
"""

import boto3  # Cliente S3
from botocore.exceptions import ClientError  # Manejo de errores S3
import sys  # Para agregar rutas de módulos (config)
import os  # Operaciones de sistema de archivos

# Añadir el directorio config al path para importar el módulo en español
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'config'))

# Configuración AWS en español
from configuracion_aws import CONFIG_S3 as S3_CONFIG, validate_credentials

# Utilidades: usar alias en español para el código local
from utils import (
    ensure_directory as asegurar_directorio,
    get_file_size_mb as obtener_tamano_mb,
    log_processing_step as registrar_paso,
    ProcessingMetrics as MetricasProcesamiento,
)

def descargar_datos_vlt(ruta_archivo_local: str = os.path.join("data", S3_CONFIG['SOURCE_FILE'])) -> bool:
    """Descarga el archivo de datos VLT desde S3 con validación y progreso.

    Args:
        ruta_archivo_local: Ruta local donde guardar el archivo descargado.

    Returns:
        True si la descarga fue exitosa; False en caso contrario.
    """
    metricas = MetricasProcesamiento()
    metricas.start_processing()

    try:
        # Validar credenciales
        registrar_paso("VALIDACIÓN", "Verificando credenciales AWS...")
        if not validate_credentials():
            return False

        # Crear directorio de datos
        directorio_datos = os.path.dirname(ruta_archivo_local)
        asegurar_directorio(directorio_datos)

        # Configurar cliente S3
        cliente_s3 = boto3.client('s3', region_name=S3_CONFIG['REGION'])

        bucket_origen = S3_CONFIG['SOURCE_BUCKET']
        archivo_origen = S3_CONFIG['SOURCE_FILE']

        registrar_paso("DESCARGA", f"Iniciando descarga desde s3://{bucket_origen}/{archivo_origen}")

        # Verificar si el archivo ya existe
        if os.path.exists(ruta_archivo_local):
            tamano_existente_mb = obtener_tamano_mb(ruta_archivo_local)
            registrar_paso("INFO", f"Archivo existente encontrado: {tamano_existente_mb:.2f} MB")

            # Verificar tamaño en S3
            try:
                respuesta_head = cliente_s3.head_object(Bucket=bucket_origen, Key=archivo_origen)
                tamano_s3_mb = respuesta_head['ContentLength'] / (1024 * 1024)

                if abs(tamano_existente_mb - tamano_s3_mb) < 0.1:  # Diferencia < 0.1 MB
                    registrar_paso("SKIP", "Archivo ya descargado y verificado")
                    metricas.end_processing()
                    return True
            except ClientError:
                pass

        # Obtener información del archivo en S3
        try:
            respuesta_head = cliente_s3.head_object(Bucket=bucket_origen, Key=archivo_origen)
            tamano_bytes = respuesta_head['ContentLength']
            tamano_mb = tamano_bytes / (1024 * 1024)
            registrar_paso("INFO", f"Tamaño del archivo: {tamano_mb:.2f} MB")
        except ClientError as e:
            registrar_paso("ERROR", f"Archivo no encontrado en S3: {e}")
            return False

        # Descargar archivo usando streaming
        registrar_paso("DESCARGA", "Descargando archivo...")

        respuesta_get = cliente_s3.get_object(Bucket=bucket_origen, Key=archivo_origen)

        with open(ruta_archivo_local, 'wb') as archivo:
            tamano_bloque = 8192  # 8 KB
            descargado = 0

            for bloque in respuesta_get['Body'].iter_chunks(chunk_size=tamano_bloque):
                if bloque:
                    archivo.write(bloque)
                    descargado += len(bloque)

                    # Mostrar progreso cada 50 MB
                    if descargado % (50 * 1024 * 1024) == 0:
                        progreso = (descargado / tamano_bytes) * 100
                        registrar_paso("PROGRESO", f"{progreso:.1f}% ({descargado / (1024*1024):.1f} MB)")

        # Verificar descarga
        if os.path.exists(ruta_archivo_local):
            tamano_local = os.path.getsize(ruta_archivo_local)
            tamano_local_mb = tamano_local / (1024 * 1024)

            if tamano_local == tamano_bytes:
                registrar_paso("ÉXITO", f"Descarga completada: {tamano_local_mb:.2f} MB")
                metricas.add_file(ruta_archivo_local)
                metricas.end_processing()
                return True
            else:
                registrar_paso("ERROR", "Tamaños no coinciden - descarga incompleta")
                return False
        else:
            registrar_paso("ERROR", "Archivo local no fue creado")
            return False

    except ClientError as e:
        codigo_error = e.response['Error']['Code']
        if codigo_error == '403':
            registrar_paso("ERROR", "Acceso denegado - verificar credenciales AWS")
        elif codigo_error == '404':
            registrar_paso("ERROR", f"Archivo no encontrado: {archivo_origen}")
        else:
            registrar_paso("ERROR", f"Error AWS: {e}")
        return False

    except Exception as e:
        registrar_paso("ERROR", f"Error inesperado: {e}")
        return False


def main():
    """Punto de entrada para ejecutar la descarga desde la consola."""
    print("=== DESCARGA DE DATOS VLT DESDE S3 ===")
    print("Diplomado Data Engineering USACH - Módulo 6")
    print()

    # Usar siempre el nombre dinámico derivado del archivo fuente en S3
    archivo_local = os.path.join("data", S3_CONFIG['SOURCE_FILE'])

    exito = descargar_datos_vlt(archivo_local)

    if exito:
        print("\nDescarga completada exitosamente")
        print(f"Archivo disponible en: {archivo_local}")
        print("Listo para procesamiento con Spark")
    else:
        print("\nError en la descarga")
        print("Verificar credenciales AWS Academy y conexion")


if __name__ == "__main__":
    main()
