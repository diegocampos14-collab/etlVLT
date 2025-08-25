"""
Configuración AWS para el procesamiento de datos VLT (versión en español)
Diplomado Data Engineering USACH - Módulo 6

IMPORTANTE: Actualizar las credenciales desde AWS Academy Learner Lab
Las credenciales son temporales y deben renovarse regularmente.
"""

import os

# Credenciales AWS Academy (cargadas desde variables de entorno)
# El script buscará las variables de entorno:
# AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
CREDENCIALES_AWS = {
    'AWS_ACCESS_KEY_ID': os.getenv('AWS_ACCESS_KEY_ID'),
    'AWS_SECRET_ACCESS_KEY': os.getenv('AWS_SECRET_ACCESS_KEY'),
    'AWS_SESSION_TOKEN': os.getenv('AWS_SESSION_TOKEN')
}


def _calcular_nombre_fuente(bucket_destino: str) -> str:
    """
    Calcula el nombre del archivo fuente en S3 según el dígito verificador del RUT.
    - Usa la variable de entorno AWS_RUT_DV si está definida (e.g., '6' o 'K')
    - Si no, intenta parsear el DV desde el nombre del bucket destino, asumiendo patrón '<rut>-<dv>-...'
    - DV 'K' corresponde a 10
    - Formato final: vlt_observations_XXX.csv (XXX con 3 dígitos, con ceros a la izquierda)
    """
    dv_entorno = os.getenv('AWS_RUT_DV', '').strip().upper()
    dv = dv_entorno
    if not dv:
        try:
            partes = bucket_destino.split('-')
            if len(partes) >= 2:
                dv = partes[1].upper()
        except Exception:
            dv = ''

# Configuración S3
CONFIG_S3 = {
    'REGION': 'us-east-1',
    'SOURCE_BUCKET': 'paranal-data-engineering-2024',
    'TARGET_BUCKET': '15077735-6-dpl-stg-s3',
    'SOURCE_FILE': 'vlt_observations_000.csv'
}

# Configuración Spark para AWS, la cual se encarga de la lectura y escritura de datos en S3
CONFIGURACION_SPARK_AWS = {
    'spark.hadoop.fs.s3a.aws.credentials.provider': 'org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider',
    'spark.hadoop.fs.s3a.impl': 'org.apache.hadoop.fs.s3a.S3AFileSystem',
    'spark.jars.packages': 'org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262',
    'spark.hadoop.fs.s3a.fast.upload': 'true',
    'spark.hadoop.fs.s3a.connection.maximum': '200',
    'spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version': '2',
    'spark.hadoop.fs.s3a.committer.name': 'directory',
    'spark.sql.sources.commitProtocolClass': 'org.apache.spark.internal.io.cloud.PathOutputCommitProtocol',
    'spark.hadoop.fs.s3a.committer.staging.conflict-mode': 'replace',
    'spark.hadoop.fs.s3a.fast.upload.buffer': 'array',
    'spark.sql.files.maxPartitionBytes': '134217728',  # 128 MB
    'spark.sql.parquet.filterPushdown': 'true',
    'spark.sql.parquet.compression.codec': 'snappy',
    'spark.sql.parquet.outputTimestampType': 'TIMESTAMP_MILLIS'
}


def configurar_entorno_aws():
    """
    Configura las variables de entorno AWS para boto3 y Spark
    """
    for key, value in CREDENCIALES_AWS.items():
        os.environ[key] = value
    print("Credenciales AWS configuradas en variables de entorno")


def obtener_configuracion_spark():
    """
    Retorna la configuración de Spark con credenciales AWS
    """
    config = CONFIGURACION_SPARK_AWS.copy()
    config.update({
        'spark.hadoop.fs.s3a.access.key': CREDENCIALES_AWS['AWS_ACCESS_KEY_ID'],
        'spark.hadoop.fs.s3a.secret.key': CREDENCIALES_AWS['AWS_SECRET_ACCESS_KEY'],
        'spark.hadoop.fs.s3a.session.token': CREDENCIALES_AWS['AWS_SESSION_TOKEN']
    })
    return config


def validar_credenciales():
    """
    Valida que las credenciales AWS estén configuradas
    """
    import boto3
    from botocore.exceptions import ClientError

    try:
        configurar_entorno_aws()
        cliente_s3 = boto3.client('s3', region_name=CONFIG_S3['REGION'])

        cliente_s3.head_bucket(Bucket=CONFIG_S3['SOURCE_BUCKET'])
        print(f"Acceso exitoso a bucket fuente: {CONFIG_S3['SOURCE_BUCKET']}")

        cliente_s3.head_bucket(Bucket=CONFIG_S3['TARGET_BUCKET'])
        print(f"Acceso exitoso a bucket destino: {CONFIG_S3['TARGET_BUCKET']}")

        return True

    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '403':
            print("Error 403: Credenciales expiradas o sin permisos")
            print("Solución: Renovar credenciales en AWS Academy Learner Lab")
        elif error_code == '404':
            print("Error 404: Bucket no encontrado")
        else:
            print(f"Error AWS: {e}")
        return False

    except Exception as e:
        print(f"Error de configuración: {e}")
        return False


if __name__ == "__main__":
    print("=== Validación de Configuración AWS ===")
    validar_credenciales()

# Alias de compatibilidad hacia atrás (por si quedan importaciones antiguas)
AWS_CREDENTIALS = CREDENCIALES_AWS
S3_CONFIG = CONFIG_S3
SPARK_AWS_CONFIG = CONFIGURACION_SPARK_AWS
set_aws_environment = configurar_entorno_aws
get_spark_config = obtener_configuracion_spark
validate_credentials = validar_credenciales
