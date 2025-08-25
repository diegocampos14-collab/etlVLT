"""
Pipeline de Ejecución Completo VLT
Autor: Diego Campos Cardenas (RUT: 15077735-6)
Diplomado Data Engineering - USACH Módulo 6
"""

# ==================================================
# Historial de cambios
# 2025-08-16: Refactor a I/O local del pipeline
# - Se eliminan dependencias de S3 (boto3) y chequeos de Parquet en S3.
# - La Etapa 1 descargará el CSV si falta y generará Parquet local.
# - Ajuste de verificación de archivos y lista de salidas esperadas a local.
# ==================================================

import os
import sys
import time
import subprocess
import sys

# Importar configuración para usar el nombre dinámico del CSV
sys.path.append(os.path.join(os.path.dirname(__file__), 'config'))
from config.configuracion_aws import CONFIG_S3 as S3_CONFIG

def ejecutar_script(nombre_script, descripcion):
    """Ejecuta un script y maneja errores"""
    print(f"\n{'='*60}")
    print(f"EJECUTANDO: {descripcion}")
    print(f"Script: {nombre_script}")
    print(f"{'='*60}")
    
    tiempo_inicio = time.time()
    
    try:
        resultado = subprocess.run([sys.executable, nombre_script], 
                                 capture_output=True, 
                                 text=True, 
                                 encoding='utf-8',
                                 errors='replace')
        
        tiempo_ejecucion = time.time() - tiempo_inicio
        
        def safe_print_block(label, text):
            if not text:
                return
            print(label)
            try:
                print(text)
            except UnicodeEncodeError:
                # Fallback para Windows: escribir bytes con reemplazo de caracteres
                try:
                    sys.stdout.buffer.write(text.encode('utf-8', 'replace'))
                    sys.stdout.buffer.write(b"\n")
                except Exception:
                    pass

        if resultado.returncode == 0:
            print(f"[OK] COMPLETADO EXITOSAMENTE ({tiempo_ejecucion:.1f}s)")
            safe_print_block("\nSalida:", resultado.stdout)
            return True
        else:
            print(f"[ERROR] FALLO ({tiempo_ejecucion:.1f}s)")
            safe_print_block("Error:", resultado.stderr)
            return False
            
    except Exception as e:
        tiempo_ejecucion = time.time() - tiempo_inicio
        print(f"[ERROR] EXCEPCION ({tiempo_ejecucion:.1f}s): {e}")
        return False

def verificar_archivos():
    """Verifica que existan los archivos necesarios"""
    archivos_requeridos = [
        "inspeccion_inicial.py",
        "analisis_coordenadas_astronomicas.py", 
        "exploracion_analitica.py"
    ]
    
    print("VERIFICANDO ARCHIVOS REQUERIDOS:")
    todos_existen = True
    
    for archivo in archivos_requeridos:
        if os.path.exists(archivo):
            tamaño = os.path.getsize(archivo) / 1024
            print(f"[OK] {archivo} ({tamaño:.1f} KB)")
            
        else:
            print(f"[FALTA] {archivo} - NO ENCONTRADO")
            todos_existen = False
    
    # Verificar datos de entrada (si falta, se descargará en la Etapa 1)
    archivo_datos = os.path.join("data", S3_CONFIG['SOURCE_FILE'])
    if os.path.exists(archivo_datos):
        tamaño = os.path.getsize(archivo_datos) / (1024*1024)
        print(f"[OK] {archivo_datos} ({tamaño:.1f} MB)")
    else:
        print(f"[INFO] {archivo_datos} no está local. Se descargará desde S3 en la Etapa 1 si es necesario.")
    
    return todos_existen

def main():
    """Función principal del pipeline"""
    print("PIPELINE COMPLETO VLT - PROCESAMIENTO DE DATOS ASTRONÓMICOS")
    print("Autor: Diego Campos Cardenas (RUT: 15077735-6)")
    print("Diplomado Data Engineering - USACH Módulo 6")
    print("="*70)
    
    tiempo_total_inicio = time.time()
    
    # Verificar archivos
    if not verificar_archivos():
        print("\nFALTAN ARCHIVOS REQUERIDOS - ABORTANDO PIPELINE")
        return 1
    
    # Crear directorio de salida
    os.makedirs("output", exist_ok=True)
    
    # Detectar si ya existen Parquet locales para poder saltar Etapa 1
    def hay_parquet_en(dir_base: str) -> bool:
        if not os.path.exists(dir_base):
            return False
        for root, _, files in os.walk(dir_base):
            if any(f.lower().endswith('.parquet') for f in files):
                return True
        return False

    dir_parquet = os.path.join("output", "vlt_data_parquet")
    parquet_presente = hay_parquet_en(dir_parquet)

    # Pipeline de ejecución (posible skip de Etapa 1)
    scripts_pipeline = []
    if not parquet_presente:
        scripts_pipeline.append({
            "script": "inspeccion_inicial.py",
            "descripcion": "Inspección y Optimización de Datos",
            "objetivo": "Cargar CSV, optimizar esquema, guardar Parquet particionado"
        })
    else:
        print("[INFO] Parquet ya presente en output/. Se omitirá la Etapa 1.")

    scripts_pipeline.extend([
        {
            "script": "analisis_coordenadas_astronomicas.py", 
            "descripcion": "Análisis de Coordenadas Celestiales",
            "objetivo": "Analizar coordenadas por instrumento, generar estadísticas"
        },
        {
            "script": "exploracion_analitica.py",
            "descripcion": "Análisis Exploratorio de Tiempo de Exposición", 
            "objetivo": "Análisis detallado de exposición, conclusiones fundamentadas"
        }
    ])
    
    # Ejecución siempre local; no se salta Etapa 1 por S3

    resultados_pipeline = []
    
    for i, config in enumerate(scripts_pipeline, 1):
        print(f"\n\nETAPA {i}/3: {config['descripcion']}")
        print(f"Objetivo: {config['objetivo']}")
        
        exito = ejecutar_script(config["script"], config["descripcion"])
        
        resultados_pipeline.append({
            "etapa": i,
            "script": config["script"],
            "descripcion": config["descripcion"],
            "exito": exito
        })
        
        if not exito:
            print(f"\n[ERROR] PIPELINE INTERRUMPIDO EN ETAPA {i}")
            break
    
    # Resumen final
    tiempo_total = time.time() - tiempo_total_inicio
    etapas_exitosas = sum(1 for r in resultados_pipeline if r["exito"])    
    print(f"\n\n{'='*70}")
    print("RESUMEN FINAL DEL PIPELINE")
    print(f"{'='*70}")
    print(f"Tiempo total de ejecución: {tiempo_total:.1f} segundos")
    print(f"Etapas completadas: {etapas_exitosas}/{len(scripts_pipeline)}")
    
    print("\nResultados por etapa:")
    for resultado in resultados_pipeline:
        estado = "[OK] EXITOSO" if resultado["exito"] else "[ERROR] FALLIDO"
        print(f"  Etapa {resultado['etapa']}: {estado} - {resultado['descripcion']}")
    
    # Verificar archivos de salida
    print("\nArchivos de salida generados:")
    # Solo una ruta de Parquet y conteo recursivo de .parquet
    archivos_salida = [
        "output/vlt_data_parquet/",
        "output/reporte_optimizacion_esquema.txt",
        "output/reporte_inspeccion_datos.txt",
        "output/estadisticas_coordenadas_por_instrumento.json",
        "output/analisis_exploratorio_tiempo_exposicion.json"
    ]

    for archivo in archivos_salida:
        if os.path.exists(archivo):
            if os.path.isdir(archivo):
                total_parquet = 0
                total_archivos = 0
                for root, _, files in os.walk(archivo):
                    total_archivos += len(files)
                    total_parquet += sum(1 for f in files if f.lower().endswith('.parquet'))
                etiqueta = "(parquet encontrados: {} | archivos totales: {})".format(total_parquet, total_archivos)
                print(f"  [OK] {archivo} {etiqueta}")
            else:
                tamaño = os.path.getsize(archivo) / 1024
                print(f"  [OK] {archivo} ({tamaño:.1f} KB)")
        else:
            print(f"  [FALTA] {archivo} - NO GENERADO")
    
    # Verificación automática deshabilitada a petición del usuario (no se genera verification_report.json)

    if etapas_exitosas == len(scripts_pipeline):
        print(f"\n[EXITO] PIPELINE COMPLETADO EXITOSAMENTE")
        print("Todos los analisis VLT han sido ejecutados correctamente.")
        print("Los resultados estan disponibles en el directorio 'output/'.")
        return 0
    else:
        print(f"\n[PARCIAL] PIPELINE PARCIALMENTE COMPLETADO")
        print(f"Se completaron {etapas_exitosas} de {len(scripts_pipeline)} etapas.")
        return 1

if __name__ == "__main__":
    exit(main())
