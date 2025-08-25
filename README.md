# VLT Astronomical Data Processing with Apache Spark

## 📋 Descripción del Proyecto

Este proyecto procesa datos astronómicos del Very Large Telescope (VLT) utilizando Apache Spark y AWS S3, desarrollado como parte del **Diplomado en Data Engineering - USACH Módulo 6**.

## 🎯 Objetivos Cumplidos

- ✅ **Descarga de datos astronómicos** desde AWS S3 (bucket `paranal-data`)
- ✅ **Procesamiento distribuido** con Apache Spark
- ✅ **Transformación de datos** (añadir IDs únicos, conversión de tipos)
- ✅ **Optimización de memoria** mediante procesamiento por chunks
- ✅ **Generación de formatos optimizados** (Parquet para análisis eficiente)

## 📊 Datos Procesados

- **Fuente**: Very Large Telescope (VLT) observations
- **Volumen**: 371 MB (1,000,000+ registros astronómicos)
- **Campos**: 35 columnas incluyendo coordenadas, magnitudes, tiempos de exposición
- **Formato final**: Parquet optimizado para análisis

## 🛠️ Tecnologías Utilizadas

- **Apache Spark 3.5.0** - Procesamiento distribuido
- **Python 3.11** - Lenguaje principal
- **Pandas** - Manipulación eficiente de datos
- **AWS S3** - Almacenamiento en la nube
- **Parquet** - Formato columnar optimizado

## 📁 Estructura del Proyecto

```
vlt-data-processing/
├── README.md                    # Este archivo
├── requirements.txt             # Dependencias Python
├── run_pipeline.py              # Pipeline principal de ejecución
├── data_inspection.py           # Inspección y optimización de datos
├── coordinate_analysis.py       # Análisis de coordenadas astronómicas
├── exploratory_analysis.py     # Análisis exploratorio completo
├── visualize_data.py           # Visualización de datos
├── config/
│   └── aws_config.py           # Configuración AWS
├── src/
│   ├── download_data.py        # Descarga desde S3
│   ├── process_data.py         # Procesamiento principal
│   └── utils.py                # Utilidades comunes
├── data/
│   └── vlt_observations_000.csv # Dataset astronómico (371MB)
└── output/                     # Resultados procesados
    ├── analisis_coordenadas_por_instrumento.json
    ├── analisis_exploratorio_tiempo_exposicion.json
    ├── reporte_inspeccion_datos.txt
    ├── reporte_optimizacion_esquema.txt
    └── vlt_data_parquet/       # Datos Parquet particionados
```

## 🚀 Instalación y Uso

### Prerrequisitos

```bash
# Java 8 o 11 (requerido por Spark)
# Python 3.11+
# Credenciales AWS Academy
```

### Instalación

```bash
pip install -r requirements.txt
```

### Configuración

1. Actualizar credenciales AWS en `config/aws_config.py`
2. Verificar configuración de Spark

### Ejecución

```bash
# 1. Descargar datos desde S3
python src/download_data.py

# 2. Procesar datos con Spark
python src/process_data.py
```

## 📈 Resultados

El pipeline genera los siguientes archivos:

- `vlt_observations_000.parquet/` - Datos con IDs únicos
- `chunk_*.parquet` - Datos procesados por chunks
- Logs de procesamiento y métricas

## 📋 Formato de Archivos de Salida JSON

Los análisis generan archivos JSON con una estructura unificada para facilitar su consumo y trazabilidad. Cada archivo contiene dos secciones principales: `metadata` y los resultados del análisis (`analysis_results` o `estadisticas`).

### 1. `analisis_coordenadas_por_instrumento.json`

Este archivo contiene estadísticas de las coordenadas astronómicas (`ascension_recta`, `declinacion`) por cada instrumento.

- **`metadata`**: Incluye información sobre la ejecución, como el script generador, timestamp, directorio de origen de los datos Parquet y, crucialmente, un reporte sobre la calidad de los datos de coordenadas. Si las columnas de coordenadas están vacías (100% nulas), el flag `empty` se establece en `true` y `empty_reason` explica la causa.
- **`estadisticas`**: Una lista de objetos, donde cada objeto representa un instrumento y sus estadísticas de coordenadas (conteo, promedio, varianza, mínimo, máximo).

```json
{
  "metadata": {
    "generado_por": "analisis_coordenadas_astronomicas.py",
    "timestamp": "2024-08-01 12:00:00",
    "source": {
      "type": "parquet",
      "directory": "output/vlt_data_parquet/"
    },
    "empty": true,
    "empty_reason": "Columnas de coordenadas nulas o sin filas válidas tras filtrado",
    "null_fields": ["ascension_recta", "declinacion"]
  },
  "estadisticas": []
}
```

### 2. `analisis_exploratorio_tiempo_exposicion.json`

Este archivo presenta un análisis estadístico del tiempo de exposición por instrumento.

- **`metadata`**: Similar al anterior, pero su sección `data_quality_notes` reporta el conteo y porcentaje de valores nulos para las columnas de coordenadas (`ascension_recta`, `declinacion`) y la columna de análisis (`tiempo_exposicion`). Esto permite evaluar la calidad de los datos de entrada directamente desde el resultado.
- **`analysis_results`**: Una lista de objetos con estadísticas del tiempo de exposición (conteo, promedio, desviación estándar, mínimo, máximo) para cada instrumento.

```json
{
  "metadata": {
    "generado_por": "exploracion_analitica.py",
    "timestamp": "2024-08-01 12:05:00",
    "source_directory": "output/vlt_data_parquet/",
    "total_rows_analyzed": 1000000,
    "data_quality_notes": {
      "coordinate_fields": {
        "ascension_recta": { "null_count": 1000000, "null_percentage": 100.0 },
        "declinacion": { "null_count": 1000000, "null_percentage": 100.0 }
      },
      "analysis_field": {
        "tiempo_exposicion": { "null_count": 500, "null_percentage": 0.05 }
      }
    }
  },
  "analysis_results": [
    {
      "instrumento": "FORS1",
      "conteo_observaciones": 150000,
      "promedio_tiempo_exposicion": 300.5
    }
  ]
}
```

## 🎓 Contexto Académico

**Diplomado en Data Engineering - Universidad de Santiago de Chile**
- **Módulo**: 6 - Procesamiento de Big Data
- **Tecnologías**: Apache Spark, AWS S3, Python
- **Objetivo**: Pipeline ETL para datos astronómicos reales

## 👨‍💻 Autor

**Diego Campos Cárdenas**
- RUT: 15077735-6
- Diplomado Data Engineering USACH 2025
- Bucket S3: `15077735-6-dde`

## 📝 Notas Técnicas

- Optimizado para entornos Windows
- Manejo eficiente de memoria mediante chunks
- Integración exitosa AWS Academy + Spark
- Procesamiento de 1M+ registros astronómicos

---

*Proyecto desarrollado como parte del Diplomado en Data Engineering, Universidad de Santiago de Chile - 2025*
