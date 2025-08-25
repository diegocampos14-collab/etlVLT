"""
Análisis Exploratorio - Tiempo de exposición por instrumento (local, sin Spark)
Autor: Diego Campos Cardenas (RUT: 15077735-6)
Diplomado Data Engineering - USACH Módulo 6
"""

import os
import time
import json
import pandas as pd
import glob
import pyarrow.parquet as pq

class AnalisisExploratorioVLT:
    """Exploración de tiempo de exposición por instrumento, local sin Spark"""

    def __init__(self):
        self.df = None
        self.resultados = []
        self.metadata = {}
        base = os.path.join("output", "vlt_data_parquet")
        # Usar solo la ruta unificada; si no existe o está vacía, se maneja más adelante
        self.directorio_parquet = base

    def cargar_datos(self) -> bool:
        print("PASO 1: Carga de datos Parquet (local)")
        if not os.path.isdir(self.directorio_parquet):
            print(f"[INFO] Directorio no encontrado: {self.directorio_parquet}. Se continuará con dataset vacío.")
            self.df = pd.DataFrame(columns=["instrumento", "tiempo_exposicion", "ascension_recta", "declinacion"])
            return True
        archivos = glob.glob(os.path.join(self.directorio_parquet, "instrumento=*", "*.parquet"))
        if not archivos:
            print(f"[INFO] No se hallaron archivos Parquet en {self.directorio_parquet}. Se continuará con dataset vacío.")
            self.df = pd.DataFrame(columns=["instrumento", "tiempo_exposicion", "ascension_recta", "declinacion"])
            return True
        t0 = time.time()
        dfs = []
        cols = ["instrumento", "tiempo_exposicion", "ascension_recta", "declinacion"]
        for fp in archivos:
            try:
                pf = pq.ParquetFile(fp)
                table = pf.read(columns=cols)
                # Forzar 'instrumento' a string por si viene diccionario-encoded
                import pyarrow as pa
                schema_fields = []
                for name in table.schema.names:
                    t = table.schema.field(name).type
                    if name == "instrumento" and pa.types.is_dictionary(t):
                        schema_fields.append(pa.field(name, pa.string()))
                    elif name == "tiempo_exposicion" and not pa.types.is_floating(t):
                        schema_fields.append(pa.field(name, pa.float64()))
                    else:
                        schema_fields.append(pa.field(name, t))
                new_schema = pa.schema(schema_fields)
                table = table.cast(new_schema)
                dfs.append(table.to_pandas())
            except Exception as e:
                print(f"[WARN] No se pudo leer {fp}: {e}")
        if not dfs:
            print("[INFO] No se pudo cargar ningún archivo Parquet; se continuará con dataset vacío.")
            self.df = pd.DataFrame(columns=["instrumento", "tiempo_exposicion", "ascension_recta", "declinacion"])
            return True
        df = pd.concat(dfs, ignore_index=True)
        # Coercer a numérico
        df["tiempo_exposicion"] = pd.to_numeric(df["tiempo_exposicion"], errors="coerce")
        df = df[df["instrumento"].notna()]
        self.df = df
        print(f"Cargadas {len(df):,} filas desde {len(archivos)} archivos ({time.time()-t0:.1f}s)")
        return True

    def analizar(self):
        print("\nPASO 2: Estadísticas de tiempo de exposición por instrumento")
        t0 = time.time()
        if self.df is None or self.df.empty:
            self.resultados = []
            print("No hay datos para analizar; resultados vacíos.")
            return self.resultados
        agrupado = (self.df
                    .groupby("instrumento", dropna=True)["tiempo_exposicion"]
                    .agg(["count", "mean", "std", "min", "max"]) 
                    .reset_index())
        resultados = []
        for _, fila in agrupado.iterrows():
            resultados.append({
                "instrumento": str(fila["instrumento"]),
                "conteo_observaciones": int(fila["count"]),
                "promedio_tiempo_exposicion": None if pd.isna(fila["mean"]) else round(float(fila["mean"]), 4),
                "desviacion_tiempo_exposicion": None if pd.isna(fila["std"]) else round(float(fila["std"]), 4),
                "min_tiempo_exposicion": None if pd.isna(fila["min"]) else round(float(fila["min"]), 4),
                "max_tiempo_exposicion": None if pd.isna(fila["max"]) else round(float(fila["max"]), 4),
            })
        self.resultados = sorted(resultados, key=lambda x: x["instrumento"])
        
        # Calcular metadatos sobre calidad de columnas clave
        total_filas = len(self.df)
        nulos_ar = self.df['ascension_recta'].isnull().sum()
        nulos_dec = self.df['declinacion'].isnull().sum()
        nulos_tiempo_exposicion = self.df['tiempo_exposicion'].isnull().sum()

        self.metadata = {
            "generado_por": os.path.basename(__file__),
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "source_directory": self.directorio_parquet,
            "total_rows_analyzed": total_filas,
            "data_quality_notes": {
                "coordinate_fields": {
                    "ascension_recta": {
                        "null_count": int(nulos_ar),
                        "null_percentage": round((nulos_ar / total_filas) * 100, 2) if total_filas > 0 else 0
                    },
                    "declinacion": {
                        "null_count": int(nulos_dec),
                        "null_percentage": round((nulos_dec / total_filas) * 100, 2) if total_filas > 0 else 0
                    }
                },
                "analysis_field": {
                    "tiempo_exposicion": {
                        "null_count": int(nulos_tiempo_exposicion),
                        "null_percentage": round((nulos_tiempo_exposicion / total_filas) * 100, 2) if total_filas > 0 else 0
                    }
                }
            }
        }
        
        print(f"Análisis completado en {time.time()-t0:.1f}s para {len(self.resultados)} instrumentos")
        return self.resultados

    def guardar(self, salida_dir: str = "output") -> str:
        print("\nPASO 3: Guardado de resultados JSON (local)")
        os.makedirs(salida_dir, exist_ok=True)
        datos = {
            "metadata": self.metadata,
            "analysis_results": self.resultados
        }
        ruta = os.path.join(salida_dir, "analisis_exploratorio_tiempo_exposicion.json")
        with open(ruta, "w", encoding="utf-8") as f:
            json.dump(datos, f, ensure_ascii=False, indent=2)
        print(f"Resultados guardados en {ruta}")
        return ruta
            
    def ejecutar(self) -> bool:
        print("ANÁLISIS EXPLORATORIO VLT - TIEMPO DE EXPOSICIÓN")
        print("Autor: Diego Campos Cardenas (RUT: 15077735-6)")
        print("="*60)
        t0 = time.time()
        if not self.cargar_datos():
            return False
        self.analizar()
        self.guardar()
        print(f"\nRESUMEN: instrumentos={len(self.resultados)}, tiempo_total={time.time()-t0:.1f}s")
        return True

def main():
    analisis = AnalisisExploratorioVLT()
    exito = analisis.ejecutar()
    return 0 if exito else 1

if __name__ == "__main__":
    exit(main())
