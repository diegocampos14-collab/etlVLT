import os
import sys
import math
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Añadir el directorio config al path para poder importar la configuración
sys.path.append(os.path.join(os.path.dirname(__file__), 'config'))
from config.configuracion_aws import CONFIG_S3 as S3_CONFIG

# Columnas según el esquema en español utilizado en 'inspeccion inicial.py'
COLUMNAS = [
    "objeto", "ascension_recta", "declinacion", "timestamp_obs", "id_programa",
    "investigadores", "modo_obs", "titulo", "tipo_programa", "instrumento",
    "categoria", "tipo_obs", "naturaleza_obs", "id_dataset", "archivo_obs",
    "fecha_liberacion", "nombre_obs", "id_obs", "id_template", "inicio_template",
    "tiempo_exposicion", "lambda_min_filtro", "lambda_max_filtro", "filtro",
    "grism", "grating", "slit", "mjd_obs", "airmass", "seeing",
    "distancia", "posicion"
]

# Algunas fuentes incluyen 33 o 34+ columnas; garantizamos longitud truncando o rellenando

def _pad_or_truncate(row, n):
    if len(row) < n:
        return row + [None] * (n - len(row))
    return row[:n]


def sexa_to_deg_ra(val: str) -> float | None:
    try:
        if not isinstance(val, str) or not val:
            return None
        parts = val.strip().split(":")
        if len(parts) != 3:
            return None
        h = float(parts[0]); m = float(parts[1]); s = float(parts[2])
        return 15.0 * (h + m/60.0 + s/3600.0)
    except Exception:
        return None


def sexa_to_deg_dec(val: str) -> float | None:
    try:
        if not isinstance(val, str) or not val:
            return None
        sign = -1.0 if val.strip().startswith("-") else 1.0
        t = val.strip().lstrip("+-")
        parts = t.split(":")
        if len(parts) != 3:
            return None
        d = float(parts[0]); m = float(parts[1]); s = float(parts[2])
        return sign * (abs(d) + m/60.0 + s/3600.0)
    except Exception:
        return None


def reconstruir(csv_path: str = os.path.join("data", S3_CONFIG['SOURCE_FILE']), salida_dir: str = "output/vlt_data_parquet", chunk_size: int = 200000):
    os.makedirs(salida_dir, exist_ok=True)

    # Lectura por chunks sin cabecera
    reader = pd.read_csv(csv_path, header=None, chunksize=chunk_size, dtype=str)
    parte = 0
    total = 0

    for df in reader:
        # Normalizar número de columnas
        df = df.apply(lambda r: pd.Series(_pad_or_truncate(list(r.values), len(COLUMNAS))), axis=1)
        df.columns = COLUMNAS

        # Convertir RA/Dec sexagesimal -> grados
        df["ascension_recta"] = df["ascension_recta"].map(sexa_to_deg_ra)
        df["declinacion"] = df["declinacion"].map(sexa_to_deg_dec)

        # Coercer tipos numéricos básicos si existen
        for c in ["tiempo_exposicion", "lambda_min_filtro", "lambda_max_filtro", "mjd_obs", "airmass", "seeing", "distancia", "posicion", "id_programa", "id_obs", "id_template"]:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors="coerce")

        # Filtrar filas sin instrumento
        df = df[df["instrumento"].notna() & (df["instrumento"].astype(str) != "")]

        # Escribir por instrumento de forma particionada (manual)
        for inst, sub in df.groupby("instrumento"):
            inst_str = str(inst).replace("/", "-")
            dir_inst = os.path.join(salida_dir, f"instrumento={inst_str}")
            os.makedirs(dir_inst, exist_ok=True)
            table = pa.Table.from_pandas(sub, preserve_index=False)
            out_file = os.path.join(dir_inst, f"part-{parte:05d}.parquet")
            pq.write_table(table, out_file, compression="snappy")
            parte += 1

        total += len(df)
        print(f"Chunk procesado: filas {len(df)} acumuladas {total}")

    print(f"Reconstrucción completada. Total filas con instrumento: {total}")


if __name__ == "__main__":
    reconstruir()
