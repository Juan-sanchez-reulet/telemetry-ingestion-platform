"""Dataset real de Kontos, Bódis y Vathy-Fogarassy (doi 10.17632/x7n6jnjh36, CC BY 4.0).

    python -m gemelo.dataset      # descarga 111 MB en datos/kontos/

El repositorio no lo redistribuye: lo descarga de Figshare y comprueba cada archivo.
"""
import hashlib
import zipfile
from pathlib import Path

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

DATOS = Path(__file__).parent.parent / "datos" / "kontos"
DT = 0.01  # todas las grabaciones van a 100 Hz

ARCHIVOS = {
    "passanger.zip": (52533845, "a42f7be516e9cb2074bfb01f18e4f615"),
    "tire_pressure.zip": (52533848, "e91b7cf4dbdb17ba7e277782790550f9"),
    "vehicle.zip": (52533851, "40248ae71a8fd73631681375f53e534f"),
    "aggressive_driver.zip": (52533854, "cb3acee1cabe0183cf74b2f83ddd4abc"),
    "calm_driver.zip": (52533860, "ba469b311060935477237e0aa941e795"),
    "city_driver.zip": (52533857, "b267cb1182a46132558d52db63496ed3"),
}

# Se busca por nombre y no por posición: el coche C trae otro orden y no trae la
# velocidad de giro. La unidad no se mira: 375 archivos dicen que el ángulo está
# en segundos, pero sus valores son grados.
COLUMNAS = {
    "Longitudinal acceleration": "accel_long_g",
    "Lateral acceleration": "accel_lat_g",
    "Yaw rate": "yaw_rate_dps",
    "Steering angle": "steering_deg",
    "Wheel speed (Front Left)": "wheel_fl_kmh",
    "Wheel speed (Front Right)": "wheel_fr_kmh",
    "Wheel speed (Rear Left)": "wheel_rl_kmh",
    "Wheel speed (Rear Right)": "wheel_rr_kmh",
}


def leer(ruta: Path) -> dict[str, np.ndarray]:
    """Señales de una grabación, como números. Las que no trae, no aparecen."""
    tabla = pq.read_table(ruta)
    senales = {}
    for columna in tabla.column_names:
        for prefijo, nombre in COLUMNAS.items():
            if columna.startswith(prefijo):
                # Vienen como texto. Un valor no numérico lanza una excepción aquí.
                senales[nombre] = pc.cast(tabla[columna], "float64").to_numpy()
    tiempo = tabla["Time [s]"].to_numpy()
    if len(tiempo) > 1 and np.abs(np.diff(tiempo) - DT).max() > DT / 10:
        raise ValueError(f"{ruta.name}: el muestreo no es uniforme a {1 / DT:.0f} Hz")
    if any(not np.isfinite(valores).all() for valores in senales.values()):
        raise ValueError(f"{ruta.name}: contiene valores vacíos o no finitos")
    return senales


def grabaciones(patron: str) -> list[Path]:
    """Las grabaciones cuyo nombre encaja, p. ej. `VehicleA_calm_*`."""
    return sorted(DATOS.rglob(f"{patron}.parquet"))


def _md5(ruta: Path) -> str:
    with ruta.open("rb") as f:
        return hashlib.file_digest(f, "md5").hexdigest()


def descargar() -> None:
    DATOS.mkdir(parents=True, exist_ok=True)
    for nombre, (identificador, md5) in ARCHIVOS.items():
        destino = DATOS / nombre
        # Figshare corta a menudo las descargas: se reanudan donde quedaron.
        for _ in range(10):
            if destino.exists() and _md5(destino) == md5:
                break
            hecho = destino.stat().st_size if destino.exists() else 0
            try:
                with requests.get(f"https://ndownloader.figshare.com/files/{identificador}", stream=True,
                                  timeout=30, headers={"Range": f"bytes={hecho}-"}) as r:
                    if r.status_code == 416:  # ya está entero y aun así no coincide
                        destino.unlink()
                        continue
                    r.raise_for_status()
                    with destino.open("ab" if r.status_code == 206 else "wb") as f:
                        for trozo in r.iter_content(1 << 16):
                            f.write(trozo)
            except requests.RequestException as e:
                print(f"{nombre}: {type(e).__name__}, se reintenta")
        else:
            raise SystemExit(f"{nombre}: no se pudo descargar intacto")
        with zipfile.ZipFile(destino) as z:
            z.extractall(DATOS)
        print(f"{nombre}: listo")


if __name__ == "__main__":
    descargar()
