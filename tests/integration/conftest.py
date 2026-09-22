import pytest

from backend.auth import hashear_api_key
from backend.db.session import get_connection

DEVICE_ID_PRUEBA = "rover-01"
API_KEY_PRUEBA = "clave-secreta-123"


@pytest.fixture(scope="session", autouse=True)
def dispositivo_de_prueba():
    """Garantiza que exista un device autenticable para los tests de integración.

    Usa la misma función de hasheo que produccion (`hashear_api_key`) para no
    duplicar el algoritmo de hash entre el código de la app y su setup de tests.
    """
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO devices (device_id, api_key_hash)
        VALUES (%s, %s)
        ON CONFLICT (device_id) DO UPDATE SET api_key_hash = EXCLUDED.api_key_hash
        """,
        (DEVICE_ID_PRUEBA, hashear_api_key(API_KEY_PRUEBA)),
    )
    conn.commit()
    conn.close()
