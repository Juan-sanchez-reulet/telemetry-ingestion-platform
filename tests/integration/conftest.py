import pytest

from backend.admin import dar_de_alta

DEVICE_ID_PRUEBA = "rover-01"
API_KEY_PRUEBA = "clave-secreta-123"


@pytest.fixture(scope="session", autouse=True)
def dispositivo_de_prueba():
    """Garantiza que exista un device autenticable para los tests de integración."""
    dar_de_alta("alta-dispositivo", DEVICE_ID_PRUEBA, API_KEY_PRUEBA)
