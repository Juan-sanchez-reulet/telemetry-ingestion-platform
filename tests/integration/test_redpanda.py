"""De la API a Postgres pasando por Redpanda (ADR 008)."""
import json
import threading
from uuid import uuid4

import psycopg2
import pytest
from fastapi.testclient import TestClient

import backend.main as main
from backend import broker
from backend.admin import dar_de_alta
from backend.auth import Autenticador
from backend.broker import BrokerNoDisponible, Publicador, Vigilante
from backend.db.session import CONSUMIDOR, PoolConexiones, conectar
from backend.ingesta import preparar_batch
from backend.persistencia import Registro, guardar_lote
from tests.integration.conftest import admin, mensajes_de

client = TestClient(main.app)
HEADERS = {"X-Api-Key": "clave-secreta-123"}


@pytest.fixture(autouse=True)
def entorno_limpio(base_limpia):
    main.limiter.reset()


def _evento(**cambios):
    return {
        "event_id": str(uuid4()), "device_id": "rover-01", "sequence_number": 1,
        "timestamp": 1785090840.0, "signal_type": "gps", "source_type": "simulated",
        "payload": {"lat": 40.4}, "schema_version": 1, **cambios,
    }


def _enviar(eventos, headers=HEADERS):
    return client.post("/events/batch", json={"events": eventos}, headers=headers)


def _estados(respuesta):
    assert respuesta.status_code == 202, respuesta.text
    return [r["status"] for r in respuesta.json()["results"]]


def _total(tabla="events"):
    return admin(f"SELECT COUNT(*) FROM {tabla}")[0][0]


# --- La API ----------------------------------------------------------------

@pytest.mark.parametrize("cambio", [
    {"sequence_number": -5}, {"signal_type": "inventado"}, {"payload": {}}, {"timestamp": "ayer"},
    {"sequence_number": 2**31}, {"event_id": None}, {"payload": {"nota": "a\x00b"}},
    {"payload": {"\x00": 1}}, {"timestamp": 1e15}, {"schema_version": 2**31},
    {"retry_count_al_llegar": -1}, {"payload": {"x": "a" * 70_000}},
])
def test_un_evento_invalido_no_afecta_a_los_otros_49(cambio, drenar):
    eventos = [_evento() for _ in range(50)]
    eventos[22] = _evento(**cambio)

    assert _estados(_enviar(eventos)) == ["accepted"] * 22 + ["rejected"] + ["accepted"] * 27

    drenar()
    assert _total() == 49
    assert admin("SELECT COUNT(*) FROM audit_log WHERE result = 'rejected'") == [(1,)]


@pytest.mark.parametrize("payload", [{"x": float("nan")}, {"x": float("inf")}, {"x": "\ud800"}, {"\ud800": 1}])
def test_valores_que_json_admite_pero_postgres_no(payload):
    _, [resultado] = preparar_batch([_evento(payload=payload)], "rover-01")
    assert resultado["status"] == "rejected"


def test_un_texto_que_parece_un_nul_escapado_es_valido(drenar):
    assert _estados(_enviar([_evento(payload={"ruta": "C:\\u0000"})])) == ["accepted"]
    drenar()
    assert admin("SELECT payload FROM events") == [({"ruta": "C:\\u0000"},)]


def test_sin_confirmacion_de_redpanda_responde_503(monkeypatch):
    def fallar(_mensajes):
        raise BrokerNoDisponible("sin confirmación a tiempo")

    monkeypatch.setattr(main.publicador, "publicar", fallar)
    respuesta = _enviar([_evento()])
    assert respuesta.status_code == 503
    assert respuesta.headers["Retry-After"] == "1"


def test_redpanda_inalcanzable_falla_dentro_del_tiempo_maximo(monkeypatch):
    monkeypatch.setattr(broker, "SERVIDORES", "127.0.0.1:1")
    publicador = Publicador(timeout=1)
    with pytest.raises(BrokerNoDisponible):
        publicador.publicar([("test.x", "k", {})])
    publicador._productor = None  # detiene su hilo


def test_los_eventos_de_un_dispositivo_comparten_particion_y_conservan_el_orden(consumidor, drenar, monkeypatch):
    vistos = {}
    original = consumidor._guardar

    def espiar(mensajes):
        for m in mensajes:
            if m.topic() == broker.TOPIC_EVENTOS:
                evento = json.loads(m.value())["evento"]
                vistos.setdefault(m.partition(), []).append((m.offset(), evento["sequence_number"]))
        original(mensajes)

    monkeypatch.setattr(consumidor, "_guardar", espiar)
    for inicio in range(1, 201, 50):
        _enviar([_evento(sequence_number=n) for n in range(inicio, inicio + 50)])
    drenar()

    [mensajes] = vistos.values()
    assert [n for _, n in sorted(mensajes)] == list(range(1, 201))


# --- Atraso ----------------------------------------------------------------

def test_con_demasiado_atraso_la_api_rechaza_hasta_que_baja(monkeypatch, drenar):
    vigilante = Vigilante(maximo=100)
    monkeypatch.setattr(main, "vigilante", vigilante)

    def abierta():
        vigilante.medir()
        return _enviar([_evento()]).status_code == 202

    _enviar([_evento() for _ in range(99)])
    assert abierta()  # 99, y este hace 100
    _enviar([_evento()])
    assert not abierta()  # 101
    assert vigilante.atraso == 101

    drenar()
    assert _total() == 101  # nada de lo aceptado se descartó
    assert abierta()


def test_el_corte_no_oscila(monkeypatch):
    vigilante = Vigilante(maximo=100)
    lecturas = iter([90, 101, 95, 81, 80, 95])
    monkeypatch.setattr(vigilante, "medir", lambda: None)
    estados = []
    for atraso in lecturas:
        vigilante._actualizar({0: atraso})
        estados.append(vigilante.saturado)
    assert estados == [False, True, True, True, False, False]


# --- Autenticación con Postgres caído ---------------------------------------

def test_una_clave_ya_conocida_sigue_valiendo_si_postgres_cae():
    pool = PoolConexiones(size=1, timeout=0.05)
    autenticar = Autenticador(pool)
    autenticar.VIGENCIA = 0  # siempre intenta comprobarla
    assert autenticar("clave-secreta-123").id == "rover-01"
    with pool.conexion():  # única conexión ocupada: equivale a no tener base de datos
        assert autenticar("clave-secreta-123").id == "rover-01"
        with pytest.raises(Exception):
            autenticar("clave-nunca-vista")


def test_una_clave_revocada_deja_de_valer_al_caducar():
    autenticar = Autenticador(PoolConexiones(size=1))
    dar_de_alta("alta-dispositivo", "revocable", "clave-vieja")
    assert autenticar("clave-vieja").id == "revocable"
    dar_de_alta("alta-dispositivo", "revocable", "clave-nueva")
    assert autenticar("clave-nueva").id == "revocable"  # la nueva vale ya
    autenticar.VIGENCIA = 0
    assert autenticar("clave-vieja") is None


def test_identity_dice_de_quien_es_la_clave():
    assert client.get("/identity", headers=HEADERS).json() == {"role": "dispositivo", "id": "rover-01"}
    assert client.get("/identity", headers={"X-Api-Key": "no-existe"}).status_code == 401


# --- El consumidor ----------------------------------------------------------

def test_reenvio_completo_no_duplica(drenar):
    eventos = [_evento() for _ in range(50)]
    _enviar(eventos)  # el edge nunca llega a ver esta respuesta
    _enviar([{**e, "retry_count_al_llegar": 1} for e in eventos])
    drenar()
    assert _total() == 50
    assert admin("SELECT COUNT(*) FROM audit_log WHERE result = 'duplicate'") == [(50,)]


def test_morir_entre_el_commit_y_el_offset_repite_el_lote_sin_duplicar(consumidor, drenar, monkeypatch):
    _enviar([_evento() for _ in range(50)])
    lotes = []
    original = consumidor._guardar

    def guardar_dos_veces(mensajes):
        original(mensajes)
        lotes.append(len(mensajes))
        original(mensajes)  # lo que hace otro consumidor al recibir el mismo lote

    monkeypatch.setattr(consumidor, "_guardar", guardar_dos_veces)
    drenar()
    assert sum(lotes) >= 50 and _total() == 50


def test_con_postgres_caido_el_lote_se_reintenta_sin_perderse(consumidor, drenar, monkeypatch):
    _enviar([_evento() for _ in range(50)])
    fallos = [psycopg2.OperationalError("caída"), psycopg2.InterfaceError("caída")]
    original = consumidor._guardar
    monkeypatch.setattr("backend.consumidor.time.sleep", lambda _s: None)

    def guardar(mensajes):
        original(mensajes) if not fallos else (_ for _ in ()).throw(fallos.pop())

    monkeypatch.setattr(consumidor, "_guardar", guardar)
    drenar()
    assert not fallos and _total() == 50


def test_mismo_identificador_con_otro_contenido_se_aparta_entero(drenar):
    desde = _fin_no_admitidos()
    evento = _evento()
    _enviar([evento, {**evento, "payload": {"lat": 0}}, {**evento, "timestamp": evento["timestamp"] + 1}, evento])
    drenar()

    assert admin("SELECT payload FROM events") == [({"lat": 40.4},)]
    apartados = [json.loads(m.value()) for m in mensajes_de(broker.TOPIC_NO_ADMITIDOS, desde)]
    assert [a["motivo"] for a in apartados] == ["event_id ya usado con otro contenido"] * 2
    assert json.loads(apartados[0]["contenido"])["payload"] == {"lat": 0}
    assert admin("SELECT COUNT(*) FROM audit_log WHERE result = 'rejected'") == [(2,)]


def test_un_mensaje_ilegible_no_bloquea_la_particion(drenar):
    desde = _fin_no_admitidos()
    productor = broker.publicador._obtener()
    for basura in (b"no es json", b"[1]", b'{"evento": {}}', b"\xff\xfe"):
        productor.produce(broker.TOPIC_EVENTOS, key="rover-01", value=basura)
    productor.produce(broker.TOPIC_AUDITORIA, value=json.dumps(
        {"device_id": None, "action": None, "result": None, "detail": "sin acción"}))
    _enviar([_evento()])
    drenar()
    assert _total() == 1
    apartados = [json.loads(m.value()) for m in mensajes_de(broker.TOPIC_NO_ADMITIDOS, desde)]
    assert sorted(a["motivo"] for a in apartados)[-4:] == ["mensaje ilegible"] * 4
    assert any(a["motivo"] == "auditoría ilegible" for a in apartados)


def test_un_evento_que_postgres_no_admite_no_arrastra_al_lote():
    """No debería pasar la validación, pero si pasa, el resto se guarda."""
    registros = [Registro(_evento(), 1785090841.0, 0) for _ in range(50)]
    registros[22] = Registro(_evento(payload={"nota": "a\x00b"}), 1785090841.0, 0)
    with PoolConexiones(abrir=lambda: conectar(CONSUMIDOR), size=1).conexion() as conn:
        nuevos, no_admitidos = guardar_lote(conn, registros)
    assert nuevos == _total() == 49
    assert [r for r, _ in no_admitidos] == [registros[22]]


def test_un_dispositivo_no_puede_ocupar_el_identificador_de_otro(drenar):
    dar_de_alta("alta-dispositivo", "otro", "clave-otro")
    evento = _evento()
    _enviar([{**evento, "device_id": "otro"}], {"X-Api-Key": "clave-otro"})
    _enviar([evento])
    drenar()
    assert _total() == 2


def test_reenvio_tras_purgar_identificadores_no_duplica(drenar):
    evento = _evento()
    _enviar([evento])
    drenar()
    admin("TRUNCATE TABLE event_ids")
    _enviar([evento])
    drenar()
    assert _total() == 1


def test_dos_consumidores_con_los_mismos_eventos_no_se_interbloquean():
    """Puede ocurrir un instante durante un rebalanceo."""
    registros = [Registro(_evento(), 1785090841.0, 0) for _ in range(300)]
    pool = PoolConexiones(abrir=lambda: conectar(CONSUMIDOR), size=2)
    errores = []

    def guardar(lote):
        try:
            with pool.conexion() as conn:
                guardar_lote(conn, lote)
        except Exception as e:
            errores.append(e)

    for _ in range(5):
        admin("TRUNCATE TABLE events, event_ids")
        hilos = [threading.Thread(target=guardar, args=(lote,)) for lote in (registros, registros[::-1])]
        [h.start() for h in hilos]
        [h.join() for h in hilos]
        assert _total() == 300
    assert not errores


def _fin_no_admitidos():
    return sum(1 for _ in mensajes_de(broker.TOPIC_NO_ADMITIDOS))
