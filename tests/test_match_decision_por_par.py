"""Match: la decisión vigente es POR PAR (descripción de portal, código).

Regla de negocio (nov-2026): una descripción se homologa con TODOS los artículos que
sirvan. Decidir otra candidata de la misma descripción no pisa nada; re-decidir el
MISMO par igual no cambia nada (conserva autora y fecha); re-decidirlo distinto siendo
otra usuaria pide confirmación (409)."""
import datetime as dt
import json
import types

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, select, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from web_comparativas.match.models import (
    DECISION_DESCARTADO,
    DECISION_HOMOLOGADO,
    DECISION_REVERTIDO,
    EVENTO_PAPELERA_ELIMINADO,
    MATCH_RUN_APPROVED,
    MatchDemandaDesc,
    MatchHomologacion,
    MatchHomologacionEvento,
    MatchImportRun,
    MatchMonodrogaMap,
    MatchPropuesta,
)
from web_comparativas.match.service import (
    detalle_articulo,
    listar_articulos,
    match_desempeno,
    match_papelera,
)
from web_comparativas.models import Base, User
from web_comparativas.routers import match_router as R

ANA = types.SimpleNamespace(email="ana@example.com", role="analista")
BEA = types.SimpleNamespace(email="bea@example.com", role="analista")
NOW = dt.datetime.utcnow()


@pytest.fixture(autouse=True)
def _match_on(monkeypatch):
    monkeypatch.setenv("MATCH_ENABLED", "1")


@pytest.fixture()
def db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            User.__table__,
            MatchImportRun.__table__,
            MatchPropuesta.__table__,
            MatchHomologacion.__table__,
            MatchHomologacionEvento.__table__,
            MatchDemandaDesc.__table__,
            MatchMonodrogaMap.__table__,
        ],
    )
    session = sessionmaker(bind=engine)()
    run = MatchImportRun(source_path="run.csv", status=MATCH_RUN_APPROVED,
                         started_at=NOW, finished_at=NOW, approved_at=NOW)
    session.add(run)
    session.flush()
    # "FUROSEMIDA 40" tiene dos candidatas válidas (dos laboratorios): artículos 10 y 20.
    for prod, code in (("FUROSEMIDA 40", "10"), ("FUROSEMIDA 40", "20"), ("OTRA", "10")):
        session.add(MatchPropuesta(import_run_id=run.id, producto_plataforma=prod,
                                   candidato_codigo=code, candidato_descripcion=f"Art {code}",
                                   nivel_confianza="A", score_mejor=0.9))
    session.add(User(email="bea@example.com", full_name="Bea Prueba", password_hash="x"))
    session.commit()
    yield session
    session.close()


def homologar(db, user, prod, cod, confirmar=False):
    return R.match_homologar(request=None, user=user, db=db, body=R.HomologarBody(
        producto_plataforma=prod, codigo_elegido=cod, descripcion_elegida=f"Art {cod}",
        confirmar=confirmar))


def descartar(db, user, prod, cod, confirmar=False):
    return R.match_descartar(request=None, user=user, db=db, body=R.DescartarBody(
        producto_plataforma=prod, codigo_elegido=cod, confirmar=confirmar))


def revertir(db, user, prod, cod=None):
    return R.match_revertir(user=user, db=db, body=R.RevertirBody(
        producto_plataforma=prod, codigo_elegido=cod))


def filas(db):
    return {(h.producto_plataforma, h.codigo_elegido): (h.decision, h.usuario)
            for h in db.execute(select(MatchHomologacion)).scalars()}


def eventos(db):
    return db.execute(select(MatchHomologacionEvento).order_by(MatchHomologacionEvento.id)).scalars().all()


def test_dos_candidatas_de_la_misma_descripcion_no_se_pisan(db):
    assert homologar(db, ANA, "FUROSEMIDA 40", "10")["resultado"] == "nueva"
    assert homologar(db, BEA, "FUROSEMIDA 40", "20")["resultado"] == "nueva"
    assert filas(db) == {
        ("FUROSEMIDA 40", "10"): (DECISION_HOMOLOGADO, ANA.email),
        ("FUROSEMIDA 40", "20"): (DECISION_HOMOLOGADO, BEA.email),
    }
    # Las dos cuentan para el ranking y el avance, y salen de la cola.
    board = match_desempeno(db, usuario=ANA.email)
    assert board["avance"]["homologadas"] == 2
    assert {u["usuario"]: u["total"] for u in board["ranking"]["top"]} == {ANA.email: 1, BEA.email: 1}
    assert [a["candidato_codigo"] for a in listar_articulos(db)["articulos"]] == ["10"]  # queda "OTRA"
    det = {p["producto_plataforma"]: p["homologacion"] for p in detalle_articulo(db, "20")["propuestas"]}
    assert det["FUROSEMIDA 40"]["usuario"] == BEA.email


def test_descartar_otra_candidata_no_toca_la_homologada(db):
    homologar(db, ANA, "FUROSEMIDA 40", "10")
    descartar(db, BEA, "FUROSEMIDA 40", "20")
    assert filas(db)[("FUROSEMIDA 40", "10")] == (DECISION_HOMOLOGADO, ANA.email)
    assert filas(db)[("FUROSEMIDA 40", "20")] == (DECISION_DESCARTADO, BEA.email)


def test_mismo_par_misma_decision_no_cambia_nada(db):
    homologar(db, ANA, "FUROSEMIDA 40", "10")
    antes = db.execute(select(MatchHomologacion)).scalar_one()
    fecha = antes.updated_at
    n_ev = len(eventos(db))
    r = homologar(db, BEA, "FUROSEMIDA 40", "10")
    assert r["resultado"] == "sin_cambios" and r["noop"] is True
    assert r["usuario"] == ANA.email                      # conserva la autora
    h = db.execute(select(MatchHomologacion)).scalar_one()
    assert (h.usuario, h.updated_at) == (ANA.email, fecha)  # y la fecha
    assert len(eventos(db)) == n_ev                        # sin evento nuevo


def _json(resp):
    """El 409 es un JSONResponse (el handler global aplanaría un HTTPException a texto)."""
    return resp.status_code, json.loads(resp.body)


def test_mismo_par_otra_decision_de_otra_usuaria_pide_confirmacion(db):
    homologar(db, ANA, "FUROSEMIDA 40", "10")
    st, body = _json(descartar(db, BEA, "FUROSEMIDA 40", "10"))
    assert st == 409 and body["ok"] is False and body["error"] == body["detail"]["mensaje"]
    d = body["detail"]
    assert d["decision_existente"] == DECISION_HOMOLOGADO
    assert d["usuario_existente"] == ANA.email
    assert "homologado" in d["mensaje"]
    assert filas(db)[("FUROSEMIDA 40", "10")] == (DECISION_HOMOLOGADO, ANA.email)  # intacta

    r = descartar(db, BEA, "FUROSEMIDA 40", "10", confirmar=True)
    assert r["resultado"] == "reemplazada"
    assert r["previa"]["usuario"] == ANA.email
    assert filas(db)[("FUROSEMIDA 40", "10")] == (DECISION_DESCARTADO, BEA.email)
    assert [e.decision for e in eventos(db)] == [DECISION_HOMOLOGADO, DECISION_DESCARTADO]


def test_el_aviso_muestra_el_nombre(db):
    homologar(db, BEA, "FUROSEMIDA 40", "10")
    st, body = _json(descartar(db, ANA, "FUROSEMIDA 40", "10"))
    assert st == 409 and body["detail"]["nombre_existente"] == "Bea Prueba"


def test_la_misma_usuaria_cambia_su_decision_sin_aviso(db):
    homologar(db, ANA, "FUROSEMIDA 40", "10")
    assert descartar(db, ANA, "FUROSEMIDA 40", "10")["resultado"] == "cambiada"
    assert filas(db)[("FUROSEMIDA 40", "10")] == (DECISION_DESCARTADO, ANA.email)


def test_decision_sin_codigo_es_422(db):
    with pytest.raises(HTTPException) as exc:
        homologar(db, ANA, "FUROSEMIDA 40", "  ")
    assert exc.value.status_code == 422


def test_revertir_por_par(db):
    homologar(db, ANA, "FUROSEMIDA 40", "10")
    homologar(db, ANA, "FUROSEMIDA 40", "20")
    # Sin código y con dos decisiones: no adivina.
    with pytest.raises(HTTPException) as exc:
        revertir(db, ANA, "FUROSEMIDA 40")
    assert exc.value.status_code == 422
    r = revertir(db, BEA, "FUROSEMIDA 40", "20")
    assert r["revertido"] and r["codigo_elegido"] == "20"
    assert set(filas(db)) == {("FUROSEMIDA 40", "10")}
    ev = eventos(db)[-1]
    assert (ev.decision, ev.codigo_elegido) == (DECISION_REVERTIDO, "20")
    # Con una sola decisión, sin código (JS viejo) sigue funcionando.
    assert revertir(db, ANA, "FUROSEMIDA 40")["revertido"] is True
    assert filas(db) == {}
    assert revertir(db, ANA, "FUROSEMIDA 40", "10")["revertido"] is False  # idempotente


def test_papelera_por_par(db):
    descartar(db, ANA, "FUROSEMIDA 40", "10")
    descartar(db, ANA, "FUROSEMIDA 40", "20")
    assert match_papelera(db)["total"] == 2
    with pytest.raises(HTTPException):          # sin código y con dos en papelera
        R.match_papelera_eliminar(user=ANA, db=db, body=R.PapeleraEliminarBody(
            producto_plataforma="FUROSEMIDA 40"))
    r = R.match_papelera_eliminar(user=ANA, db=db, body=R.PapeleraEliminarBody(
        producto_plataforma="FUROSEMIDA 40", codigo_elegido="10"))
    assert r["eliminado"] is True
    pap = match_papelera(db)["items"]
    assert [(i["producto_plataforma"], i["candidato_codigo"]) for i in pap] == [("FUROSEMIDA 40", "20")]
    ev = eventos(db)[-1]
    assert (ev.decision, ev.codigo_elegido) == (EVENTO_PAPELERA_ELIMINADO, "10")
    # Detalle: la 10 ya no es recuperable, la 20 sí.
    rec = {p["candidato_codigo"]: p["homologacion"]["recuperable"]
           for p in detalle_articulo(db, "10")["propuestas"] + detalle_articulo(db, "20")["propuestas"]
           if p["producto_plataforma"] == "FUROSEMIDA 40"}
    assert rec == {"10": False, "20": True}
    assert R.match_papelera_vaciar(user=ANA, db=db)["eliminados"] == 1
    assert match_papelera(db)["total"] == 0


def test_evento_viejo_de_papelera_sin_codigo_vale_para_la_descripcion(db):
    """Eventos 'papelera_eliminado' anteriores al cambio no tienen código: siguen
    sacando de la papelera el descarte (único, con la regla vieja) de esa descripción."""
    descartar(db, ANA, "FUROSEMIDA 40", "10")
    db.add(MatchHomologacionEvento(producto_plataforma="FUROSEMIDA 40",
                                   decision=EVENTO_PAPELERA_ELIMINADO, usuario=ANA.email,
                                   created_at=dt.datetime.utcnow() + dt.timedelta(seconds=1)))
    db.commit()
    assert match_papelera(db)["total"] == 0


# ── Migración ─────────────────────────────────────────────────────────────────
def _tabla_vieja_sqlite(engine):
    """match_homologaciones con el esquema anterior (UNIQUE solo por descripción)."""
    with engine.begin() as c:
        c.execute(text("""
            CREATE TABLE match_homologaciones (
                id INTEGER NOT NULL PRIMARY KEY,
                producto_plataforma TEXT NOT NULL UNIQUE,
                codigo_elegido VARCHAR(120), descripcion_elegida TEXT,
                decision VARCHAR(20) NOT NULL, usuario VARCHAR(255) NOT NULL,
                import_run_id INTEGER, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL)"""))
        c.execute(text("CREATE INDEX ix_match_homologaciones_import_run_id ON match_homologaciones (import_run_id)"))
        c.execute(text("INSERT INTO match_homologaciones VALUES "
                       "(7,'FUROSEMIDA 40','10','Art 10','homologado','ana@example.com',1,'2026-09-01','2026-09-02'),"
                       "(9,'OTRA','10',NULL,'descartado','bea@example.com',1,'2026-09-03','2026-09-04')"))


def test_migracion_sqlite_reconstruye_por_par_y_es_idempotente(tmp_path):
    from web_comparativas.migrations import (
        ensure_match_homologaciones_por_par,
        match_homologaciones_estado_unique,
    )
    eng = create_engine(f"sqlite:///{tmp_path / 'm.db'}")
    _tabla_vieja_sqlite(eng)
    assert match_homologaciones_estado_unique(eng)["unique_producto"]

    msg = ensure_match_homologaciones_por_par(eng)
    assert "reconstruida" in msg and "2 filas" in msg
    est = match_homologaciones_estado_unique(eng)
    assert est["unique_par"] and not est["unique_producto"]
    with eng.begin() as c:
        rows = c.execute(text("SELECT id, producto_plataforma, codigo_elegido, decision, usuario, "
                              "created_at FROM match_homologaciones ORDER BY id")).all()
        assert [tuple(r) for r in rows] == [
            (7, "FUROSEMIDA 40", "10", "homologado", "ana@example.com", "2026-09-01"),
            (9, "OTRA", "10", "descartado", "bea@example.com", "2026-09-03"),
        ]
        # Ahora entra una segunda candidata de la misma descripción…
        c.execute(text("INSERT INTO match_homologaciones (producto_plataforma, codigo_elegido, decision, "
                       "usuario, created_at, updated_at) VALUES ('FUROSEMIDA 40','20','homologado','bea',"
                       "'2026-11-16','2026-11-16')"))
    # …pero el mismo par no.
    with pytest.raises(Exception):
        with eng.begin() as c:
            c.execute(text("INSERT INTO match_homologaciones (producto_plataforma, codigo_elegido, decision, "
                           "usuario, created_at, updated_at) VALUES ('FUROSEMIDA 40','20','descartado','x',"
                           "'2026-11-16','2026-11-16')"))
    assert "idempotente" in ensure_match_homologaciones_por_par(eng)


def test_migracion_sin_tabla_no_hace_nada(tmp_path):
    from web_comparativas.migrations import ensure_match_homologaciones_por_par
    eng = create_engine(f"sqlite:///{tmp_path / 'vacia.db'}")
    assert "sin tabla" in ensure_match_homologaciones_por_par(eng)
