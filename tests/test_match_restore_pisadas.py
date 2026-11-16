"""scripts/restore_match_pisadas.py: regla SOLO AGREGAR sobre una bitácora sintética
con todos los casos de la regla vieja (una decisión por descripción)."""
import csv
import datetime as dt
import glob
import os
import sys

import pytest
from sqlalchemy import create_engine, text

from web_comparativas.match.models import (
    MatchHomologacion,
    MatchHomologacionEvento,
    MatchImportRun,
    MatchPropuesta,
)
from web_comparativas.models import Base

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import restore_match_pisadas as RS  # noqa: E402

T0 = dt.datetime(2026, 9, 1, 12, 0, 0)


def t(n):
    return T0 + dt.timedelta(hours=n)


# (producto, decision, codigo, usuario, hora)
EVENTOS = [
    ("X", "homologado", "A", "ana", 1),   # pisada por OTRA: bea descarta otra candidata
    ("X", "descartado", "B", "bea", 2),
    ("Y", "homologado", "C", "ana", 3),   # mismo par re-decidido igual por otra
    ("Y", "homologado", "C", "bea", 4),
    ("Z", "homologado", "D", "ana", 5),   # pisada PROPIA
    ("Z", "homologado", "E", "ana", 6),
    ("W", "homologado", "F", "ana", 7),   # descarte a propósito del MISMO par → excluir
    ("W", "descartado", "F", "bea", 8),
    ("W", "homologado", "G", "carla", 9),
    ("V", "homologado", "H", "ana", 10),  # pisada y luego reversión de la que pisó
    ("V", "homologado", "I", "bea", 11),
    ("V", "revertido", "I", "ana", 12),
    ("U", "homologado", "J", "dora", 13),  # caso "305": se pierde, otra lo rehace
    ("U", "homologado", "K", "eva", 14),
    ("U", "homologado", "J", "fran", 15),
    ("S", "homologado", "L", "ana", 16),  # decisión revertida sin pisada: no se restaura
    ("S", "revertido", "L", "ana", 17),
]
# Estado de match_homologaciones con la regla vieja (último evento por descripción).
VIGENTES = [
    ("X", "B", "descartado", "bea", 2),
    ("Y", "C", "homologado", "bea", 4),
    ("Z", "E", "homologado", "ana", 6),
    ("W", "G", "homologado", "carla", 9),
    ("U", "J", "homologado", "fran", 15),
]
PARES_RUN = ["XA", "XB", "YC", "ZD", "ZE", "WF", "WG", "VH", "VI", "UJ", "UK", "SL"]


@pytest.fixture()
def dburl(tmp_path):
    url = f"sqlite:///{(tmp_path / 'r.db').as_posix()}"
    eng = create_engine(url)
    Base.metadata.create_all(eng, tables=[MatchImportRun.__table__, MatchPropuesta.__table__,
                                          MatchHomologacion.__table__, MatchHomologacionEvento.__table__])
    with eng.begin() as c:
        c.execute(text("INSERT INTO match_import_runs (id, source_path, status, rows_inserted, "
                       "articulos_distintos, started_at, finished_at, created_at) "
                       "VALUES (1,'x','approved',0,0,:t,:t,:t)"), {"t": T0})
        for pc in PARES_RUN:
            c.execute(text("INSERT INTO match_propuestas (import_run_id, producto_plataforma, "
                           "candidato_codigo, candidato_descripcion, created_at) VALUES (1,:p,:c,:d,:t)"),
                      {"p": pc[0], "c": pc[1], "d": f"Art {pc[1]}", "t": T0})
        for p, d, cod, u, h in EVENTOS:
            c.execute(text("INSERT INTO match_homologacion_eventos (producto_plataforma, decision, "
                           "codigo_elegido, usuario, created_at) VALUES (:p,:d,:c,:u,:t)"),
                      {"p": p, "d": d, "c": cod, "u": u, "t": t(h)})
        for p, cod, d, u, h in VIGENTES:
            c.execute(text("INSERT INTO match_homologaciones (producto_plataforma, codigo_elegido, decision, "
                           "usuario, created_at, updated_at) VALUES (:p,:c,:d,:u,:t,:t)"),
                      {"p": p, "c": cod, "d": d, "u": u, "t": t(h)})
    return url


def _main(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["restore_match_pisadas.py", *args])
    return RS.main()


def _filas(url):
    with create_engine(url).connect() as c:
        return {(r.producto_plataforma, r.codigo_elegido): (r.decision, r.usuario, str(r.updated_at)[:19])
                for r in c.execute(text("SELECT * FROM match_homologaciones"))}


def _leer(path):
    with open(path, encoding="utf-8-sig") as f:
        return list(csv.DictReader(f, delimiter=";"))


def test_plan_solo_agrega_y_excluye_descarte_del_mismo_par(dburl, tmp_path, monkeypatch):
    out = tmp_path / "out"
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out)) == 0
    plan = _leer(glob.glob(str(out / "match_restauracion_plan_*.csv"))[0])
    assert {(r["producto_plataforma"], r["codigo_elegido"], r["decision"], r["usuario"]) for r in plan} == {
        ("X", "A", "homologado", "ana"),
        ("Z", "D", "homologado", "ana"),
        ("V", "H", "homologado", "ana"),
        ("U", "K", "homologado", "eva"),
    }
    excl = _leer(glob.glob(str(out / "match_restauracion_excluidos_*.csv"))[0])
    assert [(r["producto_plataforma"], r["codigo_elegido"]) for r in excl] == [("W", "F")]
    assert _filas(dburl) == {  # solo lectura: nada cambió
        (p, c): (d, u, str(t(h))) for p, c, d, u, h in VIGENTES}


def test_apply_inserta_con_autora_y_fecha_originales_y_es_reanudable(dburl, tmp_path, monkeypatch):
    out = tmp_path / "out"
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out), "--apply") == 2   # falta --esperado
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out), "--apply", "--esperado", "3") == 5
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out), "--apply", "--esperado", "4",
                 "--lote", "3") == 0
    f = _filas(dburl)
    assert f[("X", "A")] == ("homologado", "ana", str(t(1)))
    assert f[("U", "K")] == ("homologado", "eva", str(t(14)))
    assert f[("U", "J")] == ("homologado", "fran", str(t(15)))   # no se movió el crédito
    assert f[("Y", "C")] == ("homologado", "bea", str(t(4)))
    assert ("W", "F") not in f and ("S", "L") not in f
    with create_engine(dburl).connect() as c:
        ev = c.execute(text("SELECT producto_plataforma, codigo_elegido, usuario FROM "
                            "match_homologacion_eventos WHERE decision='restaurado' ORDER BY 1")).all()
    assert [tuple(r) for r in ev] == [("U", "K", RS.USUARIO_SISTEMA), ("V", "H", RS.USUARIO_SISTEMA),
                                      ("X", "A", RS.USUARIO_SISTEMA), ("Z", "D", RS.USUARIO_SISTEMA)]
    aplicada = _leer(glob.glob(str(out / "match_restauracion_aplicada_*.csv"))[0])
    assert sorted(r["resultado"] for r in aplicada) == ["insertado"] * 4

    # Reanudar / volver a correr: el plan queda vacío y la tabla coincide con la bitácora.
    out2 = tmp_path / "out2"
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out2)) == 0
    assert _leer(glob.glob(str(out2 / "match_restauracion_plan_*.csv"))[0]) == []
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(out2), "--apply", "--esperado", "0") == 0


def test_ranking_nadie_baja(dburl, tmp_path, monkeypatch):
    with create_engine(dburl).connect() as c:
        _, filas, _, desc_par = RS.cargar(c)
    antes = RS.ranking(filas, desc_par)
    _main(monkeypatch, "--db-url", dburl, "--out", str(tmp_path), "--apply", "--esperado", "4")
    with create_engine(dburl).connect() as c:
        _, filas2, _, _ = RS.cargar(c)
    despues = RS.ranking(filas2, desc_par)
    assert all(despues[u] >= antes[u] for u in antes)
    assert dict(despues) == {"ana": 4, "bea": 1, "carla": 1, "fran": 1, "eva": 1}


def test_se_niega_sin_la_migracion(tmp_path, monkeypatch):
    url = f"sqlite:///{(tmp_path / 'vieja.db').as_posix()}"
    eng = create_engine(url)
    Base.metadata.create_all(eng, tables=[MatchImportRun.__table__, MatchPropuesta.__table__,
                                          MatchHomologacionEvento.__table__])
    with eng.begin() as c:
        c.execute(text("CREATE TABLE match_homologaciones (id INTEGER PRIMARY KEY, producto_plataforma TEXT "
                       "NOT NULL UNIQUE, codigo_elegido VARCHAR(120), descripcion_elegida TEXT, decision "
                       "VARCHAR(20) NOT NULL, usuario VARCHAR(255) NOT NULL, import_run_id INTEGER, "
                       "created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL)"))
    assert _main(monkeypatch, "--db-url", url, "--out", str(tmp_path)) == 0          # plan sí
    assert _main(monkeypatch, "--db-url", url, "--out", str(tmp_path), "--apply", "--esperado", "0") == 3


def test_validacion_detecta_tabla_inconsistente(dburl, tmp_path, monkeypatch):
    with create_engine(dburl).begin() as c:
        c.execute(text("UPDATE match_homologaciones SET decision='descartado' WHERE producto_plataforma='Z'"))
    assert _main(monkeypatch, "--db-url", dburl, "--out", str(tmp_path), "--apply", "--esperado", "4") == 4
