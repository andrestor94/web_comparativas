"""Restaura las decisiones de Match que borró la regla vieja (una por descripción).

Hasta nov-2026, decidir una candidata de una descripción BORRABA la decisión de las
otras candidatas de esa misma descripción. Con la regla nueva (una decisión por PAR
descripción + código) eso ya no pasa; este script devuelve lo que se perdió.

Regla "SOLO AGREGAR":
  - Reproduce la bitácora (match_homologacion_eventos) POR PAR y calcula la última
    decisión vigente de cada par. Autora y fecha = quien la decidió así primero (si
    después otra la re-decidió igual, el crédito sigue siendo de la primera).
  - Inserta SOLO los pares que hoy NO están en match_homologaciones. Nunca modifica ni
    borra una fila existente → no mueve ningún crédito: nadie baja en el ranking.
  - EXCLUYE (no inserta, van al CSV de revisión) los pares donde alguien descartó a
    propósito el MISMO par después de que estuviera homologado, y las decisiones sin código.
  - Por cada par insertado deja un evento 'restaurado' (usuario 'sistema:restauracion')
    y lo registra en el CSV de lo aplicado.

Requiere la migración a UNIQUE por par (deploy con ensure_match_homologaciones_por_par):
con el UNIQUE viejo no entra una segunda decisión para la misma descripción. El script
lo verifica y se niega a aplicar si falta.

Seguro por defecto y reanudable:
  - Sin --apply: SOLO LECTURA (default_transaction_read_only en Postgres). Muestra el plan,
    el ranking antes/después y escribe los CSV del plan y de excluidos.
  - Con --apply --esperado N: aplica si el plan tiene exactamente N pares (el N que viste
    en el plan). Commit cada --lote pares. Si se corta, volvé a correr: lo ya insertado
    está en la tabla y se saltea (el plan nuevo es más chico; pasá su N).
  - Antes de aplicar valida que la reproducción de la bitácora coincida con la tabla; si
    no coincide, no aplica.

Uso (PowerShell, una línea, desde la raíz):
  Plan:     $env:DATABASE_URL="<DATABASE_URL_EXTERNAL>"; .\\.venv\\Scripts\\python.exe scripts\\restore_match_pisadas.py; Remove-Item Env:DATABASE_URL
  Aplicar:  $env:DATABASE_URL="<DATABASE_URL_EXTERNAL>"; .\\.venv\\Scripts\\python.exe scripts\\restore_match_pisadas.py --apply --esperado <N>; Remove-Item Env:DATABASE_URL
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys
from collections import Counter

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

from sqlalchemy import create_engine, inspect, text  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402
from sqlalchemy.exc import IntegrityError  # noqa: E402

H = "match_homologaciones"
EV = "match_homologacion_eventos"
DEC = ("homologado", "descartado")
IGNORAR = ("papelera_eliminado", "restaurado")
USUARIO_SISTEMA = "sistema:restauracion"
TZ_OFF = 3  # ART = UTC-3 (solo para mostrar)


def _ts(v):
    if v is None or isinstance(v, dt.datetime):
        return v
    return dt.datetime.fromisoformat(str(v))  # SQLite devuelve texto


def _art(v) -> str:
    v = _ts(v)
    return "" if v is None else (v - dt.timedelta(hours=TZ_OFF)).strftime("%Y-%m-%d %H:%M:%S")


def _low(s) -> str:
    return (s or "").strip().lower()


# ──────────────────────────────────────────────────────────────────────────────
def engine_from(db_url: str, apply: bool):
    if db_url.startswith("postgres://"):
        db_url = "postgresql://" + db_url[len("postgres://"):]
    url = make_url(db_url)
    if url.drivername.startswith("postgresql"):
        opts = "-c statement_timeout=120000 -c lock_timeout=10000"
        if not apply:
            opts += " -c default_transaction_read_only=on"
        eng = create_engine(url, pool_pre_ping=True, connect_args={"options": opts})
    elif url.drivername.startswith("sqlite"):
        eng = create_engine(url)
    else:
        print(f"[ERROR] Motor no soportado: {url.drivername}")
        sys.exit(2)
    print(f"[INFO] DB: {url.render_as_string(hide_password=True)}")
    print(f"[INFO] modo: {'APLICAR (escribe)' if apply else 'SOLO LECTURA (plan)'}")
    return eng


def unique_por_par(eng) -> tuple[bool, list]:
    """(tiene UNIQUE por par, UNIQUE viejos solo por descripción que quedan)."""
    insp = inspect(eng)
    viejos, par = [], False
    for u in insp.get_unique_constraints(H):
        cols = list(u.get("column_names") or [])
        if cols == ["producto_plataforma"]:
            viejos.append(u.get("name"))
        elif set(cols) == {"producto_plataforma", "codigo_elegido"}:
            par = True
    for i in insp.get_indexes(H):
        if i.get("unique"):
            cols = list(i.get("column_names") or [])
            if cols == ["producto_plataforma"]:
                viejos.append(i.get("name"))
            elif set(cols) == {"producto_plataforma", "codigo_elegido"}:
                par = True
    return par, viejos


def reproducir_por_par(eventos) -> dict:
    """Estado vigente de cada par según la bitácora, con la regla nueva.

    Cada par: decision, autora/ts/ev (quien lo decidió ASÍ primero), ultima (última
    usuaria que lo decidió igual), hist [(decision, usuario, ts)] desde la última
    reversión y `descarte_mismo_par` (hubo homologado → descartado en el mismo par)."""
    st: dict[tuple, dict] = {}
    for e in eventos:
        if e.decision in IGNORAR:
            continue
        key = (e.producto_plataforma, (e.codigo_elegido or "").strip())
        if e.decision == "revertido":
            st.pop(key, None)
            continue
        if e.decision not in DEC:
            continue
        s = st.get(key)
        if s is None:
            st[key] = {"decision": e.decision, "autora": e.usuario, "ts": e.created_at, "ev": e.id,
                       "ultima": e.usuario, "hist": [(e.decision, e.usuario, e.created_at)],
                       "descarte_mismo_par": False}
            continue
        s["hist"].append((e.decision, e.usuario, e.created_at))
        if s["decision"] == e.decision:
            s["ultima"] = e.usuario            # mismo par igual: el crédito queda en la autora
        else:
            if s["decision"] == "homologado" and e.decision == "descartado":
                s["descarte_mismo_par"] = True
            s.update(decision=e.decision, autora=e.usuario, ts=e.created_at, ev=e.id, ultima=e.usuario)
    return st


def cargar(conn):
    eventos = conn.execute(text(
        f"SELECT id, producto_plataforma, decision, codigo_elegido, usuario, created_at "
        f"FROM {EV} ORDER BY created_at, id"
    )).all()
    filas = conn.execute(text(
        f"SELECT id, producto_plataforma, codigo_elegido, decision, usuario FROM {H}"
    )).all()
    rid = conn.execute(text(
        "SELECT id FROM match_import_runs WHERE status = 'approved' "
        "ORDER BY finished_at DESC, id DESC LIMIT 1"
    )).scalar()
    desc_par = {}
    if rid is not None:
        for p, c, d in conn.execute(text(
            "SELECT producto_plataforma, candidato_codigo, candidato_descripcion "
            "FROM match_propuestas WHERE import_run_id = :r AND coalesce(candidato_codigo,'') <> ''"
        ), {"r": rid}):
            desc_par[(p, (c or "").strip())] = d
    return eventos, filas, rid, desc_par


def validar(st: dict, filas, con_eventos: set) -> list:
    """La tabla debe coincidir con la reproducción para cada fila con historia."""
    malas = []
    for f in filas:
        key = (f.producto_plataforma, (f.codigo_elegido or "").strip())
        if key not in con_eventos:
            continue  # fila anterior a la bitácora (o sin eventos de ese par): no se juzga
        s = st.get(key)
        if s is None:
            malas.append((key, "fila vigente pero la bitácora la da revertida"))
        elif s["decision"] != f.decision:
            malas.append((key, f"decisión tabla={f.decision} bitácora={s['decision']}"))
        elif _low(f.usuario) not in (_low(s["autora"]), _low(s["ultima"])):
            malas.append((key, f"usuaria tabla={f.usuario} bitácora={s['autora']}/{s['ultima']}"))
    return malas


def plan(st: dict, filas, desc_par: dict):
    vigentes = {(f.producto_plataforma, (f.codigo_elegido or "").strip()) for f in filas}
    insertar, excluidos = [], []
    for key, s in st.items():
        if key in vigentes:
            continue
        p, c = key
        fila = {
            "producto_plataforma": p, "codigo_elegido": c, "decision": s["decision"],
            "usuario": s["autora"], "fecha_decision_utc": _ts(s["ts"]),
            "fecha_decision_art": _art(s["ts"]), "evento_origen": s["ev"],
            "par_en_corrida_vigente": key in desc_par,
            "descripcion_elegida": desc_par.get(key) if s["decision"] == "homologado" else None,
            "historia": " > ".join(f"{d}:{u.split('@')[0]}@{_art(t)[:10]}" for d, u, t in s["hist"]),
        }
        if not c:
            excluidos.append({**fila, "motivo": "decisión sin código (no es un par)"})
        elif s["descarte_mismo_par"]:
            excluidos.append({**fila, "motivo": "alguien descartó el MISMO par después de homologarlo"})
        else:
            insertar.append(fila)
    insertar.sort(key=lambda r: (r["fecha_decision_utc"] or dt.datetime.min, r["producto_plataforma"]))
    return insertar, excluidos


def ranking(filas, desc_par: dict) -> Counter:
    return Counter(f.usuario for f in filas
                   if f.decision == "homologado"
                   and (f.producto_plataforma, (f.codigo_elegido or "").strip()) in desc_par)


def escribir_csv(path, filas, cols):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=cols, delimiter=";", extrasaction="ignore")
        w.writeheader()
        for r in filas:
            w.writerow(r)
    print(f"   → {os.path.abspath(path)}  ({len(filas):,} filas)")


def aplicar(eng, insertar: list, rid, lote: int, csv_path: str, cols: list) -> Counter:
    """Inserta por lotes (commit por lote). Cada par: SAVEPOINT; si el par ya existe
    (lo insertó una corrida anterior o una usuaria lo decidió recién) se saltea."""
    res = Counter()
    os.makedirs(os.path.dirname(csv_path) or ".", exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8-sig") as fcsv:
        w = csv.DictWriter(fcsv, fieldnames=cols + ["resultado", "aplicado_utc"], delimiter=";",
                           extrasaction="ignore")
        w.writeheader()
        for i in range(0, len(insertar), lote):
            bloque = insertar[i:i + lote]
            with eng.begin() as conn:
                for r in bloque:
                    ahora = dt.datetime.utcnow()
                    existe = conn.execute(text(
                        f"SELECT 1 FROM {H} WHERE producto_plataforma = :p AND codigo_elegido = :c"
                    ), {"p": r["producto_plataforma"], "c": r["codigo_elegido"]}).first()
                    if existe:
                        resultado = "ya_existia"
                    else:
                        try:
                            with conn.begin_nested():
                                conn.execute(text(
                                    f"INSERT INTO {H} (producto_plataforma, codigo_elegido, descripcion_elegida, "
                                    "decision, usuario, import_run_id, created_at, updated_at) "
                                    "VALUES (:p, :c, :d, :dec, :u, :rid, :ts, :ts)"
                                ), {"p": r["producto_plataforma"], "c": r["codigo_elegido"],
                                    "d": r["descripcion_elegida"], "dec": r["decision"], "u": r["usuario"],
                                    "rid": rid, "ts": r["fecha_decision_utc"]})
                                conn.execute(text(
                                    f"INSERT INTO {EV} (producto_plataforma, decision, codigo_elegido, usuario, created_at) "
                                    "VALUES (:p, 'restaurado', :c, :u, :ts)"
                                ), {"p": r["producto_plataforma"], "c": r["codigo_elegido"],
                                    "u": USUARIO_SISTEMA, "ts": ahora})
                            resultado = "insertado"
                        except IntegrityError:
                            resultado = "ya_existia"
                    res[resultado] += 1
                    w.writerow({**r, "resultado": resultado, "aplicado_utc": ahora.isoformat(sep=" ")})
            fcsv.flush()
            print(f"   lote {i // lote + 1}: {min(i + lote, len(insertar)):,}/{len(insertar):,} "
                  f"(insertados {res['insertado']:,}, ya existían {res['ya_existia']:,})", flush=True)
    return res


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db-url", default=os.getenv("DATABASE_URL"))
    ap.add_argument("--apply", action="store_true", help="aplica el plan (sin esto: solo lectura)")
    ap.add_argument("--esperado", type=int, default=None,
                    help="con --apply: cantidad de pares del plan que revisaste (si no coincide, no aplica)")
    ap.add_argument("--lote", type=int, default=200, help="pares por commit (default 200)")
    ap.add_argument("--out", default="outputs", help="carpeta de los CSV (default outputs/)")
    args = ap.parse_args()
    if not args.db_url:
        print("[ERROR] Falta DATABASE_URL (o --db-url).")
        return 2
    if args.apply and args.esperado is None:
        print("[ERROR] Con --apply pasá --esperado N (la cantidad de pares que mostró el plan).")
        return 2

    eng = engine_from(args.db_url, args.apply)
    par_ok, viejos = unique_por_par(eng)
    print(f"[INFO] UNIQUE por par: {'sí' if par_ok else 'NO'}; UNIQUE viejo por descripción: {viejos or 'no'}")
    if not par_ok or viejos:
        msg = ("La migración a UNIQUE por par NO está aplicada (falta el deploy con "
               "ensure_match_homologaciones_por_par).")
        if args.apply:
            print(f"[ERROR] {msg} No se aplica nada.")
            return 3
        print(f"[WARN] {msg} El plan se calcula igual, pero --apply se va a negar.")

    with eng.connect() as conn:
        eventos, filas, rid, desc_par = cargar(conn)
    print(f"[INFO] eventos={len(eventos):,}  filas vigentes={len(filas):,}  corrida vigente={rid}  "
          f"pares en la corrida={len(desc_par):,}")

    st = reproducir_por_par(eventos)
    con_eventos = {(e.producto_plataforma, (e.codigo_elegido or "").strip())
                   for e in eventos if e.decision not in IGNORAR}
    malas = validar(st, filas, con_eventos)
    print("\n== Validación (tabla vs bitácora por par) ==")
    if malas:
        print(f"   ⚠️ {len(malas):,} filas no coinciden con la bitácora. Primeras 15:")
        for k, m in malas[:15]:
            print(f"     · {k[0][:60]!r} cód {k[1]}: {m}")
    else:
        print("   ✓ coincide")

    insertar, excluidos = plan(st, filas, desc_par)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    cols = ["producto_plataforma", "codigo_elegido", "decision", "usuario", "fecha_decision_art",
            "par_en_corrida_vigente", "evento_origen", "historia"]

    antes = ranking(filas, desc_par)
    suma = Counter(r["usuario"] for r in insertar if r["decision"] == "homologado" and r["par_en_corrida_vigente"])
    print("\n== Plan (regla SOLO AGREGAR) ==")
    print(f"   pares a insertar: {len(insertar):,}  (homologado "
          f"{sum(r['decision'] == 'homologado' for r in insertar):,} / descartado "
          f"{sum(r['decision'] == 'descartado' for r in insertar):,}; fuera de la corrida vigente "
          f"{sum(not r['par_en_corrida_vigente'] for r in insertar):,})")
    for motivo, n in Counter(r["motivo"] for r in excluidos).items():
        print(f"   excluidos ({motivo}): {n:,}")
    print(f"\n   {'usuaria':<42} {'antes':>7} {'después':>8} {'+':>5}")
    for u in sorted(set(antes) | set(suma), key=lambda x: -(antes[x] + suma[x])):
        print(f"   {u[:42]:<42} {antes[u]:>7,} {antes[u] + suma[u]:>8,} {suma[u]:>+5}")
    print("   (ranking = homologados vigentes que están en la corrida vigente; solo puede subir)")

    print("\n== CSV ==")
    escribir_csv(os.path.join(args.out, f"match_restauracion_excluidos_{ts}.csv"), excluidos, cols + ["motivo"])

    if not args.apply:
        escribir_csv(os.path.join(args.out, f"match_restauracion_plan_{ts}.csv"), insertar, cols)
        print(f"\n🟡 Solo lectura: no se escribió nada en la base. Para aplicar:\n"
              f"   ... restore_match_pisadas.py --apply --esperado {len(insertar)}")
        return 0

    if malas:
        print("[ERROR] La tabla no coincide con la bitácora: no se aplica. Revisar las filas de arriba.")
        return 4
    if args.esperado != len(insertar):
        print(f"[ERROR] El plan tiene {len(insertar):,} pares y pasaste --esperado {args.esperado}. "
              "Volvé a correr sin --apply y revisá el plan.")
        return 5

    print(f"\n== Aplicando {len(insertar):,} pares (lotes de {args.lote}) ==")
    res = aplicar(eng, insertar, rid, args.lote,
                  os.path.join(args.out, f"match_restauracion_aplicada_{ts}.csv"), cols)

    with eng.connect() as conn:
        filas_desp = conn.execute(text(f"SELECT id, producto_plataforma, codigo_elegido, decision, usuario FROM {H}")).all()
    despues = ranking(filas_desp, desc_par)
    bajan = {u: (antes[u], despues[u]) for u in antes if despues[u] < antes[u]}
    print(f"\n✅ Insertados {res['insertado']:,}; ya existían {res['ya_existia']:,}.")
    print(f"   Ranking: {'⚠️ BAJAN ' + str(bajan) if bajan else 'nadie bajó ✓'}")
    for u in sorted(set(antes) | set(despues), key=lambda x: -despues[x]):
        print(f"   {u[:42]:<42} {antes[u]:>7,} → {despues[u]:>7,}")
    return 0 if not bajan else 6


if __name__ == "__main__":
    sys.exit(main())
