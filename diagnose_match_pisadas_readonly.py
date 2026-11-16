"""SOLO LECTURA — Pisadas de decisiones de Match por la regla last-wins por descripción.

Reproduce la bitácora (`match_homologacion_eventos`) en orden con DOS reglas:

  ACTUAL  : una fila vigente por `producto_plataforma` (lo que hace hoy la app).
            Se valida contra `match_homologaciones`: si la reproducción no coincide con
            la tabla, el script lo dice (los números dejan de ser confiables).
  PROPUESTA: una fila vigente por (producto_plataforma, codigo). Una re-decisión del
            MISMO par con la MISMA decisión no le quita el crédito a quien decidió primero.

Clasifica cada re-decisión de una descripción ya decidida:
  pisada_otra_par_distinto   otra usuaria decidió OTRA candidata de la misma descripción
                             → la decisión original se borró (bug: es la pérdida).
  pisada_propia_par_distinto la misma usuaria decidió otra candidata de la descripción.
  mismo_par_otra_misma_dec   otra usuaria re-decidió el mismo par igual (solo le robó el crédito).
  mismo_par_otra_cambio      otra usuaria cambió la decisión del mismo par (desacuerdo real).
  (la misma usuaria re-decidiendo su mismo par no es pérdida y no se lista).

Estado final de cada decisión pisada (columna estado_hoy):
  restaurable        el par no tuvo ningún evento posterior y hoy no está vigente
                     → con la regla nueva volvería tal cual.
  re_decidida_luego  el par tuvo un evento posterior (alguien lo volvió a decidir/revertir).
  vigente            hoy el par está vigente (alguien lo re-decidió igual).

Salida (todo en --out, default `outputs/`):
  match_pisadas_detalle_<ts>.csv       una fila por decisión pisada (histórico completo)
  match_pisadas_por_usuaria_<ts>.csv   resumen por usuaria, alcance histórico y 06–16/11
  match_restauracion_<ts>.csv          plan de scripts/restore_match_pisadas.py (regla SOLO
                                       AGREGAR: inserta lo perdido, no mueve créditos) + excluidos
  match_ranking_simulado_<ts>.csv      ranking actual vs ranking tras la restauración (nadie baja)

Nota: la clasificación de pisadas reproduce la regla VIEJA (una fila por descripción) y se
valida contra la tabla; después del deploy por par esa validación deja de coincidir (es
esperable). El plan de restauración y el ranking usan la reproducción por par y valen siempre.

Uso (PowerShell, una línea, desde la raíz):
    $env:DATABASE_URL="<DATABASE_URL_EXTERNAL>"; .\\.venv\\Scripts\\python.exe diagnose_match_pisadas_readonly.py; Remove-Item Env:DATABASE_URL
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import sys
from collections import Counter, defaultdict

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402

# Misma reproducción y mismo plan que aplica la restauración (números idénticos).
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts"))
import restore_match_pisadas as RS  # noqa: E402

TZ_OFF = 3  # ART = UTC-3
VENT_INI = dt.date(2026, 11, 6)
VENT_FIN = dt.date(2026, 11, 16)  # inclusive
DEC = ("homologado", "descartado")


def art(ts: dt.datetime | str | None) -> dt.datetime | None:
    if ts is None:
        return None
    if isinstance(ts, str):  # SQLite devuelve texto con text(); Postgres, datetime
        ts = dt.datetime.fromisoformat(ts)
    return ts - dt.timedelta(hours=TZ_OFF)


def en_ventana(ts_utc: dt.datetime | None) -> bool:
    a = art(ts_utc)
    return a is not None and VENT_INI <= a.date() <= VENT_FIN


def fmt(ts: dt.datetime | None) -> str:
    return "" if ts is None else art(ts).strftime("%Y-%m-%d %H:%M:%S")


# ──────────────────────────────────────────────────────────────────────────────
# Carga (solo SELECT)
# ──────────────────────────────────────────────────────────────────────────────
def _engine(db_url: str):
    if db_url.startswith("postgres://"):
        db_url = "postgresql://" + db_url[len("postgres://"):]
    url = make_url(db_url)
    opts = "-c statement_timeout=180000"
    if url.drivername.startswith("postgresql"):
        opts += " -c default_transaction_read_only=on"
        eng = create_engine(url, pool_pre_ping=True, connect_args={"options": opts})
    else:  # SQLite local (para probar): sin options
        eng = create_engine(url)
    print(f"[INFO] DB: {url.render_as_string(hide_password=True)}  (SOLO LECTURA)")
    return eng


def cargar(eng):
    with eng.connect() as c:
        ev = c.execute(text(
            "SELECT id, producto_plataforma, decision, codigo_elegido, usuario, created_at "
            "FROM match_homologacion_eventos ORDER BY created_at, id"
        )).all()
        h = c.execute(text(
            "SELECT producto_plataforma, codigo_elegido, decision, usuario, updated_at "
            "FROM match_homologaciones"
        )).all()
        rid = c.execute(text(
            "SELECT id FROM match_import_runs WHERE status = 'approved' "
            "ORDER BY finished_at DESC, id DESC LIMIT 1"
        )).scalar()
        pares_run = set()
        total_prop = 0
        if rid is not None:
            for p, cod in c.execute(text(
                "SELECT producto_plataforma, candidato_codigo FROM match_propuestas "
                "WHERE import_run_id = :r AND coalesce(candidato_codigo,'') <> ''"
            ), {"r": rid}):
                pares_run.add((p, cod))
                total_prop += 1
        nombres = {}
        for email, fn, n in c.execute(text("SELECT email, full_name, name FROM users")):
            if email:
                nombres[email.strip().lower()] = fn or n or ""
    return ev, h, rid, pares_run, total_prop, nombres


# ──────────────────────────────────────────────────────────────────────────────
# Reproducción de la bitácora
# ──────────────────────────────────────────────────────────────────────────────
def reproducir(ev, h):
    con_eventos = {e.producto_plataforma for e in ev}
    # Semilla: filas vigentes sin ningún evento (anteriores a la bitácora).
    cur: dict[str, dict] = {}       # regla ACTUAL: producto -> decisión vigente
    par: dict[tuple, dict] = {}     # regla PROPUESTA: (producto, codigo) -> decisión
    sin_ev = 0
    for r in h:
        if r.producto_plataforma not in con_eventos:
            sin_ev += 1
            d = {"codigo": r.codigo_elegido or "", "decision": r.decision, "usuario": r.usuario,
                 "ts": r.updated_at, "ev_id": None}
            cur[r.producto_plataforma] = d
            par[(r.producto_plataforma, d["codigo"])] = dict(d)

    ultimo_ev_par: dict[tuple, int] = {}   # par -> id del último evento que lo tocó
    pisadas: list[dict] = []
    anom = Counter()
    for e in ev:
        prod, cod = e.producto_plataforma, (e.codigo_elegido or "")
        if e.decision in ("papelera_eliminado", "restaurado"):
            continue
        if e.decision == "revertido":
            prev = cur.pop(prod, None)
            if prev is None:
                anom["revertido_sin_fila_previa"] += 1
            elif prev["codigo"] != cod:
                anom["revertido_codigo_distinto_a_fila"] += 1
            par.pop((prod, cod), None)
            ultimo_ev_par[(prod, cod)] = e.id
            continue
        if e.decision not in DEC:
            anom[f"tipo_desconocido:{e.decision}"] += 1
            continue
        if not cod:
            anom["decision_sin_codigo"] += 1

        prev = cur.get(prod)
        if prev is not None:
            mismo_par = prev["codigo"] == cod
            otra = (prev["usuario"] or "").lower() != (e.usuario or "").lower()
            tipo = None
            if not mismo_par:
                tipo = "pisada_otra_par_distinto" if otra else "pisada_propia_par_distinto"
            elif otra:
                tipo = "mismo_par_otra_misma_dec" if prev["decision"] == e.decision else "mismo_par_otra_cambio"
            if tipo:
                pisadas.append({
                    "tipo": tipo,
                    "producto_plataforma": prod,
                    "codigo_original": prev["codigo"],
                    "decision_original": prev["decision"],
                    "usuaria_original": prev["usuario"],
                    "ts_original": prev["ts"],
                    "ev_original": prev["ev_id"],
                    "codigo_nuevo": cod,
                    "decision_nueva": e.decision,
                    "usuaria_que_piso": e.usuario,
                    "ts_pisada": e.created_at,
                    "ev_pisada": e.id,
                })
        nueva = {"codigo": cod, "decision": e.decision, "usuario": e.usuario,
                 "ts": e.created_at, "ev_id": e.id}
        cur[prod] = nueva
        # Regla propuesta: mismo par + misma decisión → idempotente, conserva autora y fecha.
        pp = par.get((prod, cod))
        if pp is None or pp["decision"] != e.decision:
            par[(prod, cod)] = dict(nueva)
        ultimo_ev_par[(prod, cod)] = e.id
    return cur, par, pisadas, ultimo_ev_par, anom, sin_ev


def validar(cur, h):
    """La reproducción con la regla ACTUAL debe dar exactamente match_homologaciones."""
    real = {r.producto_plataforma: r for r in h}
    faltan = [p for p in real if p not in cur]
    sobran = [p for p in cur if p not in real]
    distintas = [p for p in real if p in cur and (
        (real[p].codigo_elegido or "") != cur[p]["codigo"]
        or real[p].decision != cur[p]["decision"]
        or (real[p].usuario or "").lower() != (cur[p]["usuario"] or "").lower())]
    return faltan, sobran, distintas


# ──────────────────────────────────────────────────────────────────────────────
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db-url", default=os.getenv("DATABASE_URL"))
    ap.add_argument("--out", default="outputs")
    args = ap.parse_args()
    if not args.db_url:
        print("[ERROR] Falta DATABASE_URL (o --db-url).")
        return 2

    eng = _engine(args.db_url)
    ev, h, rid, pares_run, total_prop, nombres = cargar(eng)
    print(f"[INFO] eventos={len(ev):,}  filas vigentes={len(h):,}  corrida vigente={rid}  "
          f"propuestas={total_prop:,}  usuarios={len(nombres):,}")

    cur, par, pisadas, ult, anom, sin_ev = reproducir(ev, h)
    faltan, sobran, distintas = validar(cur, h)
    print("\n== Validación de la reproducción (regla ACTUAL vs match_homologaciones) ==")
    print(f"   filas sin eventos (semilla): {sin_ev:,}")
    print(f"   faltan={len(faltan):,}  sobran={len(sobran):,}  distintas={len(distintas):,}"
          + ("   ✓ coincide exacto" if not (faltan or sobran or distintas) else "   ⚠️ NO coincide: revisar antes de usar los números"))
    for p in (faltan + sobran + distintas)[:10]:
        print(f"     · {p[:90]!r}")
    if anom:
        print(f"   anomalías bitácora: {dict(anom)}")

    # Estado hoy de cada decisión pisada
    for x in pisadas:
        clave = (x["producto_plataforma"], x["codigo_original"])
        vig = cur.get(x["producto_plataforma"])
        if vig is not None and vig["codigo"] == x["codigo_original"]:
            x["estado_hoy"] = "vigente"
        elif ult.get(clave) == x["ev_original"] and x["ev_original"] is not None:
            x["estado_hoy"] = "restaurable"
        elif x["ev_original"] is None and clave not in ult:
            x["estado_hoy"] = "restaurable"   # semilla sin eventos, nunca más tocada
        else:
            x["estado_hoy"] = "re_decidida_luego"
        x["en_ventana"] = en_ventana(x["ts_pisada"])
        x["par_en_corrida_vigente"] = clave in pares_run
        if x["tipo"].startswith("mismo_par"):
            x["estado_hoy"] = "n/a (mismo par)"

    # Pares a restaurar = plan de scripts/restore_match_pisadas.py (regla SOLO AGREGAR):
    # se insertan los pares que hoy no están; NUNCA se modifica una fila existente (no se
    # mueve ningún crédito). Excluye los descartes a propósito del mismo par.
    st_par = RS.reproducir_por_par(ev)
    insertar, excluidos = RS.plan(st_par, h, {k: None for k in pares_run})
    restaurar = [{**r, "accion": "insertar"} for r in insertar] + \
                [{**r, "accion": "excluido"} for r in excluidos]
    homol_por_prod = defaultdict(set)
    for r in h:
        if r.decision == "homologado":
            homol_por_prod[r.producto_plataforma].add(r.codigo_elegido or "")
    for r in insertar:
        if r["decision"] == "homologado":
            homol_por_prod[r["producto_plataforma"]].add(r["codigo_elegido"])
    for r in restaurar:
        vp = cur.get(r["producto_plataforma"])
        r["vigente_hoy_en_la_descripcion"] = (
            f"{vp['decision']}:{vp['codigo']} ({vp['usuario']})" if vp else "")
        r["descripcion_con_2+_homologados"] = len(homol_por_prod[r["producto_plataforma"]]) > 1

    # ── Por usuaria ──────────────────────────────────────────────────────────
    usuarios = {(e.usuario or "") for e in ev} | {(r.usuario or "") for r in h}
    filas_u = []
    for alcance in ("historico", f"{VENT_INI:%d/%m}-{VENT_FIN:%d/%m}"):
        hist = alcance == "historico"
        tom = Counter()
        for e in ev:
            if e.decision in DEC and (hist or en_ventana(e.created_at)):
                tom[(e.usuario, e.decision)] += 1
        per = Counter()
        for x in pisadas:
            if hist or x["en_ventana"]:
                u = x["usuaria_original"]
                per[(u, x["tipo"], x["decision_original"])] += 1
                if x["estado_hoy"] == "restaurable":
                    per[(u, "restaurable", x["decision_original"])] += 1
        for u in sorted(usuarios):
            vig_h = sum(1 for r in h if r.usuario == u and r.decision == "homologado")
            vig_d = sum(1 for r in h if r.usuario == u and r.decision == "descartado")
            filas_u.append({
                "alcance": alcance, "usuaria": u, "nombre": nombres.get(u.lower(), ""),
                "tomadas_homologado": tom[(u, "homologado")],
                "tomadas_descartado": tom[(u, "descartado")],
                "vigentes_homologado_hoy": vig_h, "vigentes_descartado_hoy": vig_d,
                "perdidas_por_otra_homol": per[(u, "pisada_otra_par_distinto", "homologado")],
                "perdidas_por_otra_desc": per[(u, "pisada_otra_par_distinto", "descartado")],
                "perdidas_propias_homol": per[(u, "pisada_propia_par_distinto", "homologado")],
                "perdidas_propias_desc": per[(u, "pisada_propia_par_distinto", "descartado")],
                "credito_tomado_por_otra_mismo_par": per[(u, "mismo_par_otra_misma_dec", "homologado")]
                + per[(u, "mismo_par_otra_misma_dec", "descartado")],
                "cambiadas_por_otra_mismo_par": per[(u, "mismo_par_otra_cambio", "homologado")]
                + per[(u, "mismo_par_otra_cambio", "descartado")],
                "restaurables_homol": per[(u, "restaurable", "homologado")],
                "restaurables_desc": per[(u, "restaurable", "descartado")],
            })

    # ── Ranking actual vs simulado ───────────────────────────────────────────
    rk_act = Counter(r.usuario for r in h
                     if r.decision == "homologado" and (r.producto_plataforma, r.codigo_elegido or "") in pares_run)
    suma = Counter(r["usuario"] for r in insertar
                   if r["decision"] == "homologado" and r["par_en_corrida_vigente"])
    rk_new = Counter({u: rk_act[u] + suma[u] for u in set(rk_act) | set(suma)})
    bajan = {u: (rk_act[u], rk_new[u]) for u in rk_act if rk_new[u] < rk_act[u]}
    ranking = []
    for u in set(rk_act) | set(rk_new):
        ranking.append({"usuaria": u, "nombre": nombres.get((u or "").lower(), ""),
                        "ranking_actual": rk_act[u], "ranking_regla_nueva": rk_new[u],
                        "diferencia": rk_new[u] - rk_act[u]})
    ranking.sort(key=lambda r: (-r["ranking_regla_nueva"], r["usuaria"]))
    pos_act = {r["usuaria"]: i + 1 for i, r in enumerate(sorted(ranking, key=lambda r: (-r["ranking_actual"], r["usuaria"])))}
    for i, r in enumerate(ranking):
        r["puesto_nuevo"], r["puesto_actual"] = i + 1, pos_act[r["usuaria"]]

    homol_act = sum(rk_act.values())
    homol_new = sum(rk_new.values())
    desc_doble = sum(1 for p, cs in homol_por_prod.items() if len(cs) > 1)
    excl_homol = Counter(r["usuario"] for r in excluidos if r["decision"] == "homologado")

    # ── Salida ───────────────────────────────────────────────────────────────
    os.makedirs(args.out, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M")

    def _csv(nombre, filas, cols):
        path = os.path.join(args.out, f"{nombre}_{ts}.csv")
        with open(path, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.DictWriter(f, fieldnames=cols, delimiter=";", extrasaction="ignore")
            w.writeheader()
            for r in filas:
                w.writerow(r)
        print(f"   → {os.path.abspath(path)}  ({len(filas):,} filas)")

    det = [{**x, "fecha_original_art": fmt(x["ts_original"]), "fecha_pisada_art": fmt(x["ts_pisada"])}
           for x in pisadas]
    print("\n== CSV ==")
    _csv("match_pisadas_detalle", det, [
        "tipo", "estado_hoy", "en_ventana", "par_en_corrida_vigente", "producto_plataforma",
        "codigo_original", "decision_original", "usuaria_original", "fecha_original_art",
        "codigo_nuevo", "decision_nueva", "usuaria_que_piso", "fecha_pisada_art",
        "ev_original", "ev_pisada"])
    _csv("match_pisadas_por_usuaria", filas_u, list(filas_u[0].keys()) if filas_u else ["alcance"])
    _csv("match_restauracion", restaurar, [
        "accion", "motivo", "producto_plataforma", "codigo_elegido", "decision", "usuario",
        "fecha_decision_art", "par_en_corrida_vigente", "vigente_hoy_en_la_descripcion",
        "descripcion_con_2+_homologados", "historia"])
    _csv("match_ranking_simulado", ranking, [
        "puesto_nuevo", "puesto_actual", "usuaria", "nombre", "ranking_actual",
        "ranking_regla_nueva", "diferencia"])

    print("\n== Resumen de pisadas (histórico | 06–16/11) ==")
    for t in ("pisada_otra_par_distinto", "pisada_propia_par_distinto",
              "mismo_par_otra_misma_dec", "mismo_par_otra_cambio"):
        tot = [x for x in pisadas if x["tipo"] == t]
        win = [x for x in tot if x["en_ventana"]]
        print(f"   {t:<28} {len(tot):>6,} | {len(win):>6,}   "
              f"(homologados: {sum(x['decision_original'] == 'homologado' for x in tot):,} | "
              f"{sum(x['decision_original'] == 'homologado' for x in win):,})")
    hd = [x for x in pisadas if x["decision_original"] == "homologado" and x["decision_nueva"] == "descartado"]
    print("\n   Homologado reemplazado por descarte, por tipo y estado hoy (histórico | ventana):")
    for k, n in sorted(Counter((x["tipo"], x["estado_hoy"]) for x in hd).items()):
        nw = sum(1 for x in hd if (x["tipo"], x["estado_hoy"]) == k and x["en_ventana"])
        print(f"     {k[0]:<28} {k[1]:<20} {n:>5,} | {nw:>5,}")

    print("\n   Por usuaria (alcance 06–16/11):")
    print(f"   {'usuaria':<40} {'tomadas':>8} {'perd.otra':>9} {'perd.prop':>9} {'restaur.':>8}")
    for r in filas_u:
        if r["alcance"] == "historico":
            continue
        tom = r["tomadas_homologado"] + r["tomadas_descartado"]
        po = r["perdidas_por_otra_homol"] + r["perdidas_por_otra_desc"]
        pp = r["perdidas_propias_homol"] + r["perdidas_propias_desc"]
        rs = r["restaurables_homol"] + r["restaurables_desc"]
        if tom or po or pp:
            print(f"   {r['usuaria'][:40]:<40} {tom:>8,} {po:>9,} {pp:>9,} {rs:>8,}")

    print("\n== Ranking y avance ==")
    print(f"   homologadas que cuentan hoy: {homol_act:,} → con regla nueva: {homol_new:,}")
    if total_prop:
        print(f"   % avance: {homol_act * 100 / total_prop:.1f}% → {homol_new * 100 / total_prop:.1f}%  (sobre {total_prop:,} propuestas)")
    ins = insertar
    print(f"   regla SOLO AGREGAR: pares a insertar: {len(ins):,} "
          f"(homologado {sum(r['decision'] == 'homologado' for r in ins):,} / "
          f"descartado {sum(r['decision'] == 'descartado' for r in ins):,}; "
          f"fuera de la corrida vigente {sum(not r['par_en_corrida_vigente'] for r in ins):,})")
    print(f"   excluidos (descarte a propósito del mismo par / sin código): {len(excluidos):,} "
          f"(de ellos homologados por usuaria: {dict(excl_homol) or 0})")
    print("   créditos que se mueven: 0 (no se modifica ninguna fila existente)")
    print(f"   descripciones con 2+ códigos homologados tras restaurar: {desc_doble:,} (permitido por la regla nueva)")
    print(f"\n   {'#':>3} {'antes':>5}  {'usuaria':<40} {'actual':>7} {'nuevo':>7} {'dif':>5}")
    for r in ranking:
        print(f"   {r['puesto_nuevo']:>3} {r['puesto_actual']:>5}  {r['usuaria'][:40]:<40} "
              f"{r['ranking_actual']:>7,} {r['ranking_regla_nueva']:>7,} {r['diferencia']:>+5}")
    print(f"\n   Verificación: {'⚠️ BAJAN ' + str(bajan) if bajan else 'nadie baja en el ranking ✓'}")
    print("\n✅ Fin (solo lectura).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
