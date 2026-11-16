"""API del módulo Match (Mercado Privado) — homologación asistida.

Sirve el maestro de artículos y el detalle de candidatas SIEMPRE paginado desde la
tabla compacta `match_propuestas` (corrida vigente). Persiste decisiones de
homologación en `match_homologaciones` (una fila por PAR descripción + código: una
descripción puede quedar homologada con varios artículos) + bitácora
`match_homologacion_eventos`.

Seguridad:
  - Acceso gobernado por el sistema de permisos declarativo (module_access): claves
    INDEPENDIENTES por mercado (mercado_privado.match / mercado_publico.match); la API
    compartida acepta a quien tenga AL MENOS UNA de las dos.
  - Kill-switch `MATCH_ENABLED`: si está OFF, la API responde 404.
  - El `usuario` de cada decisión se SELLA server-side desde la sesión; NUNCA del body.
"""
from __future__ import annotations

import datetime as dt
import logging

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from web_comparativas.match import MATCH_ENABLED
from web_comparativas.match.models import (
    DECISION_DESCARTADO,
    DECISION_HOMOLOGADO,
    DECISION_REVERTIDO,
    EVENTO_PAPELERA_ELIMINADO,
    MatchHomologacion,
    MatchHomologacionEvento,
)
from web_comparativas.match.service import (
    DEFAULT_PAGE_SIZE,
    detalle_articulo,
    exportar_reporte_bytes,
    latest_approved_run,
    listar_articulos,
    match_desempeno,
    match_negocios,
    match_papelera,
    match_resumen,
)
from web_comparativas.models import User
from web_comparativas.policy import can_access

router = APIRouter(prefix="/api/mercado-privado/match", tags=["match"])
logger = logging.getLogger("wc.match.api")

# Permiso INDEPENDIENTE por mercado (mercado_privado.match / mercado_publico.match),
# pero la API es COMPARTIDA (misma vista y data desde ambos sidebars): alcanza con
# tener AL MENOS UNA de las dos claves. Cada RUTA de página sí exige su clave propia
# (ver legacy_routes).
def _perm_match(request: Request):
    user = getattr(request.state, "user", None)
    if not user:
        raise HTTPException(status_code=401, detail="No autenticado")
    if not (can_access(user, "mercado_privado.match") or can_access(user, "mercado_publico.match")):
        raise HTTPException(status_code=403, detail="Sección no autorizada para este usuario.")
    return user


AllowedUser = Depends(_perm_match)

# Gate de ESCRITURA: regla vigente del proyecto — en visualización Gerente se iguala a
# Auditor, pero en escritura Gerente queda AFUERA (igual que auditor/visor, solo lectura).
# Escriben decisiones: admin, analista y supervisor.
_WRITE_ROLES = {"admin", "administrator", "administrador", "analista", "analyst", "supervisor"}


def _require_match_write(request: Request):
    user = _perm_match(request)
    role = (getattr(user, "role", "") or "").strip().lower()
    if role not in _WRITE_ROLES:
        raise HTTPException(
            status_code=403,
            detail="Solo lectura: tu rol no puede registrar decisiones de Match.",
        )
    return user


AllowedWriter = Depends(_require_match_write)


def get_db(request: Request) -> Session:
    db = getattr(request.state, "db", None)
    if db is None:
        raise HTTPException(status_code=500, detail="No hay sesión de base de datos disponible.")
    return db


def _require_enabled() -> None:
    if not MATCH_ENABLED():
        raise HTTPException(status_code=404, detail="Módulo Match deshabilitado.")


def _sello_usuario(user) -> str:
    """Sello server-side del usuario logueado. NUNCA se toma del body."""
    usuario = getattr(user, "email", None) or getattr(user, "username", None)
    if not usuario:
        raise HTTPException(status_code=401, detail="Usuario sin identidad en la sesión.")
    return usuario


# ──────────────────────────────────────────────────────────────────────────────
# Lecturas (paginadas)
# ──────────────────────────────────────────────────────────────────────────────

@router.get("/articulos")
def match_articulos(
    _user=AllowedUser,
    db: Session = Depends(get_db),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=DEFAULT_PAGE_SIZE, ge=1, le=200),
    q: str | None = Query(default=None),
    nivel: str | None = Query(default=None),
    negocio: str | None = Query(default=None),
    subnegocio: str | None = Query(default=None),
):
    """Maestro de artículos Suizo (paginado) de la corrida vigente."""
    _require_enabled()
    data = listar_articulos(
        db, page=page, page_size=page_size, q=q, nivel=nivel,
        negocio=negocio, subnegocio=subnegocio,
    )
    return {"ok": True, "data": data}


@router.get("/negocios")
def match_negocios_endpoint(
    _user=AllowedUser,
    db: Session = Depends(get_db),
):
    """Árbol {negocio: [subnegocios]} para los desplegables en cascada."""
    _require_enabled()
    return {"ok": True, "data": match_negocios(db)}


@router.get("/articulo")
def match_articulo_detalle(
    _user=AllowedUser,
    db: Session = Depends(get_db),
    codigo: str = Query(..., min_length=1, description="candidato_codigo (código Suizo)"),
):
    """Detalle de un artículo: sus descripciones de portal con estado de homologación."""
    _require_enabled()
    data = detalle_articulo(db, candidato_codigo=codigo.strip())
    return {"ok": True, "data": data}


@router.get("/resumen")
def match_resumen_endpoint(
    _user=AllowedUser,
    db: Session = Depends(get_db),
):
    """Resumen AGREGADO de la corrida vigente (encabezado del módulo)."""
    _require_enabled()
    data = match_resumen(db)
    return {"ok": True, "data": data}


@router.get("/exportar")
def match_exportar(
    user=AllowedUser,
    db: Session = Depends(get_db),
):
    """Descarga un .xlsx (una hoja) con TODAS las propuestas de la corrida vigente:
    mismas columnas que el Excel de entrada + 'homologado'/'descartado' al final.
    SOLO LECTURA: genera el archivo en memoria, no escribe en app.db (corre con el server
    vivo). Identidad del usuario tomada server-side (auditoría)."""
    _require_enabled()
    usuario = _sello_usuario(user)
    bio, rid, filas = exportar_reporte_bytes(db)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M")
    fname = f"match_reporte_{ts}.xlsx"
    logger.info("[MATCH][API] exportar run=%s filas=%s por=%s", rid, filas, usuario)
    return StreamingResponse(
        bio,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@router.get("/desempeno")
def match_desempeno_endpoint(
    user=AllowedUser,
    db: Session = Depends(get_db),
    limite: int = Query(default=8, ge=1, le=50),
):
    """Tablero de DESEMPEÑO de la corrida vigente (datos reales): posición del
    usuario, homologadas/hoy/semana, avance del equipo y ranking por conteo.
    Identidad del usuario tomada server-side, nunca del body."""
    _require_enabled()
    actual = getattr(user, "email", None) or getattr(user, "username", None)
    data = match_desempeno(db, usuario=actual, limite=limite)
    return {"ok": True, "data": data}


# ──────────────────────────────────────────────────────────────────────────────
# Decisiones POR PAR (producto_plataforma, codigo_elegido) + bitácora. Usuario sellado
# server-side. Regla de negocio (nov-2026): una descripción se homologa con TODOS los
# artículos que sirvan → decidir otra candidata de la misma descripción NO pisa nada.
# ──────────────────────────────────────────────────────────────────────────────

class HomologarBody(BaseModel):
    producto_plataforma: str = Field(..., min_length=1)
    codigo_elegido: str | None = None       # = candidato_codigo del par (obligatorio)
    descripcion_elegida: str | None = None
    # True = la usuaria vio el aviso "Ya la decidió X como …" y confirmó reemplazar.
    confirmar: bool = False
    # NB: NO existe campo `usuario` a propósito: se sella server-side desde la sesión.


class DescartarBody(BaseModel):
    producto_plataforma: str = Field(..., min_length=1)
    codigo_elegido: str | None = None       # = candidato_codigo del par (obligatorio)
    confirmar: bool = False


def _nombre_usuario(db: Session, usuario: str | None) -> str:
    """Nombre visible para el aviso (full_name / name; si no, el email)."""
    if not usuario:
        return ""
    row = db.execute(
        select(User.full_name, User.name).where(func.lower(User.email) == usuario.strip().lower())
    ).first()
    if row and (row.full_name or row.name):
        return row.full_name or row.name
    return usuario


def _mismo_usuario(a: str | None, b: str | None) -> bool:
    return (a or "").strip().lower() == (b or "").strip().lower()


def _codigo_obligatorio(codigo: str | None) -> str:
    cod = (codigo or "").strip()
    if not cod:
        raise HTTPException(status_code=422, detail="codigo_elegido vacío: la decisión es por par (descripción + código).")
    return cod


class ConflictoDecision(Exception):
    """El MISMO par ya lo decidió otra usuaria con otra decisión (y no vino `confirmar`).
    No se usa HTTPException: el handler global de la app aplana `detail` a texto en
    /api/*; el endpoint arma el 409 con el detalle estructurado para el aviso."""

    def __init__(self, payload: dict):
        super().__init__(payload.get("mensaje"))
        self.payload = payload


def _respuesta_conflicto(exc: ConflictoDecision) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={"ok": False, "status": 409, "error": exc.payload["mensaje"], "detail": exc.payload},
    )


def _decidir_par(
    db: Session,
    *,
    producto_plataforma: str,
    codigo_elegido: str,
    decision: str,
    usuario: str,
    descripcion_elegida: str | None,
    run_id: int | None,
    confirmar: bool,
) -> dict:
    """Upsert POR PAR + evento append-only. Devuelve {row, resultado, previa}.

      - par sin decisión               → inserta (resultado 'nueva').
      - par con la MISMA decisión      → NO hace nada: conserva autora y fecha ('sin_cambios').
      - par con OTRA decisión, misma
        usuaria                        → actualiza ('cambiada').
      - par con OTRA decisión de OTRA
        usuaria y sin `confirmar`      → ConflictoDecision: 409 con quién/qué/cuándo (aviso).
      - ídem con `confirmar`           → actualiza ('reemplazada').
    Las demás candidatas de la misma descripción no se tocan.
    """
    def _buscar():
        return db.execute(
            select(MatchHomologacion).where(
                MatchHomologacion.producto_plataforma == producto_plataforma,
                MatchHomologacion.codigo_elegido == codigo_elegido,
            )
        ).scalar_one_or_none()

    for intento in (1, 2):
        existente = _buscar()
        if existente is not None and existente.decision == decision:
            return {"row": existente, "resultado": "sin_cambios", "previa": None}

        previa = None
        if existente is not None:
            previa = {"decision": existente.decision, "usuario": existente.usuario,
                      "updated_at": existente.updated_at.isoformat() if existente.updated_at else None}
            if not _mismo_usuario(existente.usuario, usuario) and not confirmar:
                raise ConflictoDecision({
                    "conflicto": True,
                    "mensaje": (f"Ya la decidió {_nombre_usuario(db, existente.usuario)} como "
                                f"{existente.decision}."),
                    "decision_existente": existente.decision,
                    "usuario_existente": existente.usuario,
                    "nombre_existente": _nombre_usuario(db, existente.usuario),
                    "updated_at": previa["updated_at"],
                    "producto_plataforma": producto_plataforma,
                    "codigo_elegido": codigo_elegido,
                })

        now = dt.datetime.utcnow()
        if existente is None:
            existente = MatchHomologacion(
                producto_plataforma=producto_plataforma,
                codigo_elegido=codigo_elegido,
                descripcion_elegida=descripcion_elegida,
                decision=decision,
                usuario=usuario,
                import_run_id=run_id,
                created_at=now,
                updated_at=now,
            )
            db.add(existente)
            resultado = "nueva"
        else:
            resultado = "cambiada" if _mismo_usuario(existente.usuario, usuario) else "reemplazada"
            if descripcion_elegida is not None:
                existente.descripcion_elegida = descripcion_elegida
            existente.decision = decision
            existente.usuario = usuario
            existente.import_run_id = run_id
            existente.updated_at = now

        db.add(MatchHomologacionEvento(
            producto_plataforma=producto_plataforma,
            decision=decision,
            codigo_elegido=codigo_elegido,
            usuario=usuario,
            created_at=now,
        ))
        try:
            db.commit()
        except IntegrityError:
            # Carrera: otra request insertó el MISMO par entre el SELECT y el INSERT.
            # Se reintenta UNA vez leyendo la fila que ganó (aplica las mismas reglas).
            db.rollback()
            if intento == 2:
                raise
            continue
        db.refresh(existente)
        return {"row": existente, "resultado": resultado, "previa": previa}
    raise RuntimeError("inalcanzable")


def _respuesta_decision(r: dict) -> dict:
    row = r["row"]
    return {
        "ok": True,
        "resultado": r["resultado"],          # nueva | sin_cambios | cambiada | reemplazada
        "noop": r["resultado"] == "sin_cambios",
        "decision": row.decision,
        "producto_plataforma": row.producto_plataforma,
        "codigo_elegido": row.codigo_elegido,
        "usuario": row.usuario,
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
        "previa": r["previa"],
    }


def _run_id_vigente(db: Session) -> int | None:
    latest = latest_approved_run(db)
    return latest.id if latest else None


@router.post("/homologar")
def match_homologar(
    request: Request,
    user=AllowedWriter,
    db: Session = Depends(get_db),
    body: HomologarBody = Body(...),
):
    """Homologa el PAR (descripción de portal, código). Usuario sellado server-side.
    Si el par ya está homologado no cambia nada (conserva autora y fecha); si otra
    usuaria lo había descartado responde 409 salvo `confirmar`."""
    _require_enabled()
    usuario = _sello_usuario(user)
    producto = body.producto_plataforma.strip()
    if not producto:
        raise HTTPException(status_code=422, detail="producto_plataforma vacío.")
    codigo = _codigo_obligatorio(body.codigo_elegido)

    try:
        r = _decidir_par(
            db,
            producto_plataforma=producto,
            codigo_elegido=codigo,
            decision=DECISION_HOMOLOGADO,
            usuario=usuario,
            descripcion_elegida=body.descripcion_elegida,
            run_id=_run_id_vigente(db),
            confirmar=body.confirmar,
        )
    except ConflictoDecision as exc:
        logger.info("[MATCH][API] homologar CONFLICTO producto=%r codigo=%s por=%s existente=%s/%s",
                    producto[:80], codigo, usuario, exc.payload["decision_existente"],
                    exc.payload["usuario_existente"])
        return _respuesta_conflicto(exc)
    logger.info("[MATCH][API] homologar producto=%r por=%s codigo=%s resultado=%s",
                producto[:80], usuario, codigo, r["resultado"])
    return _respuesta_decision(r)


@router.post("/descartar")
def match_descartar(
    request: Request,
    user=AllowedWriter,
    db: Session = Depends(get_db),
    body: DescartarBody = Body(...),
):
    """Descarta el PAR (descripción de portal, código): ese artículo no sirve para esa
    descripción. No toca otras candidatas de la descripción. Mismas reglas que homologar."""
    _require_enabled()
    usuario = _sello_usuario(user)
    producto = body.producto_plataforma.strip()
    if not producto:
        raise HTTPException(status_code=422, detail="producto_plataforma vacío.")
    codigo = _codigo_obligatorio(body.codigo_elegido)

    try:
        r = _decidir_par(
            db,
            producto_plataforma=producto,
            codigo_elegido=codigo,
            decision=DECISION_DESCARTADO,
            usuario=usuario,
            descripcion_elegida=None,
            run_id=_run_id_vigente(db),
            confirmar=body.confirmar,
        )
    except ConflictoDecision as exc:
        logger.info("[MATCH][API] descartar CONFLICTO producto=%r codigo=%s por=%s existente=%s/%s",
                    producto[:80], codigo, usuario, exc.payload["decision_existente"],
                    exc.payload["usuario_existente"])
        return _respuesta_conflicto(exc)
    logger.info("[MATCH][API] descartar producto=%r por=%s codigo=%s resultado=%s",
                producto[:80], usuario, codigo, r["resultado"])
    return _respuesta_decision(r)


class RevertirBody(BaseModel):
    producto_plataforma: str = Field(..., min_length=1)
    # Código del par a revertir. Opcional SOLO por compatibilidad con pestañas abiertas
    # con el JS viejo: sin código se acepta si la descripción tiene UNA sola decisión.
    codigo_elegido: str | None = None


def _resolver_par(db: Session, producto: str, codigo: str | None) -> MatchHomologacion | None:
    """Fila del par. Sin código: la única decisión de la descripción (422 si hay varias)."""
    q = select(MatchHomologacion).where(MatchHomologacion.producto_plataforma == producto)
    cod = (codigo or "").strip()
    if cod:
        return db.execute(q.where(MatchHomologacion.codigo_elegido == cod)).scalar_one_or_none()
    filas = db.execute(q).scalars().all()
    if len(filas) > 1:
        raise HTTPException(
            status_code=422,
            detail="La descripción tiene varias decisiones: falta codigo_elegido para saber cuál revertir.",
        )
    return filas[0] if filas else None


@router.post("/revertir")
def match_revertir(
    user=AllowedWriter,
    db: Session = Depends(get_db),
    body: RevertirBody = Body(...),
):
    """Revierte la decisión vigente del PAR: ELIMINA esa fila de `match_homologaciones`
    (sea 'homologado' o 'descartado') y deja un evento 'revertido' con el código. Las
    otras candidatas de la descripción no se tocan. Idempotente: si ya no hay decisión,
    responde OK. Usuario sellado server-side."""
    _require_enabled()
    usuario = _sello_usuario(user)
    producto = body.producto_plataforma.strip()
    if not producto:
        raise HTTPException(status_code=422, detail="producto_plataforma vacío.")

    existente = _resolver_par(db, producto, body.codigo_elegido)
    decision_previa = existente.decision if existente is not None else None
    codigo = existente.codigo_elegido if existente is not None else (body.codigo_elegido or "").strip() or None
    revertido = False
    if existente is not None:
        db.execute(delete(MatchHomologacion).where(MatchHomologacion.id == existente.id))
        db.add(MatchHomologacionEvento(
            producto_plataforma=producto,
            decision=DECISION_REVERTIDO,
            codigo_elegido=codigo,
            usuario=usuario,
            created_at=dt.datetime.utcnow(),
        ))
        revertido = True
    db.commit()

    logger.info("[MATCH][API] revertir producto=%r codigo=%s por=%s previa=%s revertido=%s",
                producto[:80], codigo, usuario, decision_previa, revertido)
    return {
        "ok": True,
        "revertido": revertido,
        "decision_previa": decision_previa,
        "producto_plataforma": producto,
        "codigo_elegido": codigo,
        "usuario": usuario,
    }


# ──────────────────────────────────────────────────────────────────────────────
# Papelera de descartados (recuperable 24h). Calculada, sin esquema nuevo.
# ──────────────────────────────────────────────────────────────────────────────

class PapeleraEliminarBody(BaseModel):
    producto_plataforma: str = Field(..., min_length=1)
    # Código del par (opcional solo por compatibilidad con el JS viejo; ver RevertirBody).
    codigo_elegido: str | None = None


@router.get("/papelera")
def match_papelera_endpoint(
    _user=AllowedUser,
    db: Session = Depends(get_db),
):
    """Descartados en papelera (últimas 24h, sin 'papelera_eliminado')."""
    _require_enabled()
    return {"ok": True, "data": match_papelera(db)}


def _marcar_eliminado(db: Session, producto: str, codigo: str | None, usuario: str,
                      items: list[dict] | None = None) -> bool:
    """Registra evento 'papelera_eliminado' (con el código del par) si ese par está hoy
    en la papelera. Sin código: vale si la descripción tiene UN solo par en papelera.
    Idempotente: si ya no figura en papelera, no agrega nada."""
    if items is None:
        items = match_papelera(db)["items"]
    en_pap = [it for it in items if it["producto_plataforma"] == producto]
    cod = (codigo or "").strip()
    if cod:
        en_pap = [it for it in en_pap if (it.get("candidato_codigo") or "") == cod]
    elif len(en_pap) > 1:
        raise HTTPException(
            status_code=422,
            detail="La descripción tiene varios descartes en papelera: falta codigo_elegido.",
        )
    if not en_pap:
        return False
    db.add(MatchHomologacionEvento(
        producto_plataforma=producto,
        decision=EVENTO_PAPELERA_ELIMINADO,
        codigo_elegido=en_pap[0].get("candidato_codigo"),
        usuario=usuario,
        created_at=dt.datetime.utcnow(),
    ))
    return True


@router.post("/papelera/eliminar")
def match_papelera_eliminar(
    user=AllowedWriter,
    db: Session = Depends(get_db),
    body: PapeleraEliminarBody = Body(...),
):
    """Elimina definitivamente de la papelera el PAR: deja evento 'papelera_eliminado'.
    La fila 'descartado' QUEDA. Usuario server-side. Idempotente."""
    _require_enabled()
    usuario = _sello_usuario(user)
    producto = body.producto_plataforma.strip()
    if not producto:
        raise HTTPException(status_code=422, detail="producto_plataforma vacío.")
    eliminado = _marcar_eliminado(db, producto, body.codigo_elegido, usuario)
    db.commit()
    logger.info("[MATCH][API] papelera/eliminar producto=%r codigo=%s por=%s eliminado=%s",
                producto[:80], body.codigo_elegido, usuario, eliminado)
    return {"ok": True, "eliminado": eliminado, "producto_plataforma": producto,
            "codigo_elegido": body.codigo_elegido}


@router.post("/papelera/vaciar")
def match_papelera_vaciar(
    user=AllowedWriter,
    db: Session = Depends(get_db),
):
    """Vacía la papelera: 'papelera_eliminado' para cada PAR que hoy figura en ella.
    Usuario server-side. Idempotente."""
    _require_enabled()
    usuario = _sello_usuario(user)
    items = match_papelera(db)["items"]
    n = 0
    for it in items:
        if _marcar_eliminado(db, it["producto_plataforma"], it.get("candidato_codigo"), usuario, items):
            n += 1
    db.commit()
    logger.info("[MATCH][API] papelera/vaciar por=%s eliminados=%s", usuario, n)
    return {"ok": True, "eliminados": n}


# ──────────────────────────────────────────────────────────────────────────────
# Push de datos desde local (patrón push_identity / import por chunks de
# Dimensionamiento): TODO se calcula/importa en la PC local y viaja como DATO
# por lotes chicos; acá SOLO se aplica y commitea por lote. Protegido por el
# MISMO token de import de Dimensionamiento (X-Import-Token). NO se gatea por
# MATCH_ENABLED: el push debe poder correr ANTES de encender el módulo.
# ──────────────────────────────────────────────────────────────────────────────

from typing import Any  # noqa: E402

from sqlalchemy import func, text  # noqa: E402
from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: E402
from sqlalchemy.dialects.sqlite import insert as sqlite_insert  # noqa: E402

from web_comparativas.models import IS_SQLITE  # noqa: E402
from web_comparativas.match.models import (  # noqa: E402
    MATCH_RUN_APPROVED,
    MATCH_RUN_PENDING,
    MatchDemandaDesc,
    MatchImportRun,
    MatchMonodrogaMap,
    MatchNegocioMap,
    MatchPropuesta,
)
from web_comparativas.routers.dimensiones_router import verify_import_token  # noqa: E402


def _insert_ignore(model, constraint: str | None = None):
    """INSERT idempotente portable: reintentos tras timeout no rompen con UniqueViolation."""
    if IS_SQLITE:
        return sqlite_insert(model).on_conflict_do_nothing()
    if constraint:
        return pg_insert(model).on_conflict_do_nothing(constraint=constraint)
    return pg_insert(model).on_conflict_do_nothing()


@router.get("/admin/estado")
def match_admin_estado(
    _token: str = Depends(verify_import_token),
    db: Session = Depends(get_db),
):
    """Estado verificable por curl (runbook): corridas, conteos de propuestas de la
    corrida vigente y tamaño de las tablas precalculadas."""
    vigente = latest_approved_run(db)
    pendientes = db.execute(
        select(MatchImportRun.id, MatchImportRun.status, MatchImportRun.rows_inserted)
        .where(MatchImportRun.status == MATCH_RUN_PENDING)
        .order_by(MatchImportRun.id.desc()).limit(5)
    ).all()
    propuestas_vigente = 0
    if vigente is not None:
        propuestas_vigente = int(db.execute(
            select(func.count(MatchPropuesta.id))
            .where(MatchPropuesta.import_run_id == vigente.id)
        ).scalar_one() or 0)
    negocio_map = int(db.execute(select(func.count(MatchNegocioMap.codigo))).scalar_one() or 0)
    demanda_desc = int(db.execute(select(func.count(MatchDemandaDesc.desc_norm))).scalar_one() or 0)
    monodroga_map = int(db.execute(select(func.count(MatchMonodrogaMap.codigo))).scalar_one() or 0)
    try:
        from web_comparativas.migrations import match_homologaciones_estado_unique
        _u = match_homologaciones_estado_unique(db.get_bind())
        por_par = bool(_u["unique_par"] and not _u["unique_producto"])
    except Exception as exc:  # noqa: BLE001 — el estado no debe romper por esto
        por_par = f"error: {exc}"
    return {
        "homologaciones_por_par": por_par,
        "ok": True,
        "match_enabled": MATCH_ENABLED(),
        "run_vigente": vigente.id if vigente else None,
        "run_vigente_filas": propuestas_vigente,
        "runs_pendientes": [{"id": r.id, "status": r.status, "rows": r.rows_inserted} for r in pendientes],
        "match_negocio_map": negocio_map,
        "match_demanda_desc": demanda_desc,
        "match_monodroga_map": monodroga_map,
    }


@router.post("/admin/apply-data-chunk")
def match_admin_apply_data_chunk(
    payload: dict[str, Any] = Body(...),
    _token: str = Depends(verify_import_token),
    db: Session = Depends(get_db),
):
    """Aplica UN LOTE de datos de Match calculados en local. Síncrono, commit por lote,
    reanudable (inserts idempotentes por UNIQUE/PK). kind:
      - 'start'        : crea corrida pending_approval -> {run_id}. Con payload.resume_run
                         devuelve esa corrida sin crear una nueva (reanudación).
      - 'propuestas'   : payload.run_id + payload.rows [dicts de match_propuestas].
      - 'negocio-map'  : payload.rows [[codigo, negocio, subnegocio],...]. payload.reset
                         (solo en el 1er lote) vacía la tabla antes (es chica).
      - 'demanda-desc' : payload.rows [[desc_norm, renglones, clientes],...]. Ídem reset.
      - 'monodroga-map': payload.rows [[codigo, monodroga],...]. Ídem reset (la tabla se
                         arma en local desde Fusion, que Render no alcanza).
      - 'finalize'     : payload.run_id + counts -> cierra la corrida y la APRUEBA
                         (pasa a vigente). Devuelve el estado.
    """
    kind = payload.get("kind")
    try:
        if kind == "start":
            resume = payload.get("resume_run")
            if resume:
                run = db.get(MatchImportRun, int(resume))
                if run is None:
                    raise HTTPException(status_code=404, detail=f"resume_run {resume} no existe.")
                return {"ok": True, "kind": kind, "run_id": run.id, "resumed": True}
            run = MatchImportRun(
                source_path=str(payload.get("source_path") or "push:local"),
                status=MATCH_RUN_PENDING,
                started_at=dt.datetime.utcnow(),
            )
            db.add(run)
            db.commit()
            db.refresh(run)
            logger.info("[MATCH][PUSH] start run_id=%s", run.id)
            return {"ok": True, "kind": kind, "run_id": run.id, "resumed": False}

        elif kind == "propuestas":
            run_id = int(payload.get("run_id"))
            rows = payload.get("rows") or []
            now = dt.datetime.utcnow()
            mappings = [{
                "import_run_id": run_id,
                "producto_plataforma": r.get("producto_plataforma"),
                "nivel_confianza": r.get("nivel_confianza"),
                "score_mejor": r.get("score_mejor"),
                "candidato_codigo": r.get("candidato_codigo"),
                "candidato_descripcion": r.get("candidato_descripcion"),
                "score_tfidf": r.get("score_tfidf"),
                "score_fuzzy": r.get("score_fuzzy"),
                "score_pharma": r.get("score_pharma"),
                "created_at": now,
            } for r in rows if r.get("producto_plataforma")]
            if mappings:
                db.execute(_insert_ignore(MatchPropuesta, "uq_match_propuestas_run_prod_cand"), mappings)
            db.commit()
            total = int(db.execute(
                select(func.count(MatchPropuesta.id))
                .where(MatchPropuesta.import_run_id == run_id)
            ).scalar_one() or 0)
            return {"ok": True, "kind": kind, "run_id": run_id, "insertadas": len(mappings), "total_run": total}

        elif kind == "negocio-map":
            rows = payload.get("rows") or []
            if payload.get("reset"):
                borrados = db.execute(text("DELETE FROM match_negocio_map")).rowcount
                logger.info("[MATCH][PUSH] negocio-map reset (borrados=%s)", borrados)
            mappings = [{"codigo": str(c).strip(), "negocio": n, "subnegocio": s}
                        for c, n, s in rows if c is not None and str(c).strip()]
            if mappings:
                db.execute(_insert_ignore(MatchNegocioMap), mappings)
            db.commit()
            total = int(db.execute(select(func.count(MatchNegocioMap.codigo))).scalar_one() or 0)
            return {"ok": True, "kind": kind, "insertadas": len(mappings), "total": total}

        elif kind == "demanda-desc":
            rows = payload.get("rows") or []
            if payload.get("reset"):
                borrados = db.execute(text("DELETE FROM match_demanda_desc")).rowcount
                logger.info("[MATCH][PUSH] demanda-desc reset (borrados=%s)", borrados)
            mappings = [{"desc_norm": k, "renglones": int(r or 0), "clientes": int(c or 0)}
                        for k, r, c in rows if k]
            if mappings:
                db.execute(_insert_ignore(MatchDemandaDesc), mappings)
            db.commit()
            total = int(db.execute(select(func.count(MatchDemandaDesc.desc_norm))).scalar_one() or 0)
            return {"ok": True, "kind": kind, "insertadas": len(mappings), "total": total}

        elif kind == "monodroga-map":
            rows = payload.get("rows") or []
            if payload.get("reset"):
                borrados = db.execute(text("DELETE FROM match_monodroga_map")).rowcount
                logger.info("[MATCH][PUSH] monodroga-map reset (borrados=%s)", borrados)
            mappings = [{"codigo": str(c).strip(), "monodroga": str(m).strip()}
                        for c, m in rows
                        if c is not None and str(c).strip() and m and str(m).strip()]
            if mappings:
                db.execute(_insert_ignore(MatchMonodrogaMap), mappings)
            db.commit()
            total = int(db.execute(select(func.count(MatchMonodrogaMap.codigo))).scalar_one() or 0)
            return {"ok": True, "kind": kind, "insertadas": len(mappings), "total": total}

        elif kind == "finalize":
            run_id = int(payload.get("run_id"))
            run = db.get(MatchImportRun, run_id)
            if run is None:
                raise HTTPException(status_code=404, detail=f"run {run_id} no existe.")
            total = int(db.execute(
                select(func.count(MatchPropuesta.id))
                .where(MatchPropuesta.import_run_id == run_id)
            ).scalar_one() or 0)
            esperadas = payload.get("rows_esperadas")
            if esperadas is not None and int(esperadas) != total:
                raise HTTPException(
                    status_code=409,
                    detail=f"Conteo no coincide: prod tiene {total} filas y local esperaba {esperadas}. "
                           f"Reanudá el push (mismo comando con --resume-run {run_id}) antes de aprobar.",
                )
            run.rows_inserted = total
            run.articulos_distintos = int(db.execute(
                select(func.count(func.distinct(MatchPropuesta.candidato_codigo)))
                .where(MatchPropuesta.import_run_id == run_id)
            ).scalar_one() or 0)
            if payload.get("counts_by_nivel"):
                run.counts_by_nivel = payload["counts_by_nivel"]
            run.finished_at = dt.datetime.utcnow()
            run.status = MATCH_RUN_APPROVED
            run.approved_at = dt.datetime.utcnow()
            run.approved_by = "push:push_match_data"
            db.commit()
            logger.info("[MATCH][PUSH] finalize run=%s filas=%s (APPROVED)", run_id, total)
            return {"ok": True, "kind": kind, "run_id": run_id, "filas": total,
                    "articulos": run.articulos_distintos, "status": run.status}

        else:
            raise HTTPException(status_code=400, detail=f"kind inválido: {kind!r}")
    except HTTPException:
        raise
    except Exception as exc:
        db.rollback()
        logger.exception("[MATCH][PUSH] apply-data-chunk kind=%s FALLO", kind)
        raise HTTPException(status_code=500, detail=f"Error en lote {kind}: {exc}")
