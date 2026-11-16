import datetime as dt
import logging
import traceback
from pathlib import Path
from sqlalchemy import inspect, text
from web_comparativas.models import engine, IS_SQLITE, ForecastUserOverride

logger = logging.getLogger(__name__)


def _add_column_safe(conn, ddl: str, description: str) -> bool:
    """Ejecuta UNA sentencia DDL (ALTER TABLE ADD COLUMN, CREATE INDEX, ...) AISLADA.

    En Postgres una sentencia fallida aborta TODA la transacción: las siguientes caen
    con InFailedSqlTransaction. Atrapar la excepción en Python NO desenvenena la
    transacción. Por eso cada sentencia corre dentro de un SAVEPOINT (begin_nested): si
    falla, se hace ROLLBACK TO SAVEPOINT y la transacción EXTERIOR sigue sana para las
    sentencias que vengan después. (En SQLite el SAVEPOINT también funciona.)

    Devuelve True si se aplicó, o si el objeto ya existía / la tabla aún no existe (ambos
    benignos e idempotentes). Devuelve False ante un error REAL, que se hace VISIBLE con
    su traceback completo — nunca más un fallo tragado como "advertencia" ni un SUCCESS
    mentiroso aguas arriba.

    Requiere que `conn` tenga una transacción activa (viene de `engine.begin()`).
    """
    try:
        with conn.begin_nested():
            conn.execute(text(ddl))
        print(f"[MIGRATION] {description}: aplicado.", flush=True)
        return True
    except Exception as e:
        # El SAVEPOINT ya revirtió: la transacción exterior quedó utilizable.
        msg = str(e).lower()
        if "already exists" in msg or "duplicate column" in msg or "duplicate object" in msg:
            print(f"[MIGRATION] {description}: ya existe. (OK, idempotente)", flush=True)
            return True
        if ("no such table" in msg or "undefined table" in msg
                or ("relation" in msg and "does not exist" in msg)):
            print(f"[MIGRATION] {description}: la tabla no existe aun. (Saltando)", flush=True)
            return True
        # Error REAL: hacerlo visible con traceback. NO es benigno.
        print(f"[MIGRATION] {description}: ERROR REAL -> {e}", flush=True)
        print(traceback.format_exc(), flush=True)
        logger.error("[MIGRATION] %s FALLO REAL: %s", description, e, exc_info=True)
        return False


_MH = "match_homologaciones"
_MH_UQ_PAR = "uq_match_homologaciones_prod_cod"
_MH_IX_PROD = "ix_match_homologaciones_producto_plataforma"
_MH_COLS = ("id, producto_plataforma, codigo_elegido, descripcion_elegida, decision, "
            "usuario, import_run_id, created_at, updated_at")


def match_homologaciones_estado_unique(eng=None) -> dict:
    """Qué UNIQUE tiene hoy match_homologaciones: el viejo (solo producto_plataforma)
    y/o el nuevo por par (producto_plataforma, codigo_elegido). Solo lectura."""
    eng = eng or engine
    insp = inspect(eng)
    if not insp.has_table(_MH):
        return {"tabla": False, "unique_producto": [], "unique_par": False}
    viejos, par = [], False
    for u in insp.get_unique_constraints(_MH):
        cols = list(u.get("column_names") or [])
        if cols == ["producto_plataforma"]:
            viejos.append(("constraint", u.get("name")))
        elif set(cols) == {"producto_plataforma", "codigo_elegido"}:
            par = True
    for i in insp.get_indexes(_MH):
        if not i.get("unique"):
            continue
        cols = list(i.get("column_names") or [])
        if cols == ["producto_plataforma"]:
            viejos.append(("index", i.get("name")))
        elif set(cols) == {"producto_plataforma", "codigo_elegido"}:
            par = True
    return {"tabla": True, "unique_producto": viejos, "unique_par": par}


def ensure_match_homologaciones_por_par(eng=None) -> str:
    """Match: la decisión vigente pasa de UNA por descripción a UNA por PAR
    (producto_plataforma, codigo_elegido). Idempotente; no borra ni cambia filas.

    Las filas existentes ya son únicas por descripción → también lo son por par, así que
    el UNIQUE nuevo entra sin conflictos.
      - Postgres: DROP del UNIQUE viejo + ADD CONSTRAINT del par + índice simple por
        descripción (lookups). Transacción única, con lock_timeout para no quedar
        colgado detrás de una transacción larga (si no toma el lock, falla y se reintenta
        en el próximo arranque; la tabla queda como estaba).
      - SQLite: el UNIQUE viejo es inline en el CREATE TABLE (no se puede dropear):
        se reconstruye la tabla (RENAME → CREATE nueva → INSERT SELECT → DROP vieja)
        dentro de un BEGIN IMMEDIATE explícito (atómico).
    """
    eng = eng or engine
    est = match_homologaciones_estado_unique(eng)
    if not est["tabla"]:
        return "sin tabla (create_all la crea con el esquema nuevo)"
    if not est["unique_producto"] and est["unique_par"]:
        return "ya por par (OK, idempotente)"

    if eng.url.get_backend_name() == "sqlite":
        from sqlalchemy.schema import CreateIndex, CreateTable
        from web_comparativas.match.models import MatchHomologacion

        tabla = MatchHomologacion.__table__
        ddl_tabla = str(CreateTable(tabla).compile(dialect=eng.dialect))
        ddl_idx = [str(CreateIndex(ix).compile(dialect=eng.dialect)) for ix in tabla.indexes]
        raw = eng.raw_connection()
        try:
            dbapi = raw.driver_connection
            iso_prev = dbapi.isolation_level
            dbapi.isolation_level = None  # control manual de la transacción
            cur = dbapi.cursor()
            try:
                cur.execute("BEGIN IMMEDIATE")
                n_antes = cur.execute(f"SELECT COUNT(*) FROM {_MH}").fetchone()[0]
                cur.execute(f"ALTER TABLE {_MH} RENAME TO {_MH}__old")
                for (nombre,) in cur.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' "
                    f"AND tbl_name='{_MH}__old' AND sql IS NOT NULL"
                ).fetchall():
                    cur.execute(f'DROP INDEX "{nombre}"')
                cur.execute(ddl_tabla)
                for d in ddl_idx:
                    cur.execute(d)
                cur.execute(f"INSERT INTO {_MH} ({_MH_COLS}) SELECT {_MH_COLS} FROM {_MH}__old")
                n_despues = cur.execute(f"SELECT COUNT(*) FROM {_MH}").fetchone()[0]
                if n_despues != n_antes:
                    raise RuntimeError(f"conteo distinto tras copiar: {n_antes} -> {n_despues}")
                cur.execute(f"DROP TABLE {_MH}__old")
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise
            finally:
                cur.close()
                dbapi.isolation_level = iso_prev
        finally:
            raw.close()
        return f"SQLite: tabla reconstruida por par ({n_despues} filas conservadas)"

    with eng.begin() as conn:
        conn.execute(text("SET LOCAL lock_timeout = '15s'"))
        n_antes = conn.execute(text(f"SELECT COUNT(*) FROM {_MH}")).scalar()
        for tipo, nombre in est["unique_producto"]:
            if tipo == "constraint":
                conn.execute(text(f'ALTER TABLE {_MH} DROP CONSTRAINT IF EXISTS "{nombre}"'))
            else:
                conn.execute(text(f'DROP INDEX IF EXISTS "{nombre}"'))
        if not est["unique_par"]:
            conn.execute(text(
                f"ALTER TABLE {_MH} ADD CONSTRAINT {_MH_UQ_PAR} "
                "UNIQUE (producto_plataforma, codigo_elegido)"
            ))
        conn.execute(text(
            f"CREATE INDEX IF NOT EXISTS {_MH_IX_PROD} ON {_MH} (producto_plataforma)"
        ))
        n_despues = conn.execute(text(f"SELECT COUNT(*) FROM {_MH}")).scalar()
    return (f"Postgres: UNIQUE por par aplicado (borrados: {est['unique_producto']}; "
            f"filas {n_antes} -> {n_despues})")


def ensure_access_scope_column():
    """
    Verifica si la tabla 'users' tiene la columna 'access_scope'.
    Si no la tiene, la agrega (ALTER TABLE).
    Esto es para soportar la migraciÃ³n en Render (PostgreSQL) y local (SQLite).
    """
    try:
        print("[MIGRATION] Intentando agregar columna 'access_scope' a 'users'...", flush=True)
        with engine.begin() as conn:
            conn.execute(
                text("ALTER TABLE users ADD COLUMN access_scope VARCHAR(50) DEFAULT 'todos'")
            )
        print("[MIGRATION] Columna 'access_scope' agregada exitosamente.", flush=True)

    except Exception as e:
        msg = str(e).lower()
        if "already exists" in msg or "duplicate column" in msg:
            print("[MIGRATION] La columna 'access_scope' ya existe. (OK)", flush=True)
        elif "no such table" in msg or "undefined table" in msg or "does not exist" in msg:
            print("[MIGRATION] La tabla 'users' no existe aun. (Saltando)", flush=True)
        else:
            print(f"[MIGRATION] Error intentando agregar columna: {e}", flush=True)


def ensure_users_reporta_a_column():
    """
    Agrega la columna 'reporta_a_id' a 'users' (jerarquía Oportunidades / Mercado
    Privado: analista -> supervisor -> gerente). Self-FK: cada usuario reporta a lo
    sumo a otro usuario; el `role` del hijo determina qué representa el vínculo
    (mismo patrón que `Comment.parent_id`, sólo que acá el vínculo se carga a mano
    desde el form de usuario de S.I.C., no lo arma el usuario mismo).
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE users ADD COLUMN reporta_a_id INTEGER REFERENCES users(id) ON DELETE SET NULL",
            "users.reporta_a_id",
        )
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "CREATE INDEX IF NOT EXISTS ix_users_reporta_a_id ON users (reporta_a_id)",
            "ix_users_reporta_a_id",
        )
    print("[MIGRATION] Columna 'users.reporta_a_id' verificada/creada.", flush=True)


def ensure_vendedores_fusion_seed():
    """
    Crea (si falta) la tabla 'vendedores_fusion' y la precarga con los vendedores de
    Operadores.xlsx (codigo_vendedor + nombre_fusion, user_id NULL — el vínculo a un
    usuario se carga a mano desde S.I.C.; el cruce automático por legajo_c/nombre del
    CRM no es confiable, ver docs/AUDITORIA_IDENTIDAD_CUENTAS_CRM.md).

    Idempotente: no pisa vínculos ya cargados (solo inserta códigos de vendedor que
    todavía no existen en la tabla) ni falla si Operadores.xlsx no está presente.
    """
    from web_comparativas.models import VendedorFusion
    from web_comparativas.dimensionamiento.account_resolution import (
        OPERADORES_PATH,
        normalize_identifier,
    )

    try:
        VendedorFusion.__table__.create(bind=engine, checkfirst=True)
        print("[MIGRATION] Tabla 'vendedores_fusion' verificada/creada.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Tabla 'vendedores_fusion': advertencia — {e}", flush=True)

    if not OPERADORES_PATH.exists():
        print(f"[MIGRATION] vendedores_fusion seed: {OPERADORES_PATH} no existe. (Saltando)", flush=True)
        return

    from openpyxl import load_workbook

    vendedores: dict[str, str] = {}
    workbook = load_workbook(OPERADORES_PATH, read_only=True, data_only=True)
    try:
        sheet = workbook.active
        rows = sheet.iter_rows(values_only=True)
        headers = [str(value or "").strip() for value in next(rows)]
        if not {"Vendedor", "Nombre"}.issubset(set(headers)):
            print(
                "[MIGRATION] vendedores_fusion seed: Operadores.xlsx sin columnas "
                "Vendedor/Nombre. (Saltando)",
                flush=True,
            )
            return
        for values in rows:
            raw = dict(zip(headers, values))
            codigo = normalize_identifier(raw.get("Vendedor"))
            if not codigo or codigo in vendedores:
                continue
            vendedores[codigo] = str(raw.get("Nombre") or "").strip()
    finally:
        workbook.close()

    with engine.begin() as conn:
        existentes = {
            row[0]
            for row in conn.execute(text("SELECT codigo_vendedor FROM vendedores_fusion")).fetchall()
        }
        nuevos = 0
        for codigo, nombre in vendedores.items():
            if codigo in existentes:
                continue
            with conn.begin_nested():
                conn.execute(
                    text(
                        "INSERT INTO vendedores_fusion "
                        "(codigo_vendedor, nombre_fusion, activo, updated_at) "
                        "VALUES (:codigo, :nombre, :activo, :updated_at)"
                    ),
                    {
                        "codigo": codigo,
                        "nombre": nombre,
                        "activo": True,
                        "updated_at": dt.datetime.utcnow(),
                    },
                )
            nuevos += 1
    print(
        f"[MIGRATION] vendedores_fusion seed: {nuevos} vendedor(es) nuevo(s) insertado(s) "
        f"({len(vendedores)} en Operadores.xlsx).",
        flush=True,
    )


def ensure_oportunidad_asignaciones_manuales_table():
    """Crea (si falta) la tabla de asignación manual de oportunidades a analistas
    (pieza 3 de cartera comercial / Oportunidades, Mercado Privado). Tabla 100% nueva
    — `create_all` ya la crearía sola al boot, pero se deja explícita (mismo criterio
    que `ensure_comparativa_rows_table`) para loguear el resultado."""
    from web_comparativas.dimensionamiento.models import OportunidadAsignacionManual

    try:
        OportunidadAsignacionManual.__table__.create(bind=engine, checkfirst=True)
        print("[MIGRATION] Tabla 'oportunidad_asignaciones_manuales' verificada/creada.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Tabla 'oportunidad_asignaciones_manuales': advertencia — {e}", flush=True)


def ensure_oportunidad_rechazos_tables():
    """Crea las tablas persistentes de rechazo y auditoria de Oportunidades."""
    from web_comparativas.dimensionamiento.models import (
        OportunidadRechazo,
        OportunidadRechazoEvento,
    )

    for model, label in (
        (OportunidadRechazo, "oportunidad_rechazos"),
        (OportunidadRechazoEvento, "oportunidad_rechazo_eventos"),
    ):
        try:
            model.__table__.create(bind=engine, checkfirst=True)
            print(f"[MIGRATION] Tabla '{label}' verificada/creada.", flush=True)
        except Exception as exc:
            print(f"[MIGRATION] Tabla '{label}': advertencia - {exc}", flush=True)


def ensure_cartera_tables():
    """Crea (si faltan) `cartera_import_runs`, `cartera_operadores` y
    `cartera_vendedores` (visibilidad por cartera de cuentas, ago-2026). Solo crea
    esquema — la carga de datos corre aparte vía `push_cartera_data.py` (mismo
    patrón de push directo a DATABASE_URL que `migrate_forecast_csv_to_postgres.py`)."""
    from web_comparativas.models import CarteraImportRun, CarteraOperador, CarteraVendedor

    for model, label in (
        (CarteraImportRun, "cartera_import_runs"),
        (CarteraOperador, "cartera_operadores"),
        (CarteraVendedor, "cartera_vendedores"),
    ):
        try:
            model.__table__.create(bind=engine, checkfirst=True)
            print(f"[MIGRATION] Tabla '{label}' verificada/creada.", flush=True)
        except Exception as e:
            print(f"[MIGRATION] Tabla '{label}': advertencia — {e}", flush=True)


def ensure_user_reportes_table():
    """Crea (si falta) `user_reportes` (jerarquía comercial M:N, reemplaza a
    `users.reporta_a_id` desde 2026-08-25 — ver comentario en `models.UserReporte`).
    Solo crea esquema, vacía: la migración de los vínculos existentes de
    `reporta_a_id` corre aparte, a mano, vía `backfill_user_reportes.py` — igual
    que `ensure_cartera_tables()` no carga datos, solo abre la tabla."""
    from web_comparativas.models import UserReporte

    try:
        UserReporte.__table__.create(bind=engine, checkfirst=True)
        print("[MIGRATION] Tabla 'user_reportes' verificada/creada.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Tabla 'user_reportes': advertencia — {e}", flush=True)


def ensure_users_cartera_columns():
    """Agrega a 'users' las tres columnas de cartera de cuentas (ago-2026):
    cartera_operador_codigos, cartera_vendedor_codigos, cartera_unineg_scope.

    IMPORTANTE (a diferencia de module_access): NULL/[] en estas columnas significa
    "sin cartera asignada" -> el resolver de `cartera_visibilidad.py` devuelve CERO
    clientes (fail-closed). No es "acceso total" como en module_access.
    """
    with engine.begin() as conn:
        for col in ("cartera_operador_codigos", "cartera_vendedor_codigos", "cartera_unineg_scope"):
            _add_column_safe(
                conn,
                f"ALTER TABLE users ADD COLUMN {col} TEXT",
                f"users.{col}",
            )
    print("[MIGRATION] Columnas de cartera en 'users' verificadas/creadas.", flush=True)


def ensure_users_perfil_negocio_columns():
    """Agrega a 'users' las columnas de clasificación 'perfil_comercial_codigos' y
    'negocio_codigos' (ago-2026). Puramente descriptivas — NULL/[] simplemente
    significa "sin clasificar", nada las consume para filtrar datos (a diferencia
    de las columnas de cartera arriba)."""
    with engine.begin() as conn:
        for col in ("perfil_comercial_codigos", "negocio_codigos"):
            _add_column_safe(
                conn,
                f"ALTER TABLE users ADD COLUMN {col} TEXT",
                f"users.{col}",
            )
    print("[MIGRATION] Columnas de Perfil comercial / Negocio en 'users' verificadas/creadas.", flush=True)


def ensure_users_cartera_fusion_columns():
    '''Agrega el modo dinámico de vinculación por nombre contra Fusión.'''
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            'ALTER TABLE users ADD COLUMN cartera_fusion_enabled BOOLEAN NOT NULL DEFAULT FALSE',
            'users.cartera_fusion_enabled',
        )
        _add_column_safe(
            conn,
            'ALTER TABLE users ADD COLUMN cartera_fusion_identidad VARCHAR(255)',
            'users.cartera_fusion_identidad',
        )
    print('[MIGRATION] Columnas de vínculo dinámico con Fusión verificadas/creadas.', flush=True)


def ensure_module_access_column():
    """
    Agrega la columna 'module_access' a la tabla 'users' si falta.

    Almacena la lista de módulos a los que el usuario tiene acceso (JSON).
    En SQLite se guarda como TEXT (SQLAlchemy serializa/deserializa el JSON);
    en PostgreSQL TEXT también es válido para el mapeo JSON de SQLAlchemy.

    IMPORTANTE: NO se escriben datos en filas existentes. Las filas quedan con
    module_access = NULL, lo que en policy.can_access_module() significa
    "acceso a TODO el techo de su rol" -> preserva el acceso de usuarios legacy.
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE users ADD COLUMN module_access TEXT",
            "users.module_access",
        )
    print("[MIGRATION] Columna 'users.module_access' verificada/creada.", flush=True)


def ensure_match_permiso_por_mercado():
    """Migración de DATOS (una vez, idempotente): Match pasó de UNA clave de permiso
    ("mercado_privado.match" habilitaba ambos mercados) a claves INDEPENDIENTES por
    mercado. Para no cambiarle el comportamiento a nadie, todo usuario que ya tenía
    la clave vieja en su module_access recibe también "mercado_publico.match"
    (después el admin destilda donde no corresponda desde S.I.C.).

    Liviana a propósito: solo lee users con module_access NO-NULL (JSON chico por
    usuario, pocos usuarios; los NULL-legacy no se tocan — ya ven todo por rol).
    Cada UPDATE corre en su propio SAVEPOINT: un JSON corrupto de un usuario no
    envenena la transacción ni frena a los demás. Reejecutarla no cambia nada.
    """
    import json as _json

    print("[MIGRATION] Verificando permisos de Match por mercado (module_access)...", flush=True)
    try:
        with engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT id, module_access FROM users WHERE module_access IS NOT NULL"
            )).fetchall()
            actualizados = 0
            fallidos = 0
            for uid, raw in rows:
                try:
                    val = raw
                    if isinstance(val, (bytes, bytearray)):
                        val = val.decode("utf-8", "replace")
                    if isinstance(val, str):
                        val = _json.loads(val) if val.strip() else []
                    if not isinstance(val, list):
                        continue
                    keys = [str(x).strip() for x in val]
                    if "mercado_privado.match" in keys and "mercado_publico.match" not in keys:
                        keys.append("mercado_publico.match")
                        with conn.begin_nested():
                            conn.execute(
                                text("UPDATE users SET module_access = :ma WHERE id = :id"),
                                {"ma": _json.dumps(keys), "id": uid},
                            )
                        actualizados += 1
                except Exception as e:
                    fallidos += 1
                    print(f"[MIGRATION] ATENCION: module_access del user id={uid} no se pudo migrar: {e}", flush=True)
            if fallidos:
                print(f"[MIGRATION] Permisos Match por mercado: {actualizados} usuario(s) migrados, "
                      f"{fallidos} con error (ver ATENCION arriba).", flush=True)
            else:
                print(f"[MIGRATION] Permisos Match por mercado: {actualizados} usuario(s) migrados "
                      "(clave vieja -> ambas claves). (OK, idempotente)", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Error en migracion de permisos Match por mercado: {e}", flush=True)
        print(traceback.format_exc(), flush=True)


def ensure_password_reset_columns():
    """
    MigraciÃ³n para el flujo de restablecimiento de contraseÃ±a corporativo.
    Agrega 'must_change_password' a users y crea la tabla password_reset_requests.

    IMPORTANTE: cada operaciÃ³n usa su PROPIA transacciÃ³n para que un fallo en una
    no revierta las demÃ¡s (en PostgreSQL, un error dentro de una transacciÃ³n marca
    toda la conexiÃ³n como abortada, deshaciendo cambios previos del mismo bloque).
    """
    # 1. Columna must_change_password en users â€” transacciÃ³n separada
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE users ADD COLUMN must_change_password BOOLEAN DEFAULT FALSE NOT NULL",
            "users.must_change_password",
        )

    # 2. Tabla password_reset_requests â€” transacciÃ³n separada con sintaxis compatible
    # SQLite usa AUTOINCREMENT; PostgreSQL usa SERIAL. Ramificamos para evitar
    # errores de sintaxis que abortan la transacciÃ³n y revierten columnas ya agregadas.
    if IS_SQLITE:
        pk_col = "id INTEGER PRIMARY KEY AUTOINCREMENT"
        ts_type = "DATETIME"
    else:
        pk_col = "id SERIAL PRIMARY KEY"
        ts_type = "TIMESTAMP"

    ddl = f"""
        CREATE TABLE IF NOT EXISTS password_reset_requests (
            {pk_col},
            user_email      VARCHAR(255) NOT NULL,
            full_name       VARCHAR(255) NOT NULL,
            department      VARCHAR(120),
            comment         TEXT,
            request_date    {ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP,
            status          VARCHAR(30)  NOT NULL DEFAULT 'Pendiente',
            handled_by      VARCHAR(255),
            handled_date    {ts_type},
            admin_observation TEXT,
            temporary_password_generated BOOLEAN NOT NULL DEFAULT FALSE,
            must_change_password_on_next_login BOOLEAN NOT NULL DEFAULT TRUE
        )
    """
    try:
        with engine.begin() as conn:
            conn.execute(text(ddl))
        print("[MIGRATION] Tabla 'password_reset_requests' verificada/creada.", flush=True)
    except Exception as e:
        msg = str(e).lower()
        if "already exists" in msg:
            print("[MIGRATION] Tabla 'password_reset_requests': ya existe. (OK)", flush=True)
        else:
            print(f"[MIGRATION] Tabla 'password_reset_requests': advertencia â€“ {e}", flush=True)


def ensure_original_content_column():
    """
    Agrega la columna original_content a la tabla uploads.
    Almacena los bytes del archivo original subido por el usuario.
    Esto permite que el archivo sobreviva redespliegues en Render
    (filesystem efÃ­mero), sirviendo como fallback cuando el archivo
    en disco ya no existe.
    """
    blob_type = "BYTEA" if not IS_SQLITE else "BLOB"
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            f"ALTER TABLE uploads ADD COLUMN original_content {blob_type}",
            "uploads.original_content",
        )
    print("[MIGRATION] Columna uploads.original_content verificada/creada.", flush=True)


def ensure_normalized_storage_columns():
    """
    Agrega columnas de persistencia robusta a la tabla 'uploads':
    - normalized_content: almacena el Excel procesado como bytes (BYTEA / BLOB)
    - dashboard_json: almacena el JSON del dashboard como texto

    Esto permite que los datos sobrevivan redespliegues en Render
    (el filesystem de Render es efÃ­mero; PostgreSQL sÃ­ es persistente).

    Compatible con SQLite (local) y PostgreSQL (Render).
    """
    # En PostgreSQL BYTEA; en SQLite BLOB (ambos mapean a LargeBinary en SQLAlchemy)
    blob_type = "BYTEA" if not IS_SQLITE else "BLOB"

    # Transacciones separadas: si una columna ya existe y falla, no revierte la otra
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            f"ALTER TABLE uploads ADD COLUMN normalized_content {blob_type}",
            "uploads.normalized_content",
        )
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE uploads ADD COLUMN dashboard_json TEXT",
            "uploads.dashboard_json",
        )
    print("[MIGRATION] Columnas de persistencia de archivos verificadas/creadas.", flush=True)


def ensure_forecast_override_storage():
    """
    Crea la tabla persistente de overrides de Forecast y sus Ã­ndices de lookup.

    Esta tabla es la fuente de verdad del escenario ajustado por usuario.
    La base forecast original permanece intacta.
    """
    try:
        ForecastUserOverride.__table__.create(bind=engine, checkfirst=True)
        print("[MIGRATION] Tabla 'forecast_user_overrides' verificada/creada.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Tabla 'forecast_user_overrides': advertencia â€“ {e}", flush=True)

    indexes = [
        (
            "ix_fc_override_user_client_active",
            "forecast_user_overrides",
            "(user_id, source_module, client_selector, is_active)",
        ),
        (
            "ix_fc_override_scope_lookup",
            "forecast_user_overrides",
            "(user_id, source_module, override_scope, client_selector, subneg, codigo_serie, forecast_month, is_active)",
        ),
        (
            "ix_fc_override_context_lookup",
            "forecast_user_overrides",
            "(source_module, context_key, user_id, updated_at)",
        ),
    ]

    for idx_name, table_name, expr in indexes:
        try:
            with engine.begin() as conn:
                conn.execute(
                    text(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {table_name} {expr}")
                )
            print(f"[MIGRATION] Ã�ndice '{idx_name}' verificado/creado.", flush=True)
        except Exception as e:
            msg = str(e).lower()
            if "already exists" in msg or "duplicate" in msg:
                print(f"[MIGRATION] Ã�ndice '{idx_name}': ya existe. (OK)", flush=True)
            else:
                print(f"[MIGRATION] Ã�ndice '{idx_name}': advertencia â€“ {e}", flush=True)


def ensure_dimensionamiento_indexes():
    """
    Crea Ã­ndices funcionales en dimensionamiento_records para las expresiones
    UPPER(TRIM(CAST(COALESCE(col, '') AS TEXT))) usadas en _apply_common_filters.

    Sin estos Ã­ndices, los WHERE con funciones en la columna hacen seq scan completo
    sobre 400k+ filas. Con ellos, PostgreSQL puede usar index scan.

    Solo aplica en PostgreSQL. En SQLite se omite (no soporta Ã­ndices funcionales
    con las mismas funciones).

    TambiÃ©n agrega el Ã­ndice funcional sobre el CASE WHEN de cliente_visible para
    acelerar las bÃºsquedas de clientes en _distinct_visible_clients.
    """
    if IS_SQLITE:
        print("[MIGRATION] ensure_dimensionamiento_indexes: SQLite, saltando.", flush=True)
        return

    indexes = [
        (
            "ix_dim_records_plataforma_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(plataforma, '') as text)))",
        ),
        (
            "ix_dim_records_familia_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(familia, '') as text)))",
        ),
        (
            "ix_dim_records_provincia_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(provincia, '') as text)))",
        ),
        (
            "ix_dim_records_resultado_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(resultado_participacion, '') as text)))",
        ),
        (
            "ix_dim_records_unidad_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(unidad_negocio, '') as text)))",
        ),
        (
            "ix_dim_records_subunidad_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(subunidad_negocio, '') as text)))",
        ),
        (
            "ix_dim_records_cliente_hom_norm",
            "dimensionamiento_records",
            "upper(trim(cast(coalesce(cliente_nombre_homologado, '') as text)))",
        ),
    ]

    for idx_name, table_name, expr in indexes:
        ddl = (
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {idx_name} "
            f"ON {table_name} ({expr})"
        )
        try:
            # CONCURRENTLY no puede ejecutarse dentro de una transacciÃ³n explÃ­cita.
            # Usamos autocommit=True via raw connection.
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.execute(text(ddl))
            print(f"[MIGRATION] Ã�ndice funcional '{idx_name}' verificado/creado.", flush=True)
        except Exception as e:
            msg = str(e).lower()
            if "already exists" in msg or "duplicate" in msg:
                print(f"[MIGRATION] Ã�ndice '{idx_name}': ya existe. (OK)", flush=True)
            else:
                print(f"[MIGRATION] Ã�ndice '{idx_name}': advertencia â€“ {e}", flush=True)


def ensure_dimensionamiento_summary_populated():
    """
    Detecta si dimensionamiento_records tiene datos pero la tabla de resumen mensual
    (dimensionamiento_family_monthly_summary) estÃ¡ vacÃ­a. Esto ocurre cuando la
    ingesta de datos cargÃ³ los registros correctamente pero la reconstrucciÃ³n de la
    tabla resumen fallÃ³ (por ejemplo, por timeout en la primera carga en Render).

    Si se detecta el problema, intenta reconstruir la tabla resumen con los datos
    existentes. Si falla, loguea la advertencia sin interrumpir el inicio de la app.

    Impacto si no se ejecuta:
    - get_filter_options fast-path devuelve listas vacÃ­as de provincias, familias, etc.
    - El dashboard parece no tener datos aunque haya 300k+ registros en DB.
    """
    from sqlalchemy import select, func as sa_func

    try:
        from web_comparativas.dimensionamiento.models import (
            DimensionamientoRecord,
            DimensionamientoFamilyMonthlySummary,
            DimensionamientoImportRun,
        )
        from web_comparativas.models import SessionLocal

        session = SessionLocal()
        try:
            raw_has_visible = _column_exists(
                "dimensionamiento_records",
                "cliente_visible",
            )
            summary_has_visible = _column_exists(
                "dimensionamiento_family_monthly_summary",
                "cliente_visible",
            )
            raw_has_valorizacion = _column_exists(
                "dimensionamiento_records",
                "valorizacion_estimada",
            )
            summary_has_valorizacion = _column_exists(
                "dimensionamiento_family_monthly_summary",
                "total_valorizacion",
            )
            records_count = session.execute(
                select(sa_func.count()).select_from(DimensionamientoRecord)
            ).scalar_one()
            summary_count = session.execute(
                select(sa_func.count()).select_from(DimensionamientoFamilyMonthlySummary)
            ).scalar_one()
            # Run activo (el que sirve el dashboard) para comparar valorización LIKE-FOR-LIKE.
            # Antes se comparaba records (1 run) contra summary (TODOS los runs), lo que
            # disparaba needs_rebuild en CADA arranque (y reconstruía 300k+ filas al pedo,
            # pisando cliente_entidad_id). Ahora ambos SUM se scopean al mismo run: si el
            # summary del run activo está genuinamente desactualizado, sigue reconstruyendo.
            active_run_id = session.execute(
                text(
                    "SELECT id FROM dimensionamiento_import_runs WHERE status = 'success' "
                    "ORDER BY finished_at DESC, id DESC LIMIT 1"
                )
            ).scalar_one_or_none()
            if active_run_id is None:
                active_run_id = session.execute(
                    text("SELECT MAX(import_run_id) FROM dimensionamiento_records")
                ).scalar_one_or_none()
            records_total_valorizacion = session.execute(
                text(
                    "SELECT COALESCE(SUM(valorizacion_estimada), 0) "
                    "FROM dimensionamiento_records WHERE import_run_id = :run"
                ),
                {"run": active_run_id},
            ).scalar_one() if raw_has_valorizacion else 0
            summary_total_valorizacion = session.execute(
                text(
                    "SELECT COALESCE(SUM(total_valorizacion), 0) "
                    "FROM dimensionamiento_family_monthly_summary WHERE import_run_id = :run"
                ),
                {"run": active_run_id},
            ).scalar_one() if summary_has_valorizacion else 0
            raw_min_month, raw_max_month = session.execute(
                text(
                    "SELECT MIN(month), MAX(month) "
                    "FROM dimensionamiento_family_monthly_summary"
                )
            ).one()

            print(
                "[MIGRATION] Dimensionamiento: "
                f"records={records_count} summary_rows={summary_count} "
                f"min_month={raw_min_month!r} max_month={raw_max_month!r} "
                f"raw_has_cliente_visible={raw_has_visible} "
                f"summary_has_cliente_visible={summary_has_visible} "
                f"raw_has_valorizacion={raw_has_valorizacion} "
                f"summary_has_valorizacion={summary_has_valorizacion} "
                f"records_total_valorizacion={float(records_total_valorizacion or 0):.2f} "
                f"summary_total_valorizacion={float(summary_total_valorizacion or 0):.2f}",
                flush=True,
            )

            min_month_text = str(raw_min_month or "").strip()
            max_month_text = str(raw_max_month or "").strip()
            summary_has_valid_months = (
                summary_count == 0
                or (
                    len(min_month_text) >= 7
                    and "-" in min_month_text
                    and len(max_month_text) >= 7
                    and "-" in max_month_text
                )
            )
            latest_run = _ensure_dimensionamiento_summary_import_run(
                session,
                records_count,
                "summary_check_bootstrap",
            )
            summary_strategy = ((latest_run.summary or {}) if latest_run else {}).get("client_name_strategy")
            summary_has_current_client_strategy = (
                summary_count == 0 or summary_strategy == "visible_fallback_v1"
            )
            summary_has_current_valorizacion = (
                not raw_has_valorizacion
                or not summary_has_valorizacion
                or abs(float(records_total_valorizacion or 0) - float(summary_total_valorizacion or 0)) < 0.01
            )
            needs_rebuild = records_count > 0 and (
                summary_count == 0
                or not raw_has_visible
                or not summary_has_visible
                or not summary_has_valorizacion
                or not summary_has_valid_months
                or not summary_has_current_client_strategy
                or not summary_has_current_valorizacion
            )

            if needs_rebuild:
                print(
                    "[MIGRATION] ALERTA: dimensionamiento_records tiene datos pero "
                    "dimensionamiento_family_monthly_summary estÃ¡ vacÃ­a o invÃ¡lida. "
                    "Reconstruyendo tabla resumen...",
                    flush=True,
                )
                # Buscar el Ãºltimo import_run exitoso o el mÃ¡s reciente
                if latest_run is None:
                    print(
                        "[MIGRATION] No se encontrÃ³ import_run. "
                        "Creando import_run sintÃ©tico para poder reconstruir la summary.",
                        flush=True,
                    )
                    latest_run = DimensionamientoImportRun(
                        source_path="reconstructed://dimensionamiento_records",
                        source_hash=None,
                        source_mtime=None,
                        mode="rebuild-summary",
                        status="success",
                        chunk_size=0,
                        started_at=dt.datetime.utcnow(),
                        finished_at=dt.datetime.utcnow(),
                        rows_processed=records_count,
                        rows_inserted=0,
                        rows_updated=records_count,
                        rows_rejected=0,
                        expected_columns=None,
                        observed_columns=None,
                        summary={
                            "client_name_strategy": "visible_fallback_v1",
                            "reason": "summary_rebuild_without_import_run",
                            "records_count": records_count,
                        },
                        error_message=None,
                    )
                    session.add(latest_run)
                    session.commit()
                    session.refresh(latest_run)
                    print(
                        f"[MIGRATION] Import_run sintÃ©tico creado id={latest_run.id}.",
                        flush=True,
                    )

                from web_comparativas.dimensionamiento.ingestion import (
                    SUMMARY_CLIENT_NAME_STRATEGY,
                    _rebuild_summary_table,
                )

                # Desactivar timeout local para esta operaciÃ³n batch
                if not IS_SQLITE:
                    session.execute(text("SET LOCAL statement_timeout = 0"))

                if not summary_has_visible or not summary_has_valorizacion:
                    print(
                        "[MIGRATION] Summary desalineada con schema actual: recreando tabla antes del rebuild.",
                        flush=True,
                    )
                    _recreate_dimensionamiento_summary_table()

                _rebuild_summary_table(session, latest_run.id)
                summary_meta = dict(latest_run.summary or {})
                summary_meta["client_name_strategy"] = SUMMARY_CLIENT_NAME_STRATEGY
                latest_run.summary = summary_meta
                session.add(latest_run)
                session.commit()
                summary_has_visible_after = _column_exists(
                    "dimensionamiento_family_monthly_summary",
                    "cliente_visible",
                )
                summary_has_valorizacion_after = _column_exists(
                    "dimensionamiento_family_monthly_summary",
                    "total_valorizacion",
                )
                print(
                    "[MIGRATION] Tabla resumen reconstruida para "
                    f"import_run_id={latest_run.id} "
                    f"summary_has_cliente_visible={summary_has_visible_after} "
                    f"summary_has_total_valorizacion={summary_has_valorizacion_after}.",
                    flush=True,
                )
                if not summary_has_visible_after or not summary_has_valorizacion_after:
                    raise RuntimeError(
                        "dimensionamiento_family_monthly_summary siguio desalineada"
                    )
            else:
                print("[MIGRATION] Tabla resumen OK, no requiere reconstrucciÃ³n.", flush=True)
        except Exception as e:
            session.rollback()
            print(
                f"[MIGRATION] ensure_dimensionamiento_summary_populated: advertencia â€“ {e}",
                flush=True,
            )
        finally:
            session.close()
    except ImportError as e:
        print(
            f"[MIGRATION] ensure_dimensionamiento_summary_populated: import error â€“ {e}",
            flush=True,
        )


def ensure_ticket_pliego_columns():
    """
    Agrega columnas de contexto de origen al modelo Ticket para soporte
    del widget de comentarios rÃ¡pidos en Lectura de Pliegos.

    Columnas nuevas:
      - modulo_origen      VARCHAR(50)  â€“ identifica la secciÃ³n de origen (e.g. "lectura_pliegos")
      - pliego_solicitud_id INTEGER FK  â€“ vÃ­nculo al caso PliegoSolicitud
      - contexto_extra      TEXT        â€“ JSON con datos contextuales del pliego al momento del envÃ­o

    Cada ALTER TABLE corre en su propia transacciÃ³n para que el fallo de
    una columna ya existente no revierta las demÃ¡s.
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE tickets ADD COLUMN modulo_origen VARCHAR(50)",
            "tickets.modulo_origen",
        )
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE tickets ADD COLUMN pliego_solicitud_id INTEGER REFERENCES pliego_solicitudes(id) ON DELETE SET NULL",
            "tickets.pliego_solicitud_id",
        )
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE tickets ADD COLUMN contexto_extra TEXT",
            "tickets.contexto_extra",
        )
    print("[MIGRATION] Columnas de widget Lectura de Pliegos verificadas/creadas.", flush=True)


def ensure_pliego_request_idempotency_columns():
    """
    Agrega el token idempotente de creacion de solicitudes de Lectura de Pliegos.
    La columna permite bloquear doble submit aun si el frontend repite el POST.
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE pliego_solicitudes ADD COLUMN client_request_id VARCHAR(64)",
            "pliego_solicitudes.client_request_id",
        )

    idx_name = "uq_pliego_solicitud_client_request_id"
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"CREATE UNIQUE INDEX IF NOT EXISTS {idx_name} "
                    "ON pliego_solicitudes (client_request_id)"
                )
            )
        print(f"[MIGRATION] Indice '{idx_name}' verificado/creado.", flush=True)
    except Exception as e:
        msg = str(e).lower()
        if "already exists" in msg or "duplicate" in msg:
            print(f"[MIGRATION] Indice '{idx_name}': ya existe. (OK)", flush=True)
        elif "no such table" in msg or "undefined table" in msg or "does not exist" in msg:
            print("[MIGRATION] pliego_solicitudes no existe aun. (Saltando indice idempotencia)", flush=True)
        else:
            print(f"[MIGRATION] Indice '{idx_name}': advertencia - {e}", flush=True)
    print("[MIGRATION] Idempotencia de Lectura de Pliegos verificada/creada.", flush=True)


def ensure_pliego_soft_delete_columns():
    """
    Agrega columnas de soft delete para solicitudes de Lectura de Pliegos.
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE pliego_solicitudes ADD COLUMN deleted_at TIMESTAMP",
            "pliego_solicitudes.deleted_at",
        )

    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE pliego_solicitudes ADD COLUMN deleted_by_id INTEGER REFERENCES users(id) ON DELETE SET NULL",
            "pliego_solicitudes.deleted_by_id",
        )

    try:
        with engine.begin() as conn:
            conn.execute(
                text("CREATE INDEX IF NOT EXISTS ix_pliego_solicitudes_deleted_at ON pliego_solicitudes (deleted_at)")
            )
        print("[MIGRATION] Indice 'ix_pliego_solicitudes_deleted_at' verificado/creado.", flush=True)
    except Exception as e:
        msg = str(e).lower()
        if "already exists" in msg or "duplicate" in msg:
            print("[MIGRATION] Indice 'ix_pliego_solicitudes_deleted_at': ya existe. (OK)", flush=True)
        elif "no such table" in msg or "undefined table" in msg or "does not exist" in msg:
            print("[MIGRATION] pliego_solicitudes no existe aun. (Saltando indice soft delete)", flush=True)
        else:
            print(f"[MIGRATION] Indice soft delete pliegos: advertencia - {e}", flush=True)
    print("[MIGRATION] Soft delete de Lectura de Pliegos verificado/creado.", flush=True)


def ensure_pliego_legacy_columns():
    """
    Alinea tablas legacy de Lectura de Pliegos con los modelos actuales.

    En produccion hay solicitudes cargadas antes de que se agregaran algunas
    columnas auxiliares. SQLAlchemy las incluye al lazy-load de las relaciones,
    asi que si faltan en la tabla la vista del pliego termina en 500 aun cuando
    los datos procesados esten persistidos en PostgreSQL.
    """
    json_type = "JSON" if IS_SQLITE else "JSONB"
    columns = [
        ("pliego_renglones", "datos_extra", json_type),
        ("pliego_hallazgos", "datos_extra", json_type),
        ("pliego_fusion_renglones", "datos_extra", json_type),
        ("pliego_faltantes", "fuente", "VARCHAR"),
    ]

    for table_name, column_name, column_type in columns:
        try:
            if not inspect(engine).has_table(table_name):
                print(f"[MIGRATION] {table_name}.{column_name}: tabla no existe aun. (Saltando)", flush=True)
                continue
        except Exception:
            pass

        if _column_exists(table_name, column_name):
            print(f"[MIGRATION] {table_name}.{column_name}: ya existe. (OK)", flush=True)
            continue

        with engine.begin() as conn:
            _add_column_safe(
                conn,
                f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}",
                f"{table_name}.{column_name}",
            )

    print("[MIGRATION] Columnas legacy de Lectura de Pliegos verificadas/creadas.", flush=True)


def ensure_pliego_legacy_json_columns():
    ensure_pliego_legacy_columns()


def ensure_pliego_file_binary_columns():
    """
    Agrega columna contenido_bytes (BYTEA) a pliego_excel_cargas y pliego_archivos.
    Permite persistir el binario del archivo en PostgreSQL para sobrevivir redeployments
    en Render, donde el filesystem es efímero.
    """
    bytea_type = "BYTEA" if not IS_SQLITE else "BLOB"
    columns = [
        ("pliego_excel_cargas", "contenido_bytes", bytea_type),
        ("pliego_archivos", "contenido_bytes", bytea_type),
    ]
    for table_name, column_name, column_type in columns:
        try:
            if not inspect(engine).has_table(table_name):
                print(f"[MIGRATION] {table_name}.{column_name}: tabla no existe aun. (Saltando)", flush=True)
                continue
        except Exception:
            pass

        if _column_exists(table_name, column_name):
            print(f"[MIGRATION] {table_name}.{column_name}: ya existe. (OK)", flush=True)
            continue

        with engine.begin() as conn:
            _add_column_safe(
                conn,
                f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}",
                f"{table_name}.{column_name}",
            )

    print("[MIGRATION] Columnas binarias de archivos de Lectura de Pliegos verificadas/creadas.", flush=True)


def backfill_normalized_content():
    """
    Recorre uploads procesados que aÃºn no tienen normalized_content en DB,
    y si el archivo existe en disco lo guarda. Procesa en lotes de 5 para
    evitar OOM en Render (512MB lÃ­mite).
    """
    import gc
    from web_comparativas.models import SessionLocal, Upload as UploadModel
    import json as _json
    import os as _os

    PROJECT_ROOT = Path(__file__).resolve().parents[1]
    _uploads_env = _os.environ.get("UPLOADS_PATH", "").strip()
    _uploads_root = Path(_uploads_env) if _uploads_env else PROJECT_ROOT / "data" / "uploads"
    backed_up = 0
    BATCH_SIZE = 5  # Procesar de 5 en 5 para no acumular en RAM

    session = SessionLocal()
    try:
        # Solo obtener IDs â€” no cargar objetos completos todavÃ­a
        upload_ids = [
            row[0] for row in session.query(UploadModel.id)
            .filter(
                UploadModel.status.in_(["reviewing", "done", "dashboard"]),
                UploadModel.normalized_content.is_(None),
            )
            .all()
        ]
        print(f"[BACKFILL] {len(upload_ids)} uploads sin contenido en DB.", flush=True)

        for i in range(0, len(upload_ids), BATCH_SIZE):
            batch_ids = upload_ids[i:i + BATCH_SIZE]
            batch = session.query(UploadModel).filter(UploadModel.id.in_(batch_ids)).all()

            for up in batch:
                try:
                    base_dir = getattr(up, "base_dir", None)
                    if base_dir:
                        p = Path(base_dir)
                        if not p.is_absolute():
                            p = (PROJECT_ROOT / p).resolve()
                        if p == _uploads_root:
                            norm_path = p / f"iso_{up.id}" / "processed" / "normalized.xlsx"
                        else:
                            norm_path = p / "processed" / "normalized.xlsx"
                    else:
                        norm_path = _uploads_root / f"iso_{up.id}" / "processed" / "normalized.xlsx"

                    if norm_path.exists():
                        up.normalized_content = norm_path.read_bytes()
                        if not getattr(up, "dashboard_json", None):
                            dash_path = norm_path.parent / "dashboard.json"
                            if dash_path.exists():
                                up.dashboard_json = dash_path.read_text(encoding="utf-8")
                        session.add(up)
                        backed_up += 1
                except Exception as e:
                    print(f"[BACKFILL] Upload {up.id}: error â€“ {e}", flush=True)

            session.commit()
            # Liberar referencias para no acumular en RAM
            session.expire_all()
            del batch
            gc.collect()

        print(f"[BACKFILL] Completado: {backed_up} uploads respaldados.", flush=True)
    except Exception as e:
        session.rollback()
        print(f"[BACKFILL] Error general: {e}", flush=True)
    finally:
        session.close()

    return backed_up


def backfill_original_content():
    """
    Recorre uploads sin original_content y los respalda desde disco.
    Procesa en lotes de 5 para evitar OOM en Render.
    """
    import gc
    from web_comparativas.models import SessionLocal, Upload as UploadModel

    backed_up = 0
    BATCH_SIZE = 5
    session = SessionLocal()
    try:
        upload_ids = [
            row[0] for row in session.query(UploadModel.id)
            .filter(
                UploadModel.original_content.is_(None),
                UploadModel.original_path.isnot(None),
            )
            .all()
        ]
        print(f"[BACKFILL_ORIG] {len(upload_ids)} uploads sin original_content en DB.", flush=True)

        for i in range(0, len(upload_ids), BATCH_SIZE):
            batch_ids = upload_ids[i:i + BATCH_SIZE]
            batch = session.query(UploadModel).filter(UploadModel.id.in_(batch_ids)).all()

            for up in batch:
                try:
                    orig_path = getattr(up, "original_path", None)
                    if not orig_path:
                        continue
                    p = Path(orig_path)
                    if not p.is_absolute():
                        PROJECT_ROOT = Path(__file__).resolve().parents[1]
                        p = (PROJECT_ROOT / p).resolve()
                    if p.exists():
                        up.original_content = p.read_bytes()
                        session.add(up)
                        backed_up += 1
                except Exception as e:
                    print(f"[BACKFILL_ORIG] Upload {up.id}: error â€“ {e}", flush=True)

            session.commit()
            session.expire_all()
            del batch
            gc.collect()

        print(f"[BACKFILL_ORIG] Completado: {backed_up} uploads respaldados.", flush=True)
    except Exception as e:
        session.rollback()
        print(f"[BACKFILL_ORIG] Error general: {e}", flush=True)
    finally:
        session.close()

    return backed_up


def _col_type(table: str, column: str) -> str:
    """Returns the data_type from information_schema for a given table.column, or '' if not found."""
    try:
        with engine.connect() as conn:
            row = conn.execute(text(
                "SELECT data_type FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = :t AND column_name = :c"
            ), {"t": table, "c": column}).fetchone()
        return (row[0] or "").lower() if row else ""
    except Exception:
        return ""


def _table_columns(table: str) -> set[str]:
    try:
        inspector = inspect(engine)
        return {column["name"] for column in inspector.get_columns(table)}
    except Exception:
        return set()


def _column_exists(table: str, column: str) -> bool:
    return column in _table_columns(table)


def _recreate_dimensionamiento_summary_table() -> None:
    from web_comparativas.dimensionamiento.models import DimensionamientoFamilyMonthlySummary
    from web_comparativas.models import Base

    drop_stmt = "DROP TABLE IF EXISTS dimensionamiento_family_monthly_summary"
    if not IS_SQLITE:
        drop_stmt += " CASCADE"

    with engine.begin() as conn:
        conn.execute(text(drop_stmt))

    Base.metadata.create_all(
        bind=engine,
        tables=[DimensionamientoFamilyMonthlySummary.__table__],
    )


def _ensure_dimensionamiento_summary_columns(required_columns: set[str], *, reason: str) -> None:
    summary_columns = _table_columns("dimensionamiento_family_monthly_summary")
    missing_columns = sorted(required_columns - summary_columns)
    if not missing_columns:
        print(
            f"[MIGRATION] Summary schema OK for {reason}. required_columns={sorted(required_columns)}",
            flush=True,
        )
        return

    print(
        "[MIGRATION] Summary schema desalineada: "
        f"reason={reason} missing_columns={missing_columns}. "
        "Recreando tabla con schema actualizado...",
        flush=True,
    )
    _recreate_dimensionamiento_summary_table()
    refreshed_columns = _table_columns("dimensionamiento_family_monthly_summary")
    still_missing = sorted(required_columns - refreshed_columns)
    if still_missing:
        raise RuntimeError(
            "dimensionamiento_family_monthly_summary sigue desalineada "
            f"después de recrear. missing_columns={still_missing}"
        )
    print(f"[MIGRATION] Summary recreada correctamente para {reason}.", flush=True)


def _ensure_dimensionamiento_summary_import_run(session, records_count: int, reason: str):
    from sqlalchemy import select
    from web_comparativas.dimensionamiento.models import DimensionamientoImportRun

    latest_run = session.execute(
        select(DimensionamientoImportRun)
        .where(DimensionamientoImportRun.status == "success")
        .order_by(
            DimensionamientoImportRun.finished_at.desc(),
            DimensionamientoImportRun.id.desc(),
        )
        .limit(1)
    ).scalar_one_or_none()
    if latest_run is not None:
        return latest_run

    latest_run = DimensionamientoImportRun(
        source_path="reconstructed://dimensionamiento_records",
        source_hash=None,
        source_mtime=None,
        mode="rebuild-summary",
        status="success",
        chunk_size=0,
        started_at=dt.datetime.utcnow(),
        finished_at=dt.datetime.utcnow(),
        rows_processed=records_count,
        rows_inserted=0,
        rows_updated=records_count,
        rows_rejected=0,
        expected_columns=None,
        observed_columns=None,
        summary={
            "client_name_strategy": "visible_fallback_v1",
            "reason": reason,
            "records_count": records_count,
        },
        error_message=None,
    )
    session.add(latest_run)
    session.commit()
    session.refresh(latest_run)
    print(
        f"[MIGRATION] Import_run sintético creado id={latest_run.id} reason={reason}.",
        flush=True,
    )
    return latest_run


def ensure_forecast_perf_indexes():
    """
    Crea Ã­ndices en forecast_main y forecast_valorizado para acelerar las
    queries de agregaciÃ³n del mÃ³dulo Forecast.

    Sin estos Ã­ndices, cada request hace seq scan completo sobre las tablas
    de 700k+ filas.  Con ellos, PostgreSQL puede usar index scan para los
    WHERE tipo='hist', perfil, neg, subneg mÃ¡s frecuentes.

    CREATE INDEX CONCURRENTLY no puede ejecutarse dentro de una transacciÃ³n
    explÃ­cita â€” se usa autocommit=True via raw connection.

    Solo aplica en PostgreSQL.  En SQLite se omite.
    """
    if IS_SQLITE:
        print("[MIGRATION] ensure_forecast_perf_indexes: SQLite, saltando.", flush=True)
        return

    indexes = [
        (
            "ix_fc_main_tipo",
            "forecast_main",
            "(tipo)",
        ),
        (
            "ix_fc_main_fecha",
            "forecast_main",
            "(fecha)",
        ),
        (
            "ix_fc_main_tipo_fecha",
            "forecast_main",
            "(tipo, fecha)",
        ),
        (
            "ix_fc_main_perfil",
            "forecast_main",
            "(perfil)",
        ),
        (
            "ix_fc_main_codigo_serie",
            "forecast_main",
            "(codigo_serie)",
        ),
        (
            "ix_fc_val_fecha",
            "forecast_valorizado",
            "(fecha)",
        ),
        (
            "ix_fc_val_perfil_neg_subneg",
            "forecast_valorizado",
            "(perfil, neg, subneg)",
        ),
        (
            "ix_fc_val_cliente_id",
            "forecast_valorizado",
            "(cliente_id)",
        ),
        (
            "ix_fc_val_codigo_fecha",
            "forecast_valorizado",
            "(codigo_serie, fecha)",
        ),
        (
            "ix_fc_val_filters_fecha",
            "forecast_valorizado",
            "(perfil, neg, subneg, fecha)",
        ),
        (
            "ix_fc_val_fantasia",
            "forecast_valorizado",
            "(fantasia)",
        ),
        (
            "ix_fc_imp_hist_codigo_fecha",
            "forecast_imp_hist",
            "(codigo_serie, fecha)",
        ),
        (
            "ix_fc_imp_hist_perfil_fecha",
            "forecast_imp_hist",
            "(perfil, fecha)",
        ),
        (
            "ix_fc_fact2026_codigo_fecha",
            "forecast_fact_2026",
            "(codigo_serie, fecha)",
        ),
        (
            "ix_fc_fact2026_cliente_fecha",
            "forecast_fact_2026",
            "(cliente_id, fecha)",
        ),
        (
            "ix_fc_labs_codigo",
            "forecast_product_labs",
            "(codigo_serie)",
        ),
          (
            "ix_fc_val_fantasia_filters",
            "forecast_valorizado",
            "(fantasia, perfil, neg, subneg, fecha)",
        ),
    ]

    for idx_name, table_name, expr in indexes:
        ddl = (
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {idx_name} "
            f"ON {table_name} {expr}"
        )
        try:
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.execute(text(ddl))
            print(f"[MIGRATION] Ã�ndice Forecast '{idx_name}' verificado/creado.", flush=True)
        except Exception as e:
            msg = str(e).lower()
            if "already exists" in msg or "duplicate" in msg:
                print(f"[MIGRATION] Ã�ndice Forecast '{idx_name}': ya existe. (OK)", flush=True)
            else:
                print(f"[MIGRATION] Ã�ndice Forecast '{idx_name}': advertencia â€“ {e}", flush=True)


def ensure_dimensionamiento_text_columns():
    """
    Convierte de VARCHAR(255) a TEXT las columnas descriptivas largas de las
    tablas de dimensionamiento en PostgreSQL.

    IDEMPOTENTE: verifica information_schema antes de cada ALTER. Si la columna
    ya es TEXT (deploys posteriores), la operaciÃ³n no se ejecuta y el impacto
    en memoria es prÃ¡cticamente nulo.
    """
    if IS_SQLITE:
        print("[MIGRATION] ensure_dimensionamiento_text_columns: SQLite, saltando.", flush=True)
        return

    targets = [
        ("dimensionamiento_records", [
            "producto_nombre_original",
            "cliente_nombre_homologado",
            "cliente_nombre_original",
            "clasificacion_suizo",
            "familia",
            "unidad_negocio",
            "subunidad_negocio",
        ]),
        ("dimensionamiento_family_monthly_summary", [
            "cliente_nombre_homologado",
            "familia",
            "unidad_negocio",
            "subunidad_negocio",
        ]),
    ]

    any_altered = False
    for table, columns in targets:
        for col in columns:
            current_type = _col_type(table, col)
            if current_type == "text":
                print(f"[MIGRATION] {table}.{col}: ya es TEXT. (OK)", flush=True)
                continue
            if not current_type:
                # Tabla o columna no existe aÃºn â€” se crearÃ¡ con el tipo correcto
                print(f"[MIGRATION] {table}.{col}: columna no encontrada, saltando.", flush=True)
                continue
            # Needs conversion
            try:
                with engine.begin() as conn:
                    conn.execute(text(f"ALTER TABLE {table} ALTER COLUMN {col} TYPE TEXT"))
                print(f"[MIGRATION] {table}.{col}: convertida a TEXT.", flush=True)
                any_altered = True
            except Exception as e:
                print(f"[MIGRATION] {table}.{col}: advertencia ALTER TYPE â€“ {e}", flush=True)

    if any_altered:
        print("[MIGRATION] ensure_dimensionamiento_text_columns: columnas convertidas.", flush=True)
    else:
        print("[MIGRATION] ensure_dimensionamiento_text_columns: todo ya era TEXT. (OK)", flush=True)


def ensure_dimensionamiento_summary_perf_indexes():
    """
    Crea Ã­ndices compuestos en dimensionamiento_family_monthly_summary para
    acelerar las consultas de agregaciÃ³n generadas por cada widget del dashboard.

    La tabla resumen ya tiene Ã­ndices en columnas individuales, pero cuando
    hay filtros activos + agregaciÃ³n, PostgreSQL necesita Ã­ndices compuestos
    que cubran las columnas del WHERE y del SELECT simultÃ¡neamente.

    Ã�ndices creados:
      - ix_dim_sum_is_client_cliente  : speeds KPIs client count + clients_by_result
      - ix_dim_sum_resultado_plat     : speeds results_breakdown con filtro plataforma
      - ix_dim_sum_provincia_month    : speeds geo_distribution con filtro fecha
      - ix_dim_sum_unidad_month_total : speeds series por unidad de negocio
      - ix_dim_sum_familia_qty        : speeds top_families / family_consumption

    Solo aplica en PostgreSQL. CREATE INDEX CONCURRENTLY no puede ejecutarse
    dentro de una transacciÃ³n explÃ­cita.
    """
    if IS_SQLITE:
        print("[MIGRATION] ensure_dimensionamiento_summary_perf_indexes: SQLite, saltando.", flush=True)
        return

    indexes = [
        (
            "ix_dim_sum_is_client_cliente",
            "dimensionamiento_family_monthly_summary",
            "(is_client, cliente_nombre_homologado)",
        ),
        (
            "ix_dim_sum_resultado_plat",
            "dimensionamiento_family_monthly_summary",
            "(resultado_participacion, plataforma)",
        ),
        (
            "ix_dim_sum_provincia_month",
            "dimensionamiento_family_monthly_summary",
            "(provincia, month)",
        ),
        (
            "ix_dim_sum_unidad_month_total",
            "dimensionamiento_family_monthly_summary",
            "(unidad_negocio, month, total_registros)",
        ),
        (
            "ix_dim_sum_familia_qty",
            "dimensionamiento_family_monthly_summary",
            "(familia, total_cantidad)",
        ),
          (
            "ix_dim_sum_isclient_family_month",
            "dimensionamiento_family_monthly_summary",
            "(is_client, familia, month)",
        ),
        (
            "ix_dim_sum_isclient_province_month",
            "dimensionamiento_family_monthly_summary",
            "(is_client, provincia, month)",
        ),
        (
            "ix_dim_sum_isclient_result_month",
            "dimensionamiento_family_monthly_summary",
            "(is_client, resultado_participacion, month)",
        ),
        (
            "ix_dim_sum_isclient_unit_month",
            "dimensionamiento_family_monthly_summary",
            "(is_client, unidad_negocio, month)",
        ),
    ]

    for idx_name, table_name, expr in indexes:
        ddl = (
            f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {idx_name} "
            f"ON {table_name} {expr}"
        )
        try:
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
                conn.execute(text(ddl))
            print(f"[MIGRATION] Ã�ndice summary '{idx_name}' verificado/creado.", flush=True)
        except Exception as e:
            msg = str(e).lower()
            if "already exists" in msg or "duplicate" in msg:
                print(f"[MIGRATION] Ã�ndice summary '{idx_name}': ya existe. (OK)", flush=True)
            else:
                print(f"[MIGRATION] Ã�ndice summary '{idx_name}': advertencia â€“ {e}", flush=True)

def ensure_cliente_visible_columns():
    """
    SOLO hace cambios de schema mínimos: agrega cliente_visible a records y verifica
    que la summary tenga la columna.

    El backfill masivo (UPDATE sobre 1M+ rows) fue separado a ensure_cliente_visible_backfill()
    que se ejecuta en background para no bloquear el startup del servidor web y evitar
    que Render mate el deploy por port-bind timeout.
    """
    print("[MIGRATION] Verificando columna cliente_visible en dimensionamiento_records...", flush=True)

    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_records ADD COLUMN cliente_visible TEXT",
            "dimensionamiento_records.cliente_visible"
        )

    print("[MIGRATION] Verificando columna cliente_visible en summary...", flush=True)
    _ensure_dimensionamiento_summary_columns({"cliente_visible"}, reason="cliente_visible")

    print(
        "[MIGRATION] SUCCESS: cliente_visible schema checks done. "
        "Backfill pesado diferido a background (ensure_cliente_visible_backfill).",
        flush=True,
    )


def ensure_comparativa_rows_table():
    """
    Crea la tabla comparativa_rows y sus índices si no existen.
    Esta tabla almacena las filas individuales de comparativas de Mercado Público
    parseadas desde los BLOBs normalized_content, y sirve como fuente de verdad
    para el dashboard de Reporte de Perfiles.
    """
    from web_comparativas.models import ComparativaRow, Base

    try:
        ComparativaRow.__table__.create(bind=engine, checkfirst=True)
        print("[MIGRATION] Tabla 'comparativa_rows' verificada/creada.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Tabla 'comparativa_rows': advertencia — {e}", flush=True)

    indexes = [
        ("ix_comp_rows_fecha_apertura", "comparativa_rows", "(fecha_apertura)"),
        ("ix_comp_rows_upload_proveedor", "comparativa_rows", "(upload_id, proveedor)"),
        ("ix_comp_rows_descripcion_fecha", "comparativa_rows", "(descripcion, fecha_apertura)"),
        ("ix_comp_rows_proveedor_fecha", "comparativa_rows", "(proveedor, fecha_apertura)"),
        ("ix_comp_rows_marca_fecha", "comparativa_rows", "(marca, fecha_apertura)"),
        ("ix_comp_rows_comprador_fecha", "comparativa_rows", "(comprador, fecha_apertura)"),
    ]
    for idx_name, table_name, expr in indexes:
        try:
            with engine.begin() as conn:
                conn.execute(text(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {table_name} {expr}"))
            print(f"[MIGRATION] Índice '{idx_name}' verificado/creado.", flush=True)
        except Exception as e:
            msg = str(e).lower()
            if "already exists" in msg or "duplicate" in msg:
                print(f"[MIGRATION] Índice '{idx_name}': ya existe. (OK)", flush=True)
            else:
                print(f"[MIGRATION] Índice '{idx_name}': advertencia — {e}", flush=True)


def backfill_comparativa_rows():
    """
    Parsea los normalized_content de uploads procesados e inserta filas
    en comparativa_rows. Salta uploads que ya tienen filas. Procesa en
    lotes de 5 para evitar OOM en Render (512MB límite).
    """
    import gc
    import io
    import datetime as _dt
    import pandas as pd
    from web_comparativas.models import SessionLocal, Upload as UploadModel, ComparativaRow

    BATCH_SIZE = 5
    EXCEL_COL_MAP = {
        "Proveedor": "proveedor",
        "Renglón": "renglon",
        "Alternativa": "alternativa",
        "Código": "codigo",
        "Descripción": "descripcion",
        "Cantidad solicitada": "cantidad_solicitada",
        "Unidad de medida": "unidad_medida",
        "Precio unitario": "precio_unitario",
        "Cantidad ofertada": "cantidad_ofertada",
        "Total por renglón": "total_por_renglon",
        "Especificación técnica": "especificacion_tecnica",
        "Marca": "marca",
        "Posicion": "posicion",
        "Rubro": "rubro",
    }

    session = SessionLocal()
    inserted_total = 0
    try:
        # IDs de uploads procesados sin filas en comparativa_rows
        from sqlalchemy import select as sa_select, func as sa_func, exists, literal
        already_synced = {
            row[0] for row in session.execute(
                sa_select(ComparativaRow.upload_id).distinct()
            ).all()
        }

        upload_ids = [
            row[0] for row in session.query(UploadModel.id)
            .filter(
                UploadModel.status.in_(["done", "reviewing", "dashboard"]),
                UploadModel.normalized_content.isnot(None),
            )
            .order_by(UploadModel.id.asc())
            .all()
            if row[0] not in already_synced
        ]

        print(f"[BACKFILL_COMP] {len(upload_ids)} uploads pendientes de sync.", flush=True)

        for i in range(0, len(upload_ids), BATCH_SIZE):
            batch_ids = upload_ids[i:i + BATCH_SIZE]
            batch = session.query(UploadModel).filter(UploadModel.id.in_(batch_ids)).all()

            for up in batch:
                try:
                    norm_bytes = bytes(up.normalized_content)
                    df = pd.read_excel(io.BytesIO(norm_bytes), engine="openpyxl")
                    df.columns = [str(c).strip() for c in df.columns]

                    fecha_apertura = None
                    if up.apertura_fecha:
                        try:
                            fecha_apertura = _dt.date.fromisoformat(up.apertura_fecha.strip()[:10])
                        except Exception:
                            pass

                    rows_to_insert = []
                    for _, row in df.iterrows():
                        rec = {
                            "upload_id": up.id,
                            "fecha_apertura": fecha_apertura,
                            "nro_proceso": up.proceso_nro,
                            "comprador": up.buyer_hint,
                            "plataforma": up.platform_hint,
                            "cuenta": up.cuenta_nro,
                            "provincia": up.province_hint,
                        }
                        for excel_col, model_col in EXCEL_COL_MAP.items():
                            val = row.get(excel_col)
                            if val is not None and not (isinstance(val, float) and pd.isna(val)):
                                if model_col == "posicion":
                                    try:
                                        val = int(val)
                                    except Exception:
                                        val = None
                                elif model_col in ("cantidad_solicitada", "precio_unitario",
                                                   "cantidad_ofertada", "total_por_renglon"):
                                    try:
                                        val = float(val)
                                    except Exception:
                                        val = None
                                else:
                                    val = str(val).strip() if val else None
                                rec[model_col] = val

                        rows_to_insert.append(rec)

                    if rows_to_insert:
                        session.bulk_insert_mappings(ComparativaRow, rows_to_insert)
                        inserted_total += len(rows_to_insert)

                except Exception as e:
                    print(f"[BACKFILL_COMP] Upload {up.id}: error — {e}", flush=True)

            session.commit()
            session.expire_all()
            del batch
            gc.collect()

        print(f"[BACKFILL_COMP] Completado: {inserted_total} filas insertadas.", flush=True)
    except Exception as e:
        session.rollback()
        print(f"[BACKFILL_COMP] Error general: {e}", flush=True)
    finally:
        session.close()

    return inserted_total


def ensure_cliente_visible_backfill():
    """
    Backfill de cliente_visible e is_client en dimensionamiento_records.

    DEBE correrse en background, NUNCA en startup bloqueante.

    Pre-check rápido con EXISTS: si no hay filas con cliente_visible NULL/vacío,
    es un no-op instantáneo (no hace ningún UPDATE). Cuando los records ya están
    poblados (el caso normal tras primer deploy) el costo es ~1-2s de index scan.
    """
    if IS_SQLITE:
        return

    print("[MIGRATION] Backfill cliente_visible: verificando si hay NULLs...", flush=True)
    with engine.connect() as conn:
        needs_backfill = conn.execute(
            text(
                "SELECT EXISTS("
                "  SELECT 1 FROM dimensionamiento_records"
                "  WHERE cliente_visible IS NULL OR cliente_visible = ''"
                "  LIMIT 1"
                ")"
            )
        ).scalar()

    if not needs_backfill:
        print("[MIGRATION] Backfill cliente_visible: sin NULLs, skip. (OK)", flush=True)
        return

    print("[MIGRATION] Backfill cliente_visible: hay NULLs, ejecutando UPDATEs...", flush=True)
    with engine.begin() as conn:
        conn.execute(text("SET statement_timeout = 0"))

        # 1. Corregir is_client para registros sin homologado válido
        conn.execute(
            text("""
            UPDATE dimensionamiento_records
            SET is_client = FALSE
            WHERE (cliente_visible IS NULL OR cliente_visible = '')
              AND (
                TRIM(COALESCE(cliente_nombre_homologado, '')) = ''
                OR UPPER(TRIM(COALESCE(cliente_nombre_homologado, ''))) IN ('SIN DATO', 'SIN_DATO')
              )
            """)
        )

        # 2. Poblar cliente_visible donde falta
        conn.execute(
            text("""
            UPDATE dimensionamiento_records
            SET cliente_visible = CASE
                WHEN TRIM(COALESCE(cliente_nombre_homologado, '')) = ''
                     OR UPPER(TRIM(COALESCE(cliente_nombre_homologado, ''))) IN ('SIN DATO', 'SIN_DATO')
                THEN cliente_nombre_original
                ELSE cliente_nombre_homologado
            END
            WHERE cliente_visible IS NULL OR cliente_visible = ''
            """)
        )

    print("[MIGRATION] Backfill cliente_visible: UPDATEs completados.", flush=True)


def ensure_dimensionamiento_valorizacion_columns():
    """
    Agrega valorizacion_estimada a dimensionamiento_records y
    total_valorizacion a dimensionamiento_family_monthly_summary.
    Idempotente: ignora si las columnas ya existen.
    """
    print("[MIGRATION] Verificando columna valorizacion_estimada en dimensionamiento_records...", flush=True)
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_records ADD COLUMN valorizacion_estimada DOUBLE PRECISION DEFAULT 0",
            "dimensionamiento_records.valorizacion_estimada",
        )

    print("[MIGRATION] Verificando columna total_valorizacion en dimensionamiento_family_monthly_summary...", flush=True)
    _ensure_dimensionamiento_summary_columns(
        {"cliente_visible", "total_valorizacion"},
        reason="valorizacion",
    )

    print("[MIGRATION] SUCCESS: valorizacion columns schema checks done.", flush=True)


def ensure_dimensionamiento_entidad_columns():
    """Columnas de resolución de identidad de clientes (ver dimensionamiento/identity.py).

    - dimensionamiento_records.cliente_entidad_id
    - dimensionamiento_family_monthly_summary.cliente_entidad_id / es_cliente_entidad

    La tabla registry `dimensionamiento_cliente_entidad` la crea Base.metadata.create_all
    (es un modelo ORM nuevo). Acá solo se hacen los ALTER ADD COLUMN no destructivos +
    índices, idempotentes en SQLite y Postgres. NO se backfillea acá: el poblado corre en
    el finalize de ingesta / script de backfill (rebuild_client_entities).
    """
    print("[MIGRATION] Verificando columnas de identidad de clientes en Dimensionamiento...", flush=True)
    # Cada _add_column_safe corre en su propio SAVEPOINT: un "already exists" (benigno) ya
    # NO envenena la transacción ni arrastra a las siguientes con InFailedSqlTransaction.
    # `ok` queda False solo ante un error REAL (no ante idempotencia).
    ok = True
    with engine.begin() as conn:
        ok &= _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_records ADD COLUMN cliente_entidad_id INTEGER",
            "dimensionamiento_records.cliente_entidad_id",
        )
        ok &= _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_family_monthly_summary ADD COLUMN cliente_entidad_id INTEGER",
            "dimensionamiento_family_monthly_summary.cliente_entidad_id",
        )
        ok &= _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_family_monthly_summary ADD COLUMN es_cliente_entidad BOOLEAN",
            "dimensionamiento_family_monthly_summary.es_cliente_entidad",
        )
        # Índices (IF NOT EXISTS válido en SQLite y Postgres)
        for ddl, desc in (
            ("CREATE INDEX IF NOT EXISTS ix_dim_records_entidad ON dimensionamiento_records (import_run_id, cliente_entidad_id)", "ix_dim_records_entidad"),
            ("CREATE INDEX IF NOT EXISTS ix_dim_summary_entidad ON dimensionamiento_family_monthly_summary (import_run_id, cliente_entidad_id)", "ix_dim_summary_entidad"),
            ("CREATE INDEX IF NOT EXISTS ix_dim_summary_es_cliente_entidad ON dimensionamiento_family_monthly_summary (import_run_id, es_cliente_entidad)", "ix_dim_summary_es_cliente_entidad"),
            # Aceleran el resolvedor (UPDATE por CUIT / por nombre original) y la capa C
            # (propagación summary→records por cliente_visible). Evitan full scans.
            ("CREATE INDEX IF NOT EXISTS ix_dim_records_run_cuit ON dimensionamiento_records (import_run_id, cuit)", "ix_dim_records_run_cuit"),
            ("CREATE INDEX IF NOT EXISTS ix_dim_records_run_original ON dimensionamiento_records (import_run_id, cliente_nombre_original)", "ix_dim_records_run_original"),
            ("CREATE INDEX IF NOT EXISTS ix_dim_records_run_visible ON dimensionamiento_records (import_run_id, cliente_visible)", "ix_dim_records_run_visible"),
        ):
            ok &= _add_column_safe(conn, ddl, desc)
    if ok:
        print("[MIGRATION] SUCCESS: columnas/indices de identidad verificados/creados (todo OK o ya existente).", flush=True)
    else:
        print("[MIGRATION] ATENCION: alguna sentencia de identidad fallo con ERROR REAL (ver traceback arriba). "
              "El esquema de identidad puede estar incompleto — NO asumir que quedo aplicado.", flush=True)


def ensure_dimensionamiento_import_runs_oportunidades_ref_month_column():
    """`dimensionamiento_import_runs.oportunidades_ref_month` (ago-2026, optimización de
    /list Oportunidades — medido: `_window_meta` recalculando esto en cada carga se
    llevaba ~20s, 82% del tiempo total del endpoint). Ver comentario en
    `models.DimensionamientoImportRun`. Columna nueva, nullable: no rompe runs
    existentes — quedan NULL, `_window_meta` cae al cálculo on-the-fly para esos
    (sin backfill forzado, ver comentario en oportunidades_router.py::_window_meta).
    Se puebla sola en runs NUEVOS desde `refresh_default_dashboard_snapshot`
    (query_service.py) — NO desde `rebuild_oportunidades_for_run`, que no está
    enganchada a ningún lado automático del pipeline (ver comentario en
    models.DimensionamientoImportRun).
    """
    with engine.begin() as conn:
        ok = _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_import_runs ADD COLUMN oportunidades_ref_month DATE",
            "dimensionamiento_import_runs.oportunidades_ref_month",
        )
    if ok:
        print("[MIGRATION] SUCCESS: dimensionamiento_import_runs.oportunidades_ref_month verificada/creada.", flush=True)
    else:
        print("[MIGRATION] ATENCION: no se pudo verificar/crear oportunidades_ref_month (ver traceback arriba).", flush=True)


def ensure_dimensionamiento_import_runs_dashboard_precalc_columns():
    """`dimensionamiento_import_runs.platform_values` / `.cuenta_entidad_map` /
    `.global_totals` (ago-2026, auditoría de rendimiento de Dimensionamiento —
    ver comentario en `models.DimensionamientoImportRun`). Columnas nuevas,
    nullable: no rompen runs existentes — quedan NULL, `query_service.py` cae
    al cálculo on-the-fly de siempre para esos (mismo criterio que
    `oportunidades_ref_month`). Se pueblan solas en runs NUEVOS desde
    `refresh_default_dashboard_snapshot`, que `ingest_dimensionamiento_csv`
    llama automáticamente después de cada import — a diferencia de
    `oportunidades_ref_month`, que depende de un paso manual aparte.
    """
    with engine.begin() as conn:
        ok = _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_import_runs ADD COLUMN platform_values JSON",
            "dimensionamiento_import_runs.platform_values",
        )
        ok &= _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_import_runs ADD COLUMN cuenta_entidad_map JSON",
            "dimensionamiento_import_runs.cuenta_entidad_map",
        )
        ok &= _add_column_safe(
            conn,
            "ALTER TABLE dimensionamiento_import_runs ADD COLUMN global_totals JSON",
            "dimensionamiento_import_runs.global_totals",
        )
    if ok:
        print("[MIGRATION] SUCCESS: dimensionamiento_import_runs.platform_values/cuenta_entidad_map/"
              "global_totals verificadas/creadas.", flush=True)
    else:
        print("[MIGRATION] ATENCION: no se pudo verificar/crear platform_values/cuenta_entidad_map/"
              "global_totals (ver traceback arriba).", flush=True)


def ensure_dimensionamiento_entidad_backfill():
    """Backfill AUTOMÁTICO de identidad si el registry está VACÍO para el run activo
    (arranque en frío post-deploy: las columnas existen pero nadie resolvió todavía).

    Corre dentro del hilo de mantenimiento (background), NUNCA sincrónico en el arranque:
    resolver 300k+ filas bloquearía el port-bind y Render mataría el deploy (mismo motivo
    por el que el backfill de cliente_visible se difirió a background). Mientras tanto, la
    card muestra el número anterior vía el fallback (no 0). Al terminar refresca el snapshot
    e invalida el caché para que la card pase al número resuelto sin reiniciar.

    En arranques normales (registry ya poblado) es un COUNT y retorna: los wipes del summary
    los cubre la capa C (ensure_dimensionamiento_entidad_populated).
    """
    try:
        from web_comparativas.models import SessionLocal
        from web_comparativas.dimensionamiento.identity import (
            rebuild_client_entities,
            latest_success_run_id,
            _record_identidad_estado,
        )
        from web_comparativas.dimensionamiento.query_service import (
            refresh_default_dashboard_snapshot,
            invalidate_query_cache,
        )

        session = SessionLocal()
        active_run_id = None
        try:
            active_run_id = latest_success_run_id(session)
            if active_run_id is None:
                return
            registry_count = session.execute(
                text("SELECT COUNT(*) FROM dimensionamiento_cliente_entidad WHERE import_run_id = :r"),
                {"r": active_run_id},
            ).scalar_one()
            if registry_count > 0:
                return  # ya resuelto; los wipes los cubre la capa C
            print(
                f"[MIGRATION] entidad_backfill: registry VACIO para run {active_run_id} "
                f"(arranque en frio) -> resolviendo identidad en background...",
                flush=True,
            )
            stats = rebuild_client_entities(session, active_run_id, commit=True)
            # Invalidar el caché ANTES de refrescar el snapshot: el registry cambió y el
            # cache de _entity_registry quedó viejo (vacío); si refrescáramos antes, el
            # snapshot se generaría con el número del fallback en vez del resuelto.
            invalidate_query_cache()
            try:
                refresh_default_dashboard_snapshot(session, import_run_id=active_run_id, commit=True)
                invalidate_query_cache()
            except Exception as e:
                print(f"[MIGRATION] entidad_backfill: refresh snapshot advertencia - {e}", flush=True)
            _record_identidad_estado(session, active_run_id, ok=True)
            print(f"[MIGRATION] entidad_backfill: COMPLETADO run {active_run_id} stats={stats}", flush=True)
        except Exception as e:
            session.rollback()
            if active_run_id is not None:
                _record_identidad_estado(session, active_run_id, error=str(e))
            print(f"[MIGRATION] entidad_backfill: FALLO run {active_run_id} - {e}", flush=True)
        finally:
            session.close()
    except Exception as e:
        print(f"[MIGRATION] entidad_backfill: advertencia - {e}", flush=True)


def ensure_dimensionamiento_entidad_populated():
    """CAPA C en el arranque: asegura que el summary del run activo tenga poblada la
    identidad de clientes (cliente_entidad_id / es_cliente_entidad).

    Debe correr DESPUÉS de ensure_dimensionamiento_summary_populated (que puede reconstruir
    el summary) y cubre también el camino del push a prod donde el rebuild se saltea y el
    summary subido no trae identidad. Es barata: si no hay filas en NULL, es un COUNT y
    retorna. NO corre el resolvedor pesado (records ya está resuelto de una corrida previa
    o del backfill). Nunca interrumpe el arranque.
    """
    try:
        from web_comparativas.models import SessionLocal
        from web_comparativas.dimensionamiento.identity import ensure_entidad_columns_populated
        from web_comparativas.dimensionamiento.query_service import refresh_default_dashboard_snapshot

        session = SessionLocal()
        try:
            active_run_id = session.execute(
                text(
                    "SELECT id FROM dimensionamiento_import_runs WHERE status = 'success' "
                    "ORDER BY finished_at DESC, id DESC LIMIT 1"
                )
            ).scalar_one_or_none()
            if active_run_id is None:
                print("[MIGRATION] entidad_populated: no hay corrida success. (Saltando)", flush=True)
                return
            repaired = ensure_entidad_columns_populated(session, active_run_id, commit=True)
            if repaired:
                print(
                    f"[MIGRATION] entidad_populated: CAPA C reparó {repaired} filas de summary "
                    f"del run {active_run_id} (identidad en NULL). Si se repite en cada arranque, "
                    f"hay una ruta que puebla el summary sin identidad.",
                    flush=True,
                )
            else:
                print(f"[MIGRATION] entidad_populated: summary run {active_run_id} OK (identidad completa).", flush=True)
            # El snapshot del dashboard es una 3ra capa de caché: pudo haberse generado con
            # la identidad en NULL (0 entidades) durante una ventana de wipe, o venir del
            # push a prod con el clientes del cliente (sin resolución). Lo regeneramos SIEMPRE
            # server-side desde la summary ya reparada, para que la card no sirva un valor viejo.
            try:
                refresh_default_dashboard_snapshot(session, import_run_id=active_run_id, commit=True)
                print(f"[MIGRATION] entidad_populated: snapshot del dashboard regenerado (run {active_run_id}).", flush=True)
            except Exception as e:
                print(f"[MIGRATION] entidad_populated: refresh snapshot advertencia – {e}", flush=True)
        finally:
            session.close()
    except Exception as e:
        print(f"[MIGRATION] entidad_populated: advertencia – {e}", flush=True)


def ensure_forecast_effective_month_column():
    """
    Agrega la columna effective_from_month a forecast_user_overrides.

    Almacena el primer mes desde el cual un override es vigente ("YYYY-MM"),
    calculado con la regla de corte día 20:
      - Guardado el día <=20 → vigente desde el mes siguiente.
      - Guardado el día  >20 → vigente desde el mes subsiguiente.

    NULL en registros anteriores = sin restricción temporal (compatible hacia atrás).
    Idempotente: ignora si la columna ya existe.
    """
    with engine.begin() as conn:
        _add_column_safe(
            conn,
            "ALTER TABLE forecast_user_overrides ADD COLUMN effective_from_month VARCHAR(7)",
            "forecast_user_overrides.effective_from_month",
        )
    print("[MIGRATION] Columna forecast_user_overrides.effective_from_month verificada/creada.", flush=True)


def ensure_dimensionamiento_composite_constraints():
    """
    Actualiza las restricciones unicas en PostgreSQL para incluir import_run_id,
    permitiendo la convivencia de corridas de staging y produccion sin colisiones.
    Solo aplica en PostgreSQL (en SQLite se omite).
    """
    if IS_SQLITE:
        print("[MIGRATION] ensure_dimensionamiento_composite_constraints: SQLite, saltando.", flush=True)
        return

    print("[MIGRATION] Verificando restricciones compuestas de dimensionamiento...", flush=True)

    # 1. dimensionamiento_records
    try:
        with engine.begin() as conn:
            # Dropear la constraint unica vieja si existe
            conn.execute(text(
                "ALTER TABLE dimensionamiento_records DROP CONSTRAINT IF EXISTS dimensionamiento_records_id_registro_unico_key"
            ))
            # Agregar la nueva si no existe
            # PostgreSQL no tiene ADD CONSTRAINT IF NOT EXISTS, entonces manejamos el error
            try:
                conn.execute(text(
                    "ALTER TABLE dimensionamiento_records ADD CONSTRAINT uq_dim_records_id_run UNIQUE (id_registro_unico, import_run_id)"
                ))
                print("[MIGRATION] Restriccion uq_dim_records_id_run creada en dimensionamiento_records.", flush=True)
            except Exception as e:
                msg = str(e).lower()
                if "already exists" in msg:
                    print("[MIGRATION] Restriccion uq_dim_records_id_run ya existe en dimensionamiento_records. (OK)", flush=True)
                else:
                    raise e
    except Exception as e:
        print(f"[MIGRATION] Error en records composite constraint: {e}", flush=True)

    # 2. dimensionamiento_family_monthly_summary
    # ANTES este bloque dropeaba y recreaba la constraint EN CADA ARRANQUE ("recrearla
    # siempre"). En prod el ADD CONSTRAINT construye el indice unico sobre toda la tabla
    # y muere por statement_timeout; como DROP+ADD iban en la MISMA transaccion, el
    # rollback restauraba la constraint vieja y el ciclo se repetia en cada arranque.
    # Ahora: introspeccion primero. Si existe, NUNCA se recrea en el arranque (si su
    # definicion difiere, eso es una operacion deliberada via el endpoint admin
    # rebuild-summary-constraint). Solo se crea si NO existe (base nueva).
    desired_cols = {
        "month", "plataforma", "cliente_nombre_homologado", "cliente_visible",
        "provincia", "familia", "unidad_negocio", "subunidad_negocio",
        "resultado_participacion", "is_identified", "is_client", "import_run_id",
    }
    try:
        with engine.begin() as conn:
            existing_cols = conn.execute(text(
                "SELECT a.attname FROM pg_constraint c "
                "JOIN unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord) ON TRUE "
                "JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum "
                "WHERE c.conname = 'uq_dim_family_monthly_summary' "
                "AND c.conrelid = 'dimensionamiento_family_monthly_summary'::regclass "
                "ORDER BY k.ord"
            )).scalars().all()
        if existing_cols:
            if set(existing_cols) == desired_cols:
                print("[MIGRATION] uq_dim_family_monthly_summary ya existe con las 12 columnas esperadas. (OK, skip)", flush=True)
            else:
                print(
                    "[MIGRATION][WARN] uq_dim_family_monthly_summary existe con columnas "
                    f"{list(existing_cols)} (distintas de las 12 esperadas). NO se recrea en el "
                    "arranque (timeoutea). Si hace falta alinearla, usar el endpoint admin "
                    "POST /admin/rebuild-summary-constraint (indice CONCURRENTLY + swap).",
                    flush=True,
                )
        else:
            with engine.begin() as conn:
                _add_column_safe(
                    conn,
                    "ALTER TABLE dimensionamiento_family_monthly_summary ADD CONSTRAINT uq_dim_family_monthly_summary UNIQUE ("
                    "month, plataforma, cliente_nombre_homologado, cliente_visible, provincia, familia, "
                    "unidad_negocio, subunidad_negocio, resultado_participacion, is_identified, is_client, import_run_id"
                    ")",
                    "Constraint uq_dim_family_monthly_summary (creacion inicial)",
                )
    except Exception as e:
        print(f"[MIGRATION] Error al verificar uq_dim_family_monthly_summary: {e}", flush=True)
        print(traceback.format_exc(), flush=True)

    # 3. dimensionamiento_dashboard_snapshots
    # Diagnostico previo: loguear indices y constraints actuales para auditar.
    try:
        with engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE tablename = 'dimensionamiento_dashboard_snapshots'"
            )).fetchall()
            print(f"[MIGRATION][DIAG] Indices actuales en snapshots: {[r[0] for r in rows]}", flush=True)
            crows = conn.execute(text(
                "SELECT conname, contype FROM pg_constraint "
                "WHERE conrelid = 'dimensionamiento_dashboard_snapshots'::regclass"
            )).fetchall()
            print(f"[MIGRATION][DIAG] Constraints actuales en snapshots: {[(r[0], r[1]) for r in crows]}", flush=True)
    except Exception as e:
        print(f"[MIGRATION][DIAG] Error al diagnosticar snapshots: {e}", flush=True)

    # Paso 3a: eliminar la constraint con su nombre real (ix_ prefix).
    # DROP INDEX falla si es backing index de una constraint; se necesita DROP CONSTRAINT.
    # Cada intento en su propia transaccion para que un fallo no aborte los demas.
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "ALTER TABLE dimensionamiento_dashboard_snapshots "
                "DROP CONSTRAINT IF EXISTS ix_dimensionamiento_dashboard_snapshots_snapshot_key"
            ))
            print("[MIGRATION] DROP CONSTRAINT ix_dimensionamiento_dashboard_snapshots_snapshot_key ejecutado.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Nota DROP CONSTRAINT ix_: {e}", flush=True)

    # Paso 3b: intentar como indice standalone por si no era backing de constraint.
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "DROP INDEX IF EXISTS public.ix_dimensionamiento_dashboard_snapshots_snapshot_key"
            ))
            print("[MIGRATION] DROP INDEX public.ix_dimensionamiento_dashboard_snapshots_snapshot_key ejecutado.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Nota DROP INDEX public.ix_: {e}", flush=True)

    # Paso 3c: eliminar tambien con nombre convencional PostgreSQL por si acaso.
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "ALTER TABLE dimensionamiento_dashboard_snapshots "
                "DROP CONSTRAINT IF EXISTS dimensionamiento_dashboard_snapshots_snapshot_key_key"
            ))
            print("[MIGRATION] DROP CONSTRAINT _key_key ejecutado.", flush=True)
    except Exception as e:
        print(f"[MIGRATION] Nota DROP CONSTRAINT _key_key: {e}", flush=True)

    # Paso 3d: crear la constraint compuesta correcta si no existe.
    try:
        with engine.begin() as conn:
            conn.execute(text(
                "ALTER TABLE dimensionamiento_dashboard_snapshots "
                "ADD CONSTRAINT uq_dim_dashboard_snapshots_key_run "
                "UNIQUE (snapshot_key, import_run_id)"
            ))
            print("[MIGRATION] Constraint uq_dim_dashboard_snapshots_key_run creada.", flush=True)
    except Exception as e:
        msg = str(e).lower()
        if "already exists" in msg:
            print("[MIGRATION] Constraint uq_dim_dashboard_snapshots_key_run ya existe. (OK)", flush=True)
        else:
            print(f"[MIGRATION] Error al crear constraint compuesta snapshots: {e}", flush=True)

    # Diagnostico final: confirmar que el indice unico global fue eliminado.
    try:
        with engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT indexname FROM pg_indexes "
                "WHERE tablename = 'dimensionamiento_dashboard_snapshots'"
            )).fetchall()
            print(f"[MIGRATION][DIAG] Indices finales en snapshots: {[r[0] for r in rows]}", flush=True)
    except Exception as e:
        print(f"[MIGRATION][DIAG] Error diagnostico final snapshots: {e}", flush=True)



def ensure_indicadores_schema_v2(target_engine=None):
    """Recrea las tablas ind_* de DATOS que quedaron con esquema VIEJO (sin
    import_run_id) tras el deploy del patrón de corridas, y limpia las _staging
    huérfanas. DEBE correr ANTES de Base.metadata.create_all: create_all no
    altera tablas existentes, así que acá se DROPEAN las viejas (solo si están
    VACÍAS) para que create_all las recree con el esquema nuevo.

    Guards (idempotente y a prueba de datos):
      - tabla no existe                  -> skip (create_all la creará).
      - tabla ya tiene import_run_id    -> skip (ya migrada).
      - tabla vieja CON filas           -> NO SE TOCA (warning: migración manual).
      - tabla vieja vacía               -> DROP.
      - _staging huérfanas: DROP solo si vacías (create_all NO las recrea).
    Nunca crashea el arranque: cualquier error se loguea y se sigue.
    """
    _PFX = "[MIGRATION ind-schema-v2]"
    eng = target_engine if target_engine is not None else engine
    TABLAS_DATOS = [
        "ind_rentabilidad_lineas",
        "ind_inflacion_pvp_mensual",
        "ind_inflacion_facturacion_mensual",
        "ind_articulos",
    ]
    TABLAS_STAGING_HUERFANAS = [
        "ind_articulos_staging",
        "ind_rentabilidad_lineas_staging",
    ]
    try:
        insp = inspect(eng)
        existentes = set(insp.get_table_names())

        def _count(tabla: str) -> int:
            with eng.connect() as conn:
                return conn.execute(text(f"SELECT COUNT(*) FROM {tabla}")).scalar() or 0

        for tabla in TABLAS_DATOS:
            if tabla not in existentes:
                print(f"{_PFX} {tabla}: no existe, skip (create_all la creará).", flush=True)
                continue
            columnas = {c["name"] for c in insp.get_columns(tabla)}
            if "import_run_id" in columnas:
                print(f"{_PFX} {tabla}: ya migrada (tiene import_run_id), skip.", flush=True)
                continue
            n = _count(tabla)
            if n > 0:
                print(f"{_PFX} WARNING: {tabla} tiene esquema viejo y {n} filas — "
                      f"NO se dropea; requiere migración manual.", flush=True)
                continue
            with eng.begin() as conn:
                conn.execute(text(f"DROP TABLE {tabla}"))
            print(f"{_PFX} {tabla}: esquema viejo y vacía -> DROP "
                  f"(create_all la recrea con import_run_id).", flush=True)

        for tabla in TABLAS_STAGING_HUERFANAS:
            if tabla not in existentes:
                print(f"{_PFX} {tabla}: no existe, skip.", flush=True)
                continue
            n = _count(tabla)
            if n > 0:
                print(f"{_PFX} WARNING: {tabla} (staging huérfana) tiene {n} filas — "
                      f"NO se dropea; revisar a mano.", flush=True)
                continue
            with eng.begin() as conn:
                conn.execute(text(f"DROP TABLE {tabla}"))
            print(f"{_PFX} {tabla}: staging huérfana vacía -> DROP.", flush=True)
    except Exception as e:
        print(f"{_PFX} ERROR (la app sigue, no se crashea el arranque): {e}", flush=True)
