# Runbook prod — Match: decisiones por par + restauración de pisadas

**Qué cambia:** la decisión de Match se guarda por **par (descripción, código)**, no por descripción.
Una descripción puede quedar homologada con varios artículos (decisión de la coordinadora de
Mercado Privado y Hugo, nov-2026). Después del deploy se restauran desde la bitácora las
decisiones que borró la regla vieja (regla **SOLO AGREGAR**: nadie baja en el ranking).

Todos los comandos son de PowerShell, en una línea y desde la raíz del repo. `<URL>` es la
`DATABASE_URL` **externa** de Render.

---

## 0. Antes de empezar

- Código: commit con
  - `web_comparativas/match/models.py`
  - `web_comparativas/migrations.py`
  - `web_comparativas/main.py`
  - `web_comparativas/routers/match_router.py`
  - `web_comparativas/match/service.py`
  - `web_comparativas/templates/mercado_privado_match.html`
  - `scripts/restore_match_pisadas.py`
  - los tests `tests/test_match_decision_por_par.py` y `tests/test_match_restore_pisadas.py`
- Tests locales: `.\.venv\Scripts\python.exe -m pytest tests/test_match_*.py -q` → **24 passed**.
- Elegí un horario con poca actividad en Match. El deploy toma un lock corto sobre
  `match_homologaciones`, y entre el deploy y la restauración conviene que nadie esté decidiendo.

## 1. Foto previa (solo lectura)

```
$env:DATABASE_URL="<URL>"; .\.venv\Scripts\python.exe diagnose_match_pisadas_readonly.py; Remove-Item Env:DATABASE_URL
```

Verificá:
- `Validación ... ✓ coincide exacto`.
- `Verificación: nadie baja en el ranking ✓`.
- El ranking esperado, con los datos del 16/11 09:29:

  | Usuaria | Ranking esperado |
  |---|---|
  | Ayelen | 9.296 |
  | Ariel | 3.485 |
  | Facundo | 1.473 |
  | Yanina | 565 |
  | Nerina | 432 |
  | Myriam | 234 |

  Puede variar por las decisiones tomadas después de esa corrida, o por los pares excluidos
  (descarte a propósito del mismo par), que el script lista por usuaria.

Respaldo de las dos tablas a CSV (solo lectura):

```
$env:DATABASE_URL="<URL>"; .\.venv\Scripts\python.exe -c "import os,pandas as pd,sqlalchemy as sa; e=sa.create_engine(os.environ['DATABASE_URL'].replace('postgres://','postgresql://',1),connect_args={'options':'-c default_transaction_read_only=on'}); [pd.read_sql(f'select * from {t}',e).to_csv(f'outputs/backup_{t}_pre_par.csv',index=False,sep=';',encoding='utf-8-sig') for t in ('match_homologaciones','match_homologacion_eventos')]; print('ok')"; Remove-Item Env:DATABASE_URL
```

## 2. Deploy

Push y deploy en Render. Al arrancar, la app corre `ensure_match_homologaciones_por_par`:
1. borra el UNIQUE viejo (solo descripción);
2. agrega `uq_match_homologaciones_prod_cod`;
3. crea un índice por descripción.

Todo va en una transacción con `lock_timeout` de 15 s. No borra ni cambia filas.

En el log de Render buscá **una** de estas líneas:
- ✅ `[MIGRATION] SUCCESS: match_homologaciones por par -> Postgres: UNIQUE por par aplicado (...; filas N -> N)`. Los dos N tienen que ser iguales.
- ⚠️ `[MIGRATION] ERROR match_homologaciones por par ...`: no consiguió el lock. La tabla queda como estaba. Hacé **Restart** del servicio y volvé a mirar el log. Mientras tanto, decidir una segunda candidata de una descripción ya decidida da error 500 (por el UNIQUE viejo): no se pierde nada, pero no avances hasta ver el SUCCESS.

Verificación por curl (el mismo token de import de Dimensionamiento):

```
curl.exe -s "https://web-comparativas.onrender.com/api/mercado-privado/match/admin/estado" -H "X-Import-Token: <TOKEN>"
```

Tiene que decir `"homologaciones_por_par": true`.

Pediles a las usuarias que **recarguen** la página de Match:
- Con la pestaña vieja, el aviso de reemplazo no aparece: el reemplazo no se guarda y se ve un error.
- Deshacer sin código funciona solo si la descripción tiene una única decisión.

## 3. Restauración: plan (solo lectura)

```
$env:DATABASE_URL="<URL>"; .\.venv\Scripts\python.exe scripts\restore_match_pisadas.py; Remove-Item Env:DATABASE_URL
```

Verificá:
- `UNIQUE por par: sí; UNIQUE viejo por descripción: no`. Si dice que no, el deploy del paso 2 no migró: no sigas.
- `Validación ... ✓ coincide`.
- `pares a insertar: N`. Referencia del 16/11: unos 750 (609 homologados + 141 descartados), menos los excluidos.
- La tabla `antes / después` por usuaria: solo sube.
- `outputs/match_restauracion_excluidos_*.csv`: pares que **no** se restauran porque alguien descartó a propósito el mismo par. Revisalos a mano.
- `outputs/match_restauracion_plan_*.csv`: lo que se va a insertar, con autora, fecha original e historia.

## 4. Restauración: aplicar

Con el N que mostró el plan:

```
$env:DATABASE_URL="<URL>"; .\.venv\Scripts\python.exe scripts\restore_match_pisadas.py --apply --esperado <N>; Remove-Item Env:DATABASE_URL
```

Qué hace y qué controla:
- Inserta por lotes de 200, con un commit por lote.
- Por cada par deja un evento `restaurado` (usuario `sistema:restauracion`).
- Guarda `outputs/match_restauracion_aplicada_*.csv` con el resultado de cada par.
- Al final imprime `Ranking: nadie bajó ✓`.
- Se niega a aplicar si:
  - la tabla no coincide con la bitácora (código 4);
  - N no coincide con el plan (código 5);
  - falta la migración (código 3).
- **Si se corta:** volvé al paso 3. El plan nuevo ya no trae lo insertado; aplicá con su N. Si una usuaria decidió un par entre el plan y el apply, ese par figura `ya_existia` y no se pisa.

## 5. Después

- `diagnose_match_pisadas_readonly.py`: el plan de restauración tiene que dar 0 pares a insertar.
  La sección "Validación (regla ACTUAL)" de ese script **ya no coincide** después del deploy, y es
  lo esperable: reproduce la regla vieja.
- Mandá a los homologadores `outputs/Match_contradicciones_para_revision_20261116.xlsx`
  (15 descripciones con dos artículos no equivalentes). Las que marquen QUITAR se deshacen desde
  "Ver decididas" en el artículo correspondiente.

## Volver atrás

- **Antes del paso 4** (sin restauración), el código viejo funciona solo si ninguna descripción
  tiene más de una fila. Después del deploy las usuarias van a crear filas así enseguida, y con
  el código viejo `_upsert_homologacion` falla (`MultipleResultsFound`). Volver atrás implica
  borrar decisiones: **no se recomienda**. Preferí corregir hacia adelante.
- **Después del paso 4:** los pares restaurados se identifican por su evento `restaurado` y por
  el CSV aplicado. Si hiciera falta sacarlos, borrá esas filas por (descripción, código) desde
  ese CSV.

## Notas

- El manejador global de errores (`main.py`, `http_exception_handler`) devuelve `{"error": "..."}`
  en `/api/*` y convierte cualquier `detail` en texto. Por eso el 409 de Match se arma en el
  endpoint (`ConflictoDecision`), con `detail` estructurado. El JS nuevo también muestra `error`
  en los demás errores; antes se veía solo "HTTP 4xx".
- Local (SQLite con StaticPool): justo después del arranque, las tareas `[BACKGROUND]` comparten
  la única conexión con los requests y pueden deshacer un INSERT a medias (se vio una vez en la
  prueba: el evento quedó sin su fila). Es un riesgo que ya existía en local; en Postgres cada
  request tiene su propia conexión.
