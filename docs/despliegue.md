# Despliegue de la API (Vercel) y publicación semanal (GitHub Actions)

La API (`app.py`, FastAPI) solo lee `artifacts/predictions.json`: no descarga ni recalcula nada
en cada petición. Se despliega en **Vercel Hobby** (gratuito, HTTPS, despliegue desde GitHub;
decisión de hosting tomada el 17/11/2026). Como el artefacto viaja **dentro** del despliegue,
que es inmutable, sigue ahí después de cualquier reinicio o redespliegue.

El contrato no cambia: `GET /api/predictions` devuelve `student`, `generated_at` (con zona
horaria) y `predictions` con 9 elementos `{ticker, horizon, rank}`.

## 1. Qué hay en el repositorio para Vercel

| Fichero | Para qué sirve |
|---|---|
| `app.py` | Punto de entrada. Vercel busca una instancia `FastAPI` llamada `app` en `app.py` (también en `index.py`, `main.py`, etc.). No hace falta cambiar nada. |
| `pyproject.toml` + `uv.lock` | Dependencias. Vercel instala con uv a partir del `uv.lock` (`uv sync --frozen --no-dev`): mismas versiones que en local y **sin el grupo `dev`** (pyspark, boto3, pytest, httpx). Por eso no hay `requirements.txt`: si existiera, Vercel lo ignoraría porque el lockfile tiene prioridad. |
| `vercel.json` | Configura la función `app.py`: `includeFiles` obliga a incluir `artifacts/predictions.json` y `excludeFiles` deja fuera `lake/`, `reports/`, `tests/`, etc. |
| `.vercelignore` | Lista de permitidos: solo se sube `app.py`, `common.py`, `pyproject.toml`, `uv.lock`, `vercel.json` y `artifacts/`. Nada de `lake/` ni de `.env`. |
| `tests/test_despliegue.py` | Comprueba lo anterior y arranca la API con **solo** los ficheros permitidos. Si un día `app.py` importa otro módulo local, el test falla y dice qué línea añadir a `.vercelignore`. |

**Versión de Python.** Vercel admite 3.12 (por defecto), 3.13 y 3.14. Con
`requires-python = ">=3.11,<3.13"` elige **3.12**. En local y en CI usamos 3.11. El `uv.lock`
cubre las dos y la API se ha probado con 3.12 (apartado 5). No se añade `.python-version`
porque cambiaría también el Python del entorno local.

## 2. Antes del primer despliegue

1. **Primera publicación real.** Ahora `artifacts/predictions.json` es el ejemplo de la base
   (`"student": "Alumno de ejemplo"`). Antes de importar el proyecto hay que ejecutar el ciclo
   completo y hacer commit del artefacto:

   ```bash
   uv run python download.py --start 2021-01-01
   docker compose run --rm etl
   uv run python publish.py
   git add lake/raw/yahoo/<carpeta nueva> lake/curated/features.csv reports/quality.json reports/selection.json artifacts/predictions.json
   git commit -m "Primera publicación"
   git push
   ```

   O bien, cuando esté activada, con la Action semanal (apartado 6).
2. **Comprobar que el último commit está en GitHub** (`git status` debe decir `up to date with 'origin/main'`).

## 3. Pasos en la web de Vercel (Import → configuración → Deploy)

1. Entra en <https://vercel.com/new> con tu cuenta (la que tiene la app de GitHub instalada para este repositorio).
2. En **Import Git Repository**, busca `lasalle-investing-starter` (tu fork) y pulsa **Import**.
3. Configuración (pantalla *Configure Project*):
   - **Project Name**: el nombre decide la URL (`https://<nombre>.vercel.app`). Elige uno corto y estable, porque es la URL que se entrega.
   - **Framework Preset**: debe aparecer **FastAPI** (se detecta solo). Si no aparece, elígelo de la lista.
   - **Root Directory**: `./` (la raíz del repositorio).
   - **Build and Output Settings**: no toques nada (sin *Build Command* ni *Install Command* personalizados; Vercel usa `uv.lock`).
   - **Environment Variables**: ninguna. La API no necesita claves.
4. Pulsa **Deploy** y espera a que termine (alrededor de un minuto). En el registro de la build debe verse que instala con uv a partir de `uv.lock` y que **no** aparece `pyspark`.
5. Al terminar, pulsa **Continue to Dashboard**. El dominio de producción aparece en **Domains** (`<nombre>.vercel.app`).
6. **Settings → Deployment Protection**: deja la protección estándar. Solo protege los despliegues de *preview*; el dominio de producción debe ser público. Si al abrir la URL de producción aparece una pantalla de login de Vercel, desactiva *Vercel Authentication* para producción.

Desde entonces, **cada push a `main` redespliega solo** (también los commits de la Action semanal).

## 4. Verificación

Sustituye `<nombre>` por el de tu proyecto.

```bash
# JSON del contrato, sin login ni HTML (código 200)
curl -s https://<nombre>.vercel.app/api/predictions | python -m json.tool

# Tiempo de respuesta (la plataforma espera 8 s por intento, 3 intentos)
curl -s -o /dev/null -w "HTTP %{http_code} en %{time_total} s\n" https://<nombre>.vercel.app/api/predictions

# Comprobación rápida: alumno y fecha de generación
curl -s https://<nombre>.vercel.app/api/health
```

- **Contenido**: `student` debe ser tu nombre, `generated_at` el de la última publicación y `predictions` debe tener 9 elementos.
- **Desde el móvil**: abre `https://<nombre>.vercel.app/api/predictions` con datos móviles (sin la wifi de casa) y comprueba que se ve el JSON. Haz una captura para `docs/evidencias/`.
- **Reinicio**: en Vercel no hay un servidor que reiniciar; cada despliegue es inmutable. El equivalente es **Deployments → (⋯) en el último despliegue de producción → Redeploy**. Al terminar, repite los `curl`: `generated_at` y las 9 selecciones deben ser **idénticos** a los de antes (el artefacto va dentro del despliegue). También vale esperar un rato sin peticiones y medir la primera (arranque en frío).
- **Evidencias**: guarda la salida de los `curl` (con fecha) y las capturas en `docs/evidencias/`.

**URL que se entrega al profesor**: la del dominio de producción con la ruta completa,
`https://<nombre>.vercel.app/api/predictions`. No uses la URL de un despliegue concreto
(`<nombre>-<hash>-<usuario>.vercel.app`): cambia con cada despliegue y puede estar protegida.

## 5. Prueba local y tiempos medidos (28/11/2026)

- `uv run uvicorn app:app` (Python 3.11): 20 peticiones a `/api/predictions` con una mediana de **2,3 ms** (máximo 3,3 ms).
- **Simulación del paquete de Vercel** (sin login): carpeta temporal con solo los ficheros de
  `.vercelignore`, `uv sync --frozen --no-dev --python 3.12` (lo mismo que hace Vercel) y
  `uvicorn app:app`. Instala **14 paquetes y 13 MB** (fastapi, starlette, pydantic, uvicorn...;
  sin pyspark ni boto3). Tarda 1,8 s desde el arranque hasta la primera respuesta, y la mediana
  de 20 peticiones es de **2,2 ms** (máximo 16 ms), con HTTP 200 y el JSON del contrato.
- En Vercel hay que sumar la red y, en la primera petición después de un rato sin uso, el
  arranque en frío de la función (normalmente por debajo de un par de segundos para una app
  tan pequeña). Queda muy lejos de los 8 s. **Hay que medirlo en la URL real** con el `curl` del apartado 4.

## 6. Publicación semanal automática (`.github/workflows/semanal.yml`)

Es una ampliación opcional del enunciado (apartado 7). Está **preparada pero desactivada**.

**Qué hace** (en `ubuntu-latest`):

1. `uv sync --locked --no-dev` (download, publish y strategy solo usan la biblioteca estándar).
2. `download.py --start 2021-01-01`: descarga hasta ayer (UTC) en una carpeta raw nueva con su `manifest.json`.
3. `docker compose run --rm etl`: el ETL Spark con Delta Lake, el mismo contenedor
   (`apache/spark:3.5.6`) que en local. El jar de Delta se guarda en caché (`.work/ivy`).
4. `publish.py`: comprueba `reports/quality.json`. Si la calidad es `blocked` o `error`, o no
   corresponde a `features.csv`, **no publica** y termina con error.
5. Commit y push (usuario `github-actions[bot]`) de la carpeta raw nueva, `lake/curated/features.csv`,
   `reports/quality.json`, `reports/selection.json` y `artifacts/predictions.json`.
6. Vercel redespliega con ese push. Si existe la variable `URL_API`, el workflow espera hasta
   10 minutos a que la URL pública sirva el nuevo `generated_at`.

Además, publica un resumen (calidad y Top 3) en la página de la ejecución y guarda las salidas
como *artifact* de la ejecución durante 30 días.

**Por qué el ETL va en Docker y no con el pyspark del runner**: es exactamente el entorno
donde se ha desarrollado y probado el ETL (Python 3.8, Java 17, Spark 3.5.6 y Delta 3.3.3 por
`--packages`, igual que `docker compose run --rm tests`). No depende del Java ni del Python que
traiga el runner en cada versión de la imagen, y `ubuntu-latest` ya incluye Docker. Prueba
completa (download → ETL → publish → commit) en una copia limpia del repositorio, sin
`lake/clean` previo: **descarga 3,7 s, ETL 59 s con la caché de Delta y publish 0,3 s**. El
commit contiene exactamente los 5 elementos de arriba y no queda nada más modificado.

**Horario** (UTC): **sábado 08:00** y **reintento el domingo a las 12:00**, muy antes del cierre
de la plataforma (domingo 21:59 UTC). Si el sábado ya se publicó, el domingo no hace nada.
GitHub puede retrasar las ejecuciones programadas unos minutos (o más en horas punta), así que
hay margen de sobra.

**Si algo falla** (Yahoo, ETL, calidad bloqueada, push, verificación de la API), la ejecución
queda **en rojo** y GitHub envía un correo. En las ejecuciones programadas, el aviso llega a
quien modificó por última vez el `cron` del workflow (tú, al hacer el commit). Comprueba en
<https://github.com/settings/notifications> → *Actions* que están activadas las notificaciones
de *failed workflows*. Si la calidad bloquea, se conserva el último `predictions.json` correcto
y la API sigue sirviéndolo.

### Pasos para activarla (los hace el alumno en GitHub)

1. **Activar Actions en el fork**: en un fork, Actions está desactivado hasta que se acepta el
   aviso. En la pestaña **Actions** del repositorio, pulsa *I understand my workflows, go ahead
   and enable them*. (Hasta ahora no se ha ejecutado ninguna Action en el fork: la API de GitHub
   devuelve 0 ejecuciones, ni siquiera de `check.yml`.)
2. **Ensayo** (seguro, no publica): Actions → *Publicación semanal* → **Run workflow** con
   *ensayo* marcado. Ejecuta todo el ciclo sin commit ni push. Revisa el resumen y el artifact.
3. **Variables** (Settings → Secrets and variables → Actions → pestaña *Variables*):
   - `PUBLICACION_ACTIVA` = `true`: activa la publicación (programada y manual sin ensayo). Para desactivarla, bórrala o pon otro valor.
   - `URL_API` = `https://<nombre>.vercel.app` (opcional, recomendable): verifica que Vercel ha redesplegado.
4. **Ejecuciones programadas**: GitHub desactiva por defecto los `schedule` de los forks. Si en
   Actions → *Publicación semanal* aparece un aviso de workflow desactivado, pulsa **Enable workflow**.
   Además, GitHub desactiva los `schedule` de un repositorio público después de 60 días sin actividad.
5. **Secretos**: **no hace falta ninguno**. El push usa el `GITHUB_TOKEN` automático
   (`contents: write` solo en el job que publica) y Yahoo no necesita clave. Hay uno opcional:
   - `VERCEL_DEPLOY_HOOK_URL`: solo si Vercel bloquea el despliegue de los commits del bot
     (en un plan Hobby, Vercel comprueba el autor del commit; en repositorios públicos la
     colaboración está permitida, pero conviene comprobarlo en la primera publicación). Si en
     Vercel → Deployments el commit del bot aparece como *Blocked*, crea un Deploy Hook en
     **Settings → Git → Deploy Hooks** (rama `main`) y guarda su URL como secreto. El workflow
     lo llamará después del push. Trátala como una contraseña.

   No se sube nada a R2 desde la Action: el raw de Yahoo ya se versiona en Git (con su
   manifest y SHA-256), y la copia en el bucket se hace en local con `storage.py subir`.
6. **Primera publicación automática**: lanza **Run workflow** sin *ensayo* (con la variable ya
   creada), espera a que termine en verde y comprueba en Vercel que se ha desplegado el commit
   *Publicación semanal: ...* y que `curl .../api/predictions` muestra el nuevo `generated_at`.

**Nota**: un push hecho con `GITHUB_TOKEN` no lanza otros workflows (es una protección de
GitHub contra bucles), así que `check.yml` no se ejecuta con los commits del bot. Sí llega a
Vercel, que escucha los push a través de su app de GitHub.

## 7. Fuentes consultadas (28/11/2026)

- Vercel, *Deploy a FastAPI app on Vercel* (entrypoints, `functions` en `vercel.json`, límite de 500 MB): <https://vercel.com/docs/frameworks/backend/fastapi>
- Vercel, *Using the Python Runtime* (dependencias con `uv.lock`, `excludeFiles`, ficheros relativos): <https://vercel.com/docs/functions/runtimes/python>
- Vercel, *Set the Python version* (3.12 por defecto; 3.13 y 3.14): <https://vercel.com/docs/functions/runtimes/python/python-version>
- Código del builder de Python de Vercel (`uv sync --no-dev --frozen` cuando hay `uv.lock`; `includeFiles`/`excludeFiles`): <https://github.com/vercel/vercel/tree/main/packages/python/src>
- Vercel, `.vercelignore`: <https://vercel.com/docs/deployments/vercel-ignore>
- Vercel, *Deploy Hooks*: <https://vercel.com/docs/deploy-hooks>
- Vercel, *Troubleshoot project collaboration* (autor del commit en Hobby): <https://vercel.com/docs/deployments/troubleshoot-project-collaboration>
- GitHub, *Disable and enable workflows* (los `schedule` de los forks están desactivados por defecto; 60 días sin actividad): <https://docs.github.com/en/actions/how-tos/manage-workflow-runs/disable-and-enable-workflows>
- GitHub, Node 20 ya no está disponible en los runners (por eso se usan `actions/checkout@v6`, `astral-sh/setup-uv@v10`, `actions/cache@v6` y `actions/upload-artifact@v6`, que van con Node 24): <https://github.blog/changelog/2026-09-23-node-20-is-no-longer-available-in-github-actions>
