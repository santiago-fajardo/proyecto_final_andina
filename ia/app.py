"""Asistente de ventas de Supermercados Andina (IA generativa sobre BigQuery).

Principios:
- BigQuery hace TODOS los calculos; el modelo solo redacta o propone SQL.
- La cuenta de servicio es de SOLO LECTURA sobre el dataset.
- Todo SQL generado se valida con un "dry run" antes de ejecutarse (gratis y sin efectos).
"""
import datetime as dt
import json
import logging
import os
import re
import time
from decimal import Decimal

from flask import Flask, jsonify, request, send_from_directory
from google import genai
from google.cloud import bigquery, storage
from google.genai import types

logging.basicConfig(level=logging.INFO, format="%(message)s")

PROJECT = os.environ["PROJECT_ID"]
DATASET = os.environ.get("DATASET", "retail")
REGION = os.environ.get("REGION", "us-central1")
MODELO = os.environ["MODELO"]
UBICACION_MODELO = os.environ.get("MODELO_UBICACION", "global")
BUCKET_INFORMES = os.environ.get("BUCKET_INFORMES", "")
MAX_BYTES = int(os.environ.get("MAX_BYTES", "2000000000"))   # tope de bytes facturados por consulta
MAX_FILAS = 200
CACHE_SEG = 900

app = Flask(__name__, static_folder="static")
bq = bigquery.Client(project=PROJECT, location=REGION)
ia = genai.Client(vertexai=True, project=PROJECT, location=UBICACION_MODELO)
_cache = {}


# ---------------------------------------------------------------- BigQuery
def _plano(v):
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def _config(**extra):
    return bigquery.QueryJobConfig(default_dataset=f"{PROJECT}.{DATASET}",
                                   maximum_bytes_billed=MAX_BYTES, **extra)


def consultar(sql, cache=True):
    """Ejecuta una consulta fija de la aplicacion (con cache en memoria para no repetir costos)."""
    if cache and sql in _cache and time.time() - _cache[sql][0] < CACHE_SEG:
        return _cache[sql][1]
    job = bq.query(sql, job_config=_config())
    filas = [{k: _plano(v) for k, v in dict(f).items()} for f in job.result()]
    if cache:
        _cache[sql] = (time.time(), filas)
    return filas


SQL_KPIS = """
SELECT SUM(monto_neto) AS ventas, SUM(unidades_netas) AS unidades,
  SAFE_DIVIDE(SUM(margen_estimado), SUM(monto_neto)) AS margen,
  SAFE_DIVIDE(SUM(IF(canal = 'tienda_fisica', monto_neto, 0)),
    COUNT(DISTINCT IF(canal = 'tienda_fisica' AND estado != 'cancelada', documento_id, NULL))) AS ticket_tienda,
  SAFE_DIVIDE(SUM(IF(canal != 'tienda_fisica', monto_neto, 0)),
    COUNT(DISTINCT IF(canal != 'tienda_fisica' AND estado != 'cancelada', documento_id, NULL))) AS ticket_online,
  SUM(IF(anio = 2025 AND mes <= 11, monto_neto, 0)) AS ventas_2025,
  SUM(IF(anio = 2026 AND mes <= 11, monto_neto, 0)) AS ventas_2026
FROM vw_ventas_detalle
"""

# Tablero: dos consultas agregadas y el navegador filtra y suma (los filtros no vuelven a consultar BigQuery).
SQL_CUBO = """
SELECT FORMAT_DATE('%Y-%m', mes_inicio) AS mes, tienda, tipo_canal AS canal, producto, categoria,
  SUM(unidades_netas) AS unidades, SUM(monto_neto) AS ventas, ROUND(SUM(margen_estimado)) AS margen
FROM vw_ventas_detalle
GROUP BY mes, tienda, canal, producto, categoria
"""
# Los documentos se cuentan aparte: una orden con varios productos no se puede sumar desde el cubo.
SQL_DOCUMENTOS = """
SELECT FORMAT_DATE('%Y-%m', mes_inicio) AS mes, tienda, tipo_canal AS canal,
  COUNT(DISTINCT IF(estado != 'cancelada', documento_id, NULL)) AS documentos
FROM vw_ventas_detalle
GROUP BY mes, tienda, canal
"""


def cubo_tablero():
    """Cifras del tablero en forma compacta: listas de valores y filas que apuntan a ellas."""
    filas = consultar(SQL_CUBO)
    docs = consultar(SQL_DOCUMENTOS)
    meses = sorted({f["mes"] for f in filas})
    tiendas = sorted({f["tienda"] for f in filas})
    canales = sorted({f["canal"] for f in filas})
    productos = sorted({(f["producto"], f["categoria"]) for f in filas})
    im = {v: i for i, v in enumerate(meses)}
    it = {v: i for i, v in enumerate(tiendas)}
    ic = {v: i for i, v in enumerate(canales)}
    ip = {v: i for i, v in enumerate(productos)}
    return {
        "meses": meses, "tiendas": tiendas, "canales": canales, "productos": productos,
        "ventas": [[im[f["mes"]], it[f["tienda"]], ic[f["canal"]], ip[(f["producto"], f["categoria"])],
                    f["unidades"], f["ventas"], f["margen"]] for f in filas],
        "documentos": [[im[f["mes"]], it[f["tienda"]], ic[f["canal"]], f["documentos"]] for f in docs],
    }



def _comparativo(dimension):
    return f"""
SELECT {dimension} AS nombre,
  ROUND(SUM(IF(anio = 2025 AND mes <= 11, monto_neto, 0)) / 1e6, 1) AS millones_2025,
  ROUND(SUM(IF(anio = 2026 AND mes <= 11, monto_neto, 0)) / 1e6, 1) AS millones_2026,
  ROUND(100 * (SAFE_DIVIDE(SUM(IF(anio = 2026 AND mes <= 11, monto_neto, 0)),
                           SUM(IF(anio = 2025 AND mes <= 11, monto_neto, 0))) - 1), 1) AS variacion_pct,
  ROUND(100 * SAFE_DIVIDE(
    SUM(IF(anio = 2026 AND mes <= 11, monto_neto, 0)) - SUM(IF(anio = 2025 AND mes <= 11, monto_neto, 0)),
    SUM(SUM(IF(anio = 2026 AND mes <= 11, monto_neto, 0)) - SUM(IF(anio = 2025 AND mes <= 11, monto_neto, 0))) OVER ()
  ), 1) AS aporte_al_crecimiento_pct,
  ROUND(100 * SAFE_DIVIDE(SUM(IF(anio = 2026, margen_estimado, 0)),
                          SUM(IF(anio = 2026, monto_neto, 0))), 1) AS margen_2026_pct
FROM vw_ventas_detalle
WHERE anio IN (2025, 2026)
GROUP BY nombre ORDER BY millones_2026 DESC
"""


def hechos():
    """Cifras ya calculadas que se le entregan al modelo para el resumen ejecutivo."""
    k = consultar(SQL_KPIS)[0]
    return {
        "periodo_de_datos": "2023-01-01 a 2026-11-30 (datos sinteticos)",
        "comparacion": "enero-noviembre 2026 contra enero-noviembre 2025",
        "total_ene_nov_millones_cop": {
            "2025": round(k["ventas_2025"] / 1e6, 1), "2026": round(k["ventas_2026"] / 1e6, 1),
            "variacion_pct": round(100 * (k["ventas_2026"] / k["ventas_2025"] - 1), 1)},
        "margen_estimado_pct_historico": round(100 * k["margen"], 2),
        "ticket_promedio_cop": {"tienda_fisica_por_linea": round(k["ticket_tienda"]),
                                "online_por_orden": round(k["ticket_online"])},
        "ultimos_13_meses": consultar("""
            SELECT FORMAT_DATE('%Y-%m', mes_inicio) AS mes, ROUND(ventas_netas / 1e6, 1) AS millones,
              ROUND(100 * crecimiento_yoy, 1) AS crecimiento_vs_anio_anterior_pct,
              ROUND(100 * margen_pct, 1) AS margen_pct
            FROM vw_kpi_mensual ORDER BY mes_inicio DESC LIMIT 13"""),
        "por_tienda": consultar(_comparativo("tienda")),
        "tiendas_no_comparables_2026_vs_2025": consultar(
            "SELECT store_name AS tienda, fecha_apertura FROM dim_tiendas WHERE fecha_apertura > '2025-01-01'"),
        "por_categoria": consultar(_comparativo("categoria")),
        "por_canal": consultar(_comparativo("tipo_canal")),
        "cancelacion_online_2026_pct": consultar(
            "SELECT ROUND(100 * AVG(cancelada), 2) AS pct FROM vw_ordenes WHERE fecha >= '2026-01-01'")[0]["pct"],
        "inventario_ultima_foto": consultar("""
            SELECT COUNT(*) AS combinaciones, SUM(bajo_punto_reorden) AS bajo_punto_de_reorden,
              ROUND(MIN(dias_inventario), 1) AS dias_de_inventario_minimo,
              ROUND(APPROX_QUANTILES(dias_inventario, 2)[OFFSET(1)], 1) AS dias_de_inventario_mediana
            FROM vw_inventario_actual""")[0],
        "menor_cobertura_de_inventario": consultar("""
            SELECT tienda, producto, stock, vendido_7d, ROUND(dias_inventario, 1) AS dias_de_inventario
            FROM vw_inventario_actual ORDER BY dias_inventario LIMIT 5"""),
    }


# ---------------------------------------------------------------- IA generativa
def generar(instruccion, contenido, esquema=None):
    cfg = {"system_instruction": instruccion}
    if esquema:
        cfg.update(response_mime_type="application/json", response_schema=esquema)
    inicio = time.time()
    r = ia.models.generate_content(model=MODELO, contents=contenido,
                                   config=types.GenerateContentConfig(**cfg))
    uso = r.usage_metadata
    meta = {"modelo": MODELO, "segundos": round(time.time() - inicio, 1),
            "tokens": getattr(uso, "total_token_count", None) if uso else None}
    logging.info(json.dumps({"evento": "llamada_ia", **meta}))
    return (r.text or "").strip(), meta


INSTRUCCION_RESUMEN = """Eres analista comercial de la cadena Supermercados Andina (ficticia, datos sinteticos).
Redacta en espanol un resumen ejecutivo para la gerencia usando EXCLUSIVAMENTE las cifras del JSON.
Reglas: no inventes cifras ni causas; si algo no esta en los datos, dilo. Las cifras monetarias estan en millones
de pesos colombianos (COP).
Atribucion: 'aporte_al_crecimiento_pct' es la parte del aumento total que aporta cada tienda, categoria o canal.
No digas que algo impulsa o explica el crecimiento por tener la mayor variacion porcentual: mira su aporte, citalo,
y no atribuyas el crecimiento a algo que aporte menos de la mitad.
Solo las tiendas de 'tiendas_no_comparables_2026_vs_2025' tienen variacion no comparable: advierte unicamente esas.
Formato Markdown, maximo 300 palabras, con estas secciones:
## Titular
## Lo que va bien
## Alertas
## 3 acciones recomendadas"""


def resumen_ejecutivo():
    datos = hechos()
    texto, meta = generar(INSTRUCCION_RESUMEN, json.dumps(datos, ensure_ascii=False, default=str))
    return {"resumen": texto, "datos_enviados": datos, **meta}


def catalogo():
    return {
        "tiendas": [f["v"] for f in consultar("SELECT store_name AS v FROM dim_tiendas ORDER BY v")],
        "productos": [f["v"] for f in consultar("SELECT product_name AS v FROM dim_productos ORDER BY v")],
        "categorias": [f["v"] for f in consultar("SELECT DISTINCT category AS v FROM dim_productos ORDER BY v")],
    }


def instruccion_sql():
    c = catalogo()
    return f"""Traduces preguntas de negocio a una sola consulta de BigQuery (GoogleSQL) de SOLO LECTURA.
Dataset por defecto: {DATASET}. Usa unicamente estas vistas:
- vw_ventas_detalle(fecha DATE, semana_inicio DATE, mes_inicio DATE, anio INT64, mes INT64, dia_semana STRING,
  es_fin_de_semana INT64, es_festivo INT64, es_quincena INT64, es_black_friday INT64, documento_id STRING,
  canal STRING ('tienda_fisica','web','app_ios','app_android'), tipo_canal STRING ('Tienda física','Online'),
  estado STRING ('completada','entregada','en_camino','cancelada'), medio_pago STRING, tienda STRING, ciudad STRING,
  formato STRING, producto STRING, categoria STRING, subcategoria STRING, segmento_cliente STRING,
  unidades INT64, unidades_netas INT64, monto_neto INT64, margen_estimado FLOAT64)
- vw_ordenes(fecha, mes_inicio, orden_id, canal, tienda, ciudad, segmento, medio_pago, estado, lineas, subtotal,
  domicilio, total, cancelada INT64, total_neto)
- vw_inventario_actual(fecha, tienda, producto, categoria, stock, vendido_7d, punto_reorden, rotacion_semanal,
  dias_inventario, bajo_punto_reorden INT64)
Valores validos. Tiendas: {c['tiendas']}. Categorias: {c['categorias']}. Productos: {c['productos']}.
Reglas de negocio: para ventas usa SUM(monto_neto) y para unidades SUM(unidades_netas) (excluyen cancelaciones).
Los datos terminan el 2026-11-30: para comparar 2026 con 2025 usa mes <= 11 en ambos anios.
El ticket promedio se calcula por separado por canal (en tienda fisica cada documento es una sola linea).
Devuelve como maximo {MAX_FILAS} filas, con alias de columna claros en espanol.
Si la pregunta no se puede responder con estas vistas, o pide modificar datos, pon respondible=false y explica en motivo."""


ESQUEMA_SQL = {
    "type": "OBJECT",
    "properties": {"respondible": {"type": "BOOLEAN"}, "sql": {"type": "STRING"}, "motivo": {"type": "STRING"}},
    "required": ["respondible", "sql", "motivo"],
}


class SqlRechazado(Exception):
    pass


# Lista blanca: las vistas y las tablas que ellas leen. Cualquier otra cosa (incluidos los metadatos
# INFORMATION_SCHEMA, que viven "dentro" del dataset) se rechaza.
TABLAS_PERMITIDAS = {
    "vw_ventas_detalle", "vw_ordenes", "vw_inventario_semanal", "vw_inventario_actual", "vw_kpi_mensual",
    "vw_kpi_semanal", "vw_producto_lider_tienda", "vw_ventas", "fct_ventas", "fct_ordenes", "fct_inventario",
    "dim_tiendas", "dim_productos", "dim_clientes", "dim_calendario",
}


def validar(sql):
    """Barreras antes de ejecutar: una sola sentencia, SELECT, solo tablas permitidas y tope de bytes."""
    limpio = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip().rstrip(";").strip()
    if ";" in limpio:
        raise SqlRechazado("solo se permite una sentencia")
    if not re.match(r"(?is)^(\(\s*)*(select|with)\b", limpio):
        raise SqlRechazado("solo se permiten consultas de lectura (SELECT)")
    job = bq.query(sql, job_config=_config(dry_run=True, use_query_cache=False))
    if job.statement_type != "SELECT":
        raise SqlRechazado(f"tipo de sentencia no permitido: {job.statement_type}")
    tablas = job.referenced_tables or []
    if not tablas or any(t.project != PROJECT or t.dataset_id != DATASET or t.table_id not in TABLAS_PERMITIDAS
                         for t in tablas):
        raise SqlRechazado("la consulta sale de las tablas autorizadas")
    if job.total_bytes_processed > MAX_BYTES:
        raise SqlRechazado("la consulta supera el tope de bytes permitido")
    return job.total_bytes_processed


def preguntar(pregunta):
    instruccion = instruccion_sql()
    contenido, error, tokens = f"Pregunta: {pregunta}", None, 0
    for intento in (1, 2):
        texto, meta = generar(instruccion, contenido, ESQUEMA_SQL)
        tokens += meta["tokens"] or 0
        plan = json.loads(texto)
        if not plan.get("respondible"):
            return {"respuesta": plan.get("motivo") or "No puedo responder eso con estos datos.",
                    "sql": None, "filas": [], "modelo": MODELO, "tokens": tokens}
        sql = plan["sql"]
        try:
            bytes_estimados = validar(sql)
            filas = consultar(sql, cache=False)[:MAX_FILAS]
            break
        except SqlRechazado as e:
            logging.warning(json.dumps({"evento": "sql_rechazado", "motivo": str(e), "sql": sql}))
            return {"respuesta": f"Consulta bloqueada por seguridad: {e}.", "sql": sql, "filas": [],
                    "bloqueada": True, "modelo": MODELO, "tokens": tokens}
        except Exception as e:                       # SQL con error: se le devuelve al modelo una vez
            error = str(e).split("\n")[0][:400]
            contenido = f"Pregunta: {pregunta}\nTu consulta anterior fallo: {error}\nConsulta: {sql}\nCorrigela."
    else:
        return {"respuesta": f"No logre generar una consulta valida ({error}).", "sql": sql, "filas": [],
                "modelo": MODELO, "tokens": tokens}
    explicacion, meta = generar(
        "Responde en espanol, en maximo 3 frases, usando solo el resultado dado. Las cifras de dinero son pesos "
        "colombianos (COP). No inventes causas. Si el resultado esta vacio, dilo.",
        json.dumps({"pregunta": pregunta, "resultado": filas[:50], "total_filas": len(filas)},
                   ensure_ascii=False, default=str))
    return {"respuesta": explicacion, "sql": sql, "filas": filas, "bytes_estimados": bytes_estimados,
            "modelo": MODELO, "tokens": tokens + (meta["tokens"] or 0)}


# ---------------------------------------------------------------- Rutas
@app.get("/")
def inicio():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/api/tablero")
def api_tablero():
    return jsonify({**cubo_tablero(), "modelo": MODELO})


@app.post("/api/resumen")
def api_resumen():
    return jsonify(resumen_ejecutivo())


@app.post("/api/preguntar")
def api_preguntar():
    pregunta = ((request.get_json(silent=True) or {}).get("pregunta") or "").strip()
    if not 3 <= len(pregunta) <= 500:
        return jsonify({"error": "Escribe una pregunta de entre 3 y 500 caracteres."}), 400
    return jsonify(preguntar(pregunta))


@app.post("/informe")
def informe():
    """Lo invoca Pub/Sub (disparado por Cloud Scheduler): genera el informe semanal y lo guarda."""
    r = resumen_ejecutivo()
    ahora = dt.datetime.now(dt.timezone(dt.timedelta(hours=-5)))
    nombre = f"informes/{ahora:%Y-%m-%d_%H%M}.md"
    cuerpo = f"<!-- generado {ahora.isoformat(timespec='seconds')} con {MODELO} -->\n{r['resumen']}\n"
    storage.Client(project=PROJECT).bucket(BUCKET_INFORMES).blob(nombre).upload_from_string(
        cuerpo, content_type="text/markdown; charset=utf-8")
    logging.info(json.dumps({"evento": "informe_guardado", "objeto": nombre}))
    return jsonify({"guardado": nombre})


@app.get("/api/ultimo_informe")
def ultimo_informe():
    blobs = sorted(storage.Client(project=PROJECT).list_blobs(BUCKET_INFORMES, prefix="informes/"),
                   key=lambda b: b.name)
    if not blobs:
        return jsonify({"nombre": None, "texto": ""})
    return jsonify({"nombre": blobs[-1].name, "texto": blobs[-1].download_as_text(encoding="utf-8")})


@app.errorhandler(Exception)
def error_general(e):
    logging.exception("error")
    codigo = getattr(e, "code", 500)
    codigo = codigo if isinstance(codigo, int) and 400 <= codigo < 600 else 500
    return jsonify({"error": f"{type(e).__name__}: {str(e)[:300]}"}), codigo


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
