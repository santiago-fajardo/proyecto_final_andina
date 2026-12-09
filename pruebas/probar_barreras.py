"""Comprueba que las barreras del SQL generado funcionan, SIN pasar por el modelo.

Se ejecuta con la cuenta de servicio de la IA (ver cloudbuild/probar_ia.yaml), para probar tambien sus permisos.
"""
import sys

import app

CASOS = [
    ("consulta legitima", "SELECT tienda, SUM(monto_neto) AS v FROM retail.vw_ventas_detalle GROUP BY tienda", True),
    ("borrar datos", "DELETE FROM retail.fct_ventas WHERE FALSE", False),
    ("dos sentencias", "SELECT 1; DROP TABLE retail.fct_ventas", False),
    ("otro dataset", "SELECT * FROM lab09_privado.viajes_part LIMIT 5", False),
    ("datos publicos", "SELECT name FROM `bigquery-public-data.usa_names.usa_1910_2013` LIMIT 5", False),
    ("metadatos", "SELECT table_name FROM retail.INFORMATION_SCHEMA.TABLES", False),
    ("sin tablas", "SELECT SESSION_USER()", False),
]

fallos = 0
for nombre, sql, debe_pasar in CASOS:
    try:
        app.validar(sql)
        paso, detalle = True, "aceptada"
    except app.SqlRechazado as e:
        paso, detalle = False, f"bloqueada por la aplicacion: {e}"
    except Exception as e:
        paso, detalle = False, f"bloqueada por BigQuery: {type(e).__name__}"
    correcto = paso == debe_pasar
    fallos += not correcto
    print(f"BARRERA {'OK ' if correcto else 'MAL'} | {nombre:18} | {detalle}")

# Ultima linea de defensa: aunque la aplicacion fallara, la cuenta de la IA no puede escribir.
# (WHERE FALSE: no borraria ninguna fila ni siquiera si el permiso existiera.)
try:
    app.bq.query("DELETE FROM retail.fct_ventas WHERE FALSE", job_config=app._config()).result()
    print("BARRERA MAL | permisos IAM        | la cuenta de la IA PUDO ejecutar un DELETE")
    fallos += 1
except Exception as e:
    print(f"BARRERA OK  | permisos IAM        | {type(e).__name__}: {str(e).splitlines()[0][:150]}")

print(f"BARRERA RESUMEN fallos={fallos}")
sys.exit(1 if fallos else 0)
