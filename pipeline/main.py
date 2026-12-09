"""Pipeline batch: Cloud Storage -> limpieza -> BigQuery."""
import argparse
import json
import logging
import os

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions

import limpieza

ESQUEMAS = {
    "fct_ventas": "fecha:DATE,fecha_hora:TIMESTAMP,documento_id:STRING,canal:STRING,"
                  "tienda_id:STRING,producto_id:STRING,unidades:INTEGER,"
                  "precio_unitario:INTEGER,monto:INTEGER,medio_pago:STRING,"
                  "cliente_id:STRING,estado:STRING,calidad:STRING",
    "fct_ordenes": "fecha:DATE,fecha_hora:TIMESTAMP,orden_id:STRING,canal:STRING,"
                   "tienda_id:STRING,cliente_id:STRING,segmento:STRING,medio_pago:STRING,"
                   "estado:STRING,lineas:INTEGER,subtotal:INTEGER,domicilio:INTEGER,total:INTEGER,"
                   "calidad:STRING",
    "fct_inventario": "evento_id:STRING,evento:STRING,fecha:DATE,tienda_id:STRING,"
                      "producto_id:STRING,cantidad:INTEGER,stock:INTEGER,vendido_7d:INTEGER,"
                      "punto_reorden:INTEGER,zona:STRING,proveedor_id:STRING",
}


class Limpiar(beam.DoFn):
    def __init__(self, fuente, funcion):
        self.fuente = fuente
        self.funcion = funcion

    def process(self, linea):
        resultado, motivo = self.funcion(linea.rstrip("\r"))
        if resultado is None:
            yield beam.pvalue.TaggedOutput(
                "rechazos", {"fuente": self.fuente, "motivo": motivo, "registro": linea[:300]})
        elif self.fuente == "ordenes":
            filas, orden = resultado
            yield from filas
            yield beam.pvalue.TaggedOutput("ordenes", orden)
        else:
            yield resultado


def clave_fila(f):
    """Duplicado = misma fila (ticket, producto, unidades y monto), no solo el mismo ticket:
    un ticket con varios productos no debe perder lineas."""
    return "|".join(str(f[c]) for c in ("documento_id", "producto_id", "unidades", "monto"))


class QuitarDuplicados(beam.DoFn):
    def process(self, grupo):
        _, filas = grupo
        filas = list(filas)
        yield filas[0]
        for f in filas[1:]:
            yield beam.pvalue.TaggedOutput(
                "rechazos", {"fuente": "ventas", "motivo": "duplicado", "registro": f["documento_id"]})


def anotar(conteo):
    (fuente, motivo), cantidad = conteo
    logging.info("RESUMEN_DESCARTES fuente=%s motivo=%s cantidad=%d", fuente, motivo, cantidad)


def anotar_calidad(conteo):
    calidad, cantidad = conteo
    logging.info("RESUMEN_CALIDAD calidad=%s cantidad=%d", calidad, cantidad)


def guardar(datos, tabla, args):
    if args.local:
        return (datos
                | f"Json_{tabla}" >> beam.Map(json.dumps)
                | f"Archivo_{tabla}" >> beam.io.WriteToText(
                    f"{args.entrada}/salida/{tabla}", file_name_suffix=".jsonl"))
    particion = {"timePartitioning": {"type": "DAY", "field": "fecha"},
                 "clustering": {"fields": ["tienda_id"] if tabla == "fct_ordenes"
                                else ["tienda_id", "producto_id"]}}
    return datos | f"BigQuery_{tabla}" >> beam.io.WriteToBigQuery(
        f"{args.proyecto}:retail.{tabla}",
        schema=ESQUEMAS[tabla],
        method=beam.io.WriteToBigQuery.Method.FILE_LOADS,
        write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
        additional_bq_parameters=particion)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--entrada", required=True)
    parser.add_argument("--proyecto", default=os.environ.get("PROJECT_ID", ""))
    parser.add_argument("--local", action="store_true")
    args, opciones_beam = parser.parse_known_args()

    opciones = PipelineOptions(opciones_beam)
    opciones.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=opciones) as p:
        def leer(nombre, patron, funcion, saltar=0):
            return (p
                    | f"Leer_{nombre}" >> beam.io.ReadFromText(
                        f"{args.entrada}/{nombre}/*/{patron}", skip_header_lines=saltar)
                    | f"Limpiar_{nombre}" >> beam.ParDo(Limpiar(nombre, funcion)).with_outputs(
                        "rechazos", "ordenes", main="filas"))

        ventas = leer("ventas", "*.csv", limpieza.limpiar_venta, saltar=1)
        ordenes = leer("ordenes", "*.json", limpieza.limpiar_orden)
        inventario = leer("inventario", "*.json", limpieza.limpiar_inventario)

        unicas = (ventas.filas
                  | "PorFila" >> beam.Map(lambda f: (clave_fila(f), f))
                  | "Agrupar" >> beam.GroupByKey()
                  | "SinDuplicados" >> beam.ParDo(QuitarDuplicados()).with_outputs(
                      "rechazos", main="filas"))

        todas = (unicas.filas, ordenes.filas) | "UnirCanales" >> beam.Flatten()
        guardar(todas, "fct_ventas", args)
        guardar(ordenes.ordenes, "fct_ordenes", args)
        guardar(inventario.filas, "fct_inventario", args)
        (todas
         | "Calidad" >> beam.Map(lambda f: f.get("calidad", "ok"))
         | "ContarCalidad" >> beam.combiners.Count.PerElement()
         | "RegistrarCalidad" >> beam.Map(anotar_calidad))

        rechazos = ((ventas.rechazos, unicas.rechazos, ordenes.rechazos, inventario.rechazos)
                    | "UnirRechazos" >> beam.Flatten())
        (rechazos
         | "JsonRechazos" >> beam.Map(json.dumps)
         | "GuardarRechazos" >> beam.io.WriteToText(
             f"{args.entrada}/rechazados/rechazos", file_name_suffix=".jsonl"))
        (rechazos
         | "Motivo" >> beam.Map(lambda r: (r["fuente"], r["motivo"]))
         | "Contar" >> beam.combiners.Count.PerElement()
         | "Registrar" >> beam.Map(anotar))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    main()
