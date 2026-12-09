"""Reglas de limpieza v2 (Python puro, sin Beam).

Descarta lo irrecuperable e IMPUTA lo que se puede reconstruir con certeza.
Cada fila valida lleva la columna `calidad`: "ok" o los avisos separados por "+"
(tienda_imputada, fecha_imputada, unidades_imputadas, monto_imputado,
fecha_difiere_id, precio_fuera_de_rango).
"""
import csv
import json
import re
import datetime as dt

TIENDAS = {f"S{i:03d}" for i in range(1, 11)}
PRODUCTOS = {f"P{i:03d}" for i in range(1, 25)}
PAGOS = {"efectivo": "efectivo", "nequi": "nequi", "daviplata": "daviplata",
         "pse": "pse", "contra_entrega": "contra_entrega",
         "tc": "tarjeta_credito", "tarjeta_credito": "tarjeta_credito",
         "tarjeta_crédito": "tarjeta_credito",
         "td": "tarjeta_debito", "tarjeta_debito": "tarjeta_debito",
         "tarjeta_débito": "tarjeta_debito"}

# Precio base del catalogo (dim_productos, ene-2026) para la regla de rango de precio.
PRECIO_BASE = {
    "P001": 4200, "P002": 12500, "P003": 4300, "P004": 3600, "P005": 17900,
    "P006": 8900, "P007": 19500, "P008": 4600, "P009": 13900, "P010": 12900,
    "P011": 14500, "P012": 3200, "P013": 5200, "P014": 3400, "P015": 3900,
    "P016": 6900, "P017": 9200, "P018": 2300, "P019": 24900, "P020": 26900,
    "P021": 10500, "P022": 1399000, "P023": 79900, "P024": 34900,
}
# Precio valido: 60 % a 125 % del precio base (en el perfil se observo 71 % a 106 %).
BANDA_PRECIO = (0.60, 1.25)

# Identificador de documento: T20250215-S001-0000001 (ticket) / W20251226-S001-0000001 (orden)
ID_DOCUMENTO = re.compile(r"^[A-Z](\d{8})-(S\d{3})-\d+$")


def medio_pago(texto):
    clave = str(texto or "").strip().lower().replace(" ", "_")
    return PAGOS.get(clave, "otro")


def leer_fecha(texto):
    t = str(texto or "").strip()
    try:
        if "/" in t:
            d = dt.datetime.strptime(t, "%d/%m/%Y %H:%M")
        else:
            d = dt.datetime.fromisoformat(t)
    except ValueError:
        return None
    return d if 2020 <= d.year <= 2030 else None


def datos_de_id(texto):
    """Extrae (fecha, tienda) del identificador del documento; (None, None) si no coincide."""
    m = ID_DOCUMENTO.match(str(texto or "").strip())
    if not m:
        return None, None
    f = m.group(1)
    try:
        fecha = dt.date(int(f[:4]), int(f[4:6]), int(f[6:8]))
    except ValueError:
        return None, None
    return fecha, m.group(2)


def precio_en_banda(producto, precio):
    base = PRECIO_BASE[producto]
    return BANDA_PRECIO[0] * base <= precio <= BANDA_PRECIO[1] * base


def etiqueta(avisos):
    return "+".join(sorted(set(avisos))) or "ok"


def limpiar_venta(linea):
    """Devuelve (fila, None) si es valida o (None, motivo) si se descarta."""
    c = next(csv.reader([linea]))
    if len(c) != 13:
        return None, "columnas_incorrectas"
    ticket, tienda, _, _, fecha, producto, _, _, unid, precio, total, pago, _ = c
    ticket = ticket.strip()
    fecha_id, tienda_id = datos_de_id(ticket)
    avisos = []

    tienda = tienda.strip().upper()
    if not tienda and tienda_id:                      # imputacion: tienda desde el ticket
        tienda = tienda_id
        avisos.append("tienda_imputada")
    producto = producto.strip().upper()
    if tienda not in TIENDAS:
        return None, "tienda_invalida"
    if producto not in PRODUCTOS:
        return None, "producto_inexistente"

    try:
        precio = float(precio)
    except ValueError:
        return None, "monto_no_numerico"
    try:
        total = float(total)
    except ValueError:
        total = None

    if unid.strip() == "":                            # imputacion: unidades = total / precio
        if total is None or precio <= 0:
            return None, "unidades_invalidas"
        q = total / precio
        if q != round(q) or q < 1:
            return None, "unidades_invalidas"
        unid = int(round(q))
        avisos.append("unidades_imputadas")
    else:
        try:
            unid = int(unid)
        except ValueError:
            return None, "unidades_invalidas"
    if unid <= 0:
        return None, "unidades_no_positivas"

    if total is None:                                 # imputacion: monto = unidades * precio
        total = unid * precio
        avisos.append("monto_imputado")
    if not abs(total - unid * precio) <= 0.5:
        return None, "monto_inconsistente"

    d = leer_fecha(fecha)
    if d is None:                                     # imputacion: fecha desde el ticket (sin hora)
        if fecha_id is None:
            return None, "fecha_invalida"
        d = dt.datetime(fecha_id.year, fecha_id.month, fecha_id.day)
        avisos.append("fecha_imputada")
    elif fecha_id is not None and d.date() != fecha_id:
        avisos.append("fecha_difiere_id")

    if not precio_en_banda(producto, precio):
        avisos.append("precio_fuera_de_rango")

    return {
        "fecha": d.date().isoformat(),
        "fecha_hora": d.isoformat() + ("" if d.tzinfo else "-05:00"),
        "documento_id": ticket, "canal": "tienda_fisica",
        "tienda_id": tienda, "producto_id": producto, "unidades": unid,
        "precio_unitario": round(precio), "monto": round(total),
        "medio_pago": medio_pago(pago), "cliente_id": None,
        "estado": "completada", "calidad": etiqueta(avisos),
    }, None


def limpiar_orden(linea):
    """Devuelve ((filas_venta, orden), None) o (None, motivo)."""
    try:
        o = json.loads(linea)
    except ValueError:
        return None, "json_ilegible"
    fecha_id, tienda_id = datos_de_id(o.get("order_id"))
    avisos = []

    tienda = str((o.get("fulfillment_store") or {}).get("store_id") or "").strip().upper()
    if not tienda and tienda_id:                      # imputacion: tienda desde el order_id
        tienda = tienda_id
        avisos.append("tienda_imputada")
    if tienda not in TIENDAS:
        return None, "tienda_invalida"
    items = o.get("items")
    if not items:
        return None, "sin_items"

    d = leer_fecha(o.get("order_datetime"))
    if d is None:                                     # imputacion: fecha desde el order_id
        if fecha_id is None:
            return None, "fecha_invalida"
        d = dt.datetime(fecha_id.year, fecha_id.month, fecha_id.day)
        avisos.append("fecha_imputada")
    elif fecha_id is not None and d.date() != fecha_id:
        avisos.append("fecha_difiere_id")

    cliente = o.get("customer") or {}
    comun = {
        "fecha": d.date().isoformat(),
        "fecha_hora": d.isoformat() + ("" if d.tzinfo else "-05:00"),
        "canal": str(o.get("channel", "")).strip().lower(),
        "tienda_id": tienda, "cliente_id": cliente.get("customer_id"),
        "medio_pago": medio_pago((o.get("payment") or {}).get("method")),
        "estado": str(o.get("order_status", "")).strip().lower(),
    }
    orden_id = str(o.get("order_id", "")).strip()
    filas = []
    for item in items:
        producto = str(item.get("product_id", "")).strip().upper()
        if producto not in PRODUCTOS:
            return None, "producto_inexistente"
        try:
            unid = int(item.get("quantity"))
            precio = float(item.get("unit_price"))
        except (TypeError, ValueError):
            return None, "item_no_numerico"
        if unid <= 0:
            return None, "cantidad_no_positiva"
        if not precio_en_banda(producto, precio):
            avisos.append("precio_fuera_de_rango")
        filas.append({**comun, "documento_id": orden_id,
                      "producto_id": producto, "unidades": unid,
                      "precio_unitario": round(precio),
                      "monto": round(unid * precio)})
    calidad = etiqueta(avisos)
    for f in filas:
        f["calidad"] = calidad
    subtotal = sum(f["monto"] for f in filas)
    domicilio = o.get("delivery_fee")
    if domicilio is None:
        domicilio = 0 if subtotal >= 100000 else 6900
    domicilio = int(domicilio)
    orden = {**comun, "orden_id": orden_id, "segmento": cliente.get("segment"),
             "lineas": len(filas), "subtotal": subtotal,
             "domicilio": domicilio, "total": subtotal + domicilio,
             "calidad": calidad}
    return (filas, orden), None


def entero(valor):
    try:
        return int(valor)
    except (TypeError, ValueError):
        return None


def limpiar_inventario(linea):
    """Devuelve (fila, None) o (None, motivo)."""
    try:
        e = json.loads(linea)
    except ValueError:
        return None, "json_ilegible"
    tienda = str(e.get("store_id", "")).strip().upper()
    producto = str(e.get("product_id", "")).strip().upper()
    if producto not in PRODUCTOS:
        return None, "producto_inexistente"
    if tienda not in TIENDAS:
        return None, "tienda_invalida"
    stock = entero(e.get("stock_after"))
    if stock is None:
        return None, "stock_nulo"
    if stock < 0:
        return None, "stock_negativo"
    d = leer_fecha(e.get("event_date"))
    if d is None:
        return None, "fecha_invalida"
    return {
        "evento_id": e.get("event_id"), "evento": e.get("event_type"),
        "fecha": d.date().isoformat(), "tienda_id": tienda,
        "producto_id": producto, "cantidad": entero(e.get("quantity")),
        "stock": stock, "vendido_7d": entero(e.get("units_sold_7d")),
        "punto_reorden": entero(e.get("reorder_point")),
        "zona": e.get("warehouse_zone"), "proveedor_id": e.get("supplier_id"),
    }, None