#!/usr/bin/env python3
"""
Generador de dataset sintético de retail colombiano (Supermercados Andina, cadena ficticia)
para el pipeline GCS -> Dataflow (Apache Beam) -> BigQuery -> Looker Studio.

Fuentes (lo que pide la memoria técnica):
  ventas/fecha_carga=AAAA-MM-DD/ventas_*.csv        POS de tiendas físicas (CSV)
  ordenes/fecha_carga=AAAA-MM-DD/ordenes_*.json     órdenes e-commerce y apps (JSON anidado, NDJSON)
  inventario/fecha_carga=AAAA-MM-DD/inventario_*.json  eventos de inventario (snapshots semanales y reposiciones)
Tablas de referencia para uniones en BigQuery:
  referencias/tiendas.csv, productos.csv, clientes.csv, calendario.csv
Validación:
  _manifest.json  (conteos, montos y reglas de validez esperadas)

Ejemplos:
  python generar_dataset_retail.py --out ./retail-landing --target-gb 1     # ~1 GB, 1-ene-2023 a 30-nov-2026
  python generar_dataset_retail.py --out ./lote_1gb --days 1 --target-gb 1   # un único lote de 1 GB
  python generar_dataset_retail.py --out ./pequeno --scale 1                 # ~0,13 GB
"""
import argparse, calendar, csv, datetime as dt, json, os, random, shutil, tempfile, time, unicodedata
from multiprocessing import Pool

# id, nombre, ciudad, peso de tamaño
STORES = [
 ("S001","Andina Chipichape","Cali",1.3),("S002","Andina Unicentro Cali","Cali",1.2),
 ("S003","Andina Jamundí","Jamundí",0.7),("S004","Andina Suba","Bogotá",1.5),
 ("S005","Andina Kennedy","Bogotá",1.4),("S006","Andina El Poblado","Medellín",1.2),
 ("S007","Andina Laureles","Medellín",1.0),("S008","Andina Buenavista","Barranquilla",1.1),
 ("S009","Andina Cabecera","Bucaramanga",0.9),("S010","Andina Pereira Centro","Pereira",0.8),
]
STORE_EXTRA = {  # departamento, formato, m2, fecha de apertura
 "S001":("Valle del Cauca","Hipermercado",6200,"2016-03-10"),"S002":("Valle del Cauca","Hipermercado",5800,"2017-08-22"),
 "S003":("Valle del Cauca","Supermercado",2400,"2023-09-01"),"S004":("Bogotá D.C.","Hipermercado",7000,"2015-05-14"),
 "S005":("Bogotá D.C.","Hipermercado",6500,"2015-11-03"),"S006":("Antioquia","Supermercado",3200,"2019-02-18"),
 "S007":("Antioquia","Supermercado",2900,"2020-09-05"),"S008":("Atlántico","Hipermercado",5400,"2018-04-27"),
 "S009":("Santander","Supermercado",3000,"2024-04-01"),"S010":("Risaralda","Supermercado",2600,"2025-02-01"),
}
# id, nombre, categoría, precio base COP (ene-2026), popularidad
PRODUCTS = [
 ("P001","Arroz blanco 1 kg","Abarrotes",4200,10),("P002","Aceite vegetal 1 L","Abarrotes",12500,6),
 ("P003","Azúcar 1 kg","Abarrotes",4300,7),("P004","Panela 500 g","Abarrotes",3600,5),
 ("P005","Café molido 500 g","Abarrotes",17900,6),("P006","Frijol cargamanto 500 g","Abarrotes",8900,4),
 ("P007","Huevos x30","Lácteos y huevos",19500,7),("P008","Leche entera 1 L","Lácteos y huevos",4600,10),
 ("P009","Queso campesino 500 g","Lácteos y huevos",13900,4),("P010","Pollo entero kg","Carnes",12900,6),
 ("P011","Carne molida 500 g","Carnes",14500,5),("P012","Plátano verde kg","Frutas y verduras",3200,8),
 ("P013","Tomate chonto kg","Frutas y verduras",5200,7),("P014","Papa pastusa kg","Frutas y verduras",3400,8),
 ("P015","Cebolla cabezona kg","Frutas y verduras",3900,6),("P016","Pan tajado 500 g","Panadería",6900,7),
 ("P017","Gaseosa 2.5 L","Bebidas",9200,7),("P018","Agua botella 600 ml","Bebidas",2300,6),
 ("P019","Detergente en polvo 2 kg","Aseo",24900,4),("P020","Papel higiénico x12","Aseo",26900,5),
 ("P021","Jabón de baño x3","Aseo",10500,4),("P022","Televisor 43 pulgadas","Electrónica",1399000,0.3),
 ("P023","Audífonos bluetooth","Electrónica",79900,0.8),("P024","Camiseta básica","Ropa",34900,1),
]
SUBCAT = {"P001":"Granos","P002":"Aceites","P003":"Endulzantes","P004":"Endulzantes","P005":"Café","P006":"Granos",
 "P007":"Huevos","P008":"Leche","P009":"Quesos","P010":"Aves","P011":"Res","P012":"Plátano","P013":"Hortalizas",
 "P014":"Tubérculos","P015":"Hortalizas","P016":"Pan","P017":"Gaseosas","P018":"Agua","P019":"Lavandería",
 "P020":"Papel","P021":"Cuidado personal","P022":"Televisores","P023":"Accesorios","P024":"Ropa básica"}
ZONA = {"Abarrotes":"A-Secos","Lácteos y huevos":"B-Refrigerado","Carnes":"B-Refrigerado","Frutas y verduras":"C-Frescos",
        "Panadería":"C-Frescos","Bebidas":"A-Secos","Aseo":"D-Aseo","Electrónica":"E-Tecnologia","Ropa":"E-Tecnologia"}
PRODUCT_IDS = {p[0] for p in PRODUCTS}
STORE_IDS = {s[0] for s in STORES}

def _easter(y):
    a=y%19; b=y//100; c=y%100; d=b//4; e=b%4; f=(b+8)//25; g=(b-f+1)//3
    h=(19*a+b-d-g+15)%30; i=c//4; k=c%4; l=(32+2*e+2*i-h-k)%7; m=(a+11*h+22*l)//451
    return dt.date(y,(h+l-7*m+114)//31,((h+l-7*m+114)%31)+1)
def _monday(d): return d if d.weekday()==0 else d+dt.timedelta(days=(7-d.weekday())%7)
_FEST = {}
def festivos(y):
    if y not in _FEST:
        e=_easter(y)
        fijos=[dt.date(y,1,1),dt.date(y,5,1),dt.date(y,7,20),dt.date(y,8,7),dt.date(y,12,8),dt.date(y,12,25),
               e-dt.timedelta(days=3),e-dt.timedelta(days=2)]
        mov=[dt.date(y,1,6),dt.date(y,3,19),dt.date(y,6,29),dt.date(y,8,15),dt.date(y,10,12),dt.date(y,11,1),dt.date(y,11,11),
             e+dt.timedelta(days=39),e+dt.timedelta(days=60),e+dt.timedelta(days=68)]
        _FEST[y]=set(fijos)|{_monday(x) for x in mov}
    return _FEST[y]

BASE0 = dt.date(2023,1,1)
APERTURA = {"S003": dt.date(2023,9,1), "S009": dt.date(2024,4,1), "S010": dt.date(2025,2,1)}
SEASON = {1:0.90,2:0.92,3:0.97,4:0.98,5:1.0,6:1.08,7:1.02,8:0.98,9:0.98,10:1.0,11:1.08,12:1.30}
INFLACION_ANUAL = 1.06
CRECIMIENTO_ANUAL = 1.06
CSV_HEADER = ["ticket_id","store_id","store_name","city","sale_datetime","product_id","product_name",
              "category","units","unit_price","total_amount","payment_method","pos_terminal"]
PAY_POS = (["efectivo","tarjeta_debito","tarjeta_credito","nequi","daviplata"],[35,25,20,12,8])
PAY_WEB = (["pse","tarjeta_credito","tarjeta_debito","nequi","contra_entrega"],[25,30,15,15,15])
PAY_ALIAS = {"efectivo":["EFECTIVO","Efectivo "],"tarjeta_debito":["Tarjeta Débito","TD"],"tarjeta_credito":["Tarjeta Crédito","TC"],
             "nequi":["NEQUI","Nequi"],"daviplata":["DAVIPLATA","Daviplata"]}
POS_HOURS = (list(range(7,22)),[2,3,5,6,6,6,5,4,4,6,8,9,8,5,2])
WEB_HOURS = (list(range(24)),[1,1,1,1,1,1,2,3,4,5,5,5,5,5,5,5,6,7,9,10,10,8,5,2])
ONLINE_ORDERS_PER_STORE_DAY = 3.2
POS_TICKETS_PER_STORE_DAY = 30
CSV_DEFECTS = ["unidades_vacias","monto_no_numerico","tienda_vacia","fecha_invalida","duplicado",
               "unidades_negativas","producto_inexistente","fecha_fuera_de_rango","monto_inconsistente"]
CSV_REC = ["ciudad_mayuscula_sin_tilde","espacios_en_nombre_tienda","medio_pago_alias","fecha_dd_mm_aaaa","precio_con_decimales"]
JSON_DEFECTS = ["sin_items","tienda_nula","fecha_invalida","cantidad_negativa","producto_inexistente"]
JSON_REC = ["canal_en_mayusculas","cantidad_como_texto","delivery_fee_nulo","fecha_sin_zona_horaria","precio_como_texto"]
INV_DEFECTS = ["stock_nulo","stock_negativo","producto_inexistente"]

CITIES = ["Cali","Jamundí","Bogotá","Medellín","Barranquilla","Bucaramanga","Pereira"]
CITY_IDX = {c:i for i,c in enumerate(CITIES)}
N_TOTAL, N0, SPAN_DAYS = 150000, 20000, 1430

def n_avail(d): return min(N_TOTAL, N0 + int((N_TOTAL-N0)*max(0,(d-BASE0).days)/SPAN_DAYS))
def pick_customer(rnd, d, city):
    n = n_avail(d); r = CITY_IDX[city]
    return 7*rnd.randint(1, n//7) if r == 0 else r + 7*rnd.randint(0, (n-r)//7)
def segment(c): m = c % 10; return "ocasional" if m < 5 else ("frecuente" if m < 8 else "premium")
def signup(c):
    if c <= N0: return dt.date(2021,1,1) + dt.timedelta(days=(c*7919) % 730)
    return BASE0 + dt.timedelta(days=-(-((c-N0)*SPAN_DAYS)//(N_TOTAL-N0)))
def strip_accents(s): return unicodedata.normalize("NFKD", s).encode("ascii","ignore").decode()
def bump(dc, k, n=1): dc[k] = dc.get(k, 0) + n

def black_friday(d): return d.month == 11 and d.weekday() == 4 and 22 <= d.day <= 28
def day_factor(d):
    f = {4: 1.25, 5: 1.5, 6: 1.1}.get(d.weekday(), 1.0)
    if d.day in (1, 2, 15, 16, 30, 31): f *= 1.35
    if d in festivos(d.year): f *= 1.2
    f *= SEASON[d.month]
    if d.month == 12 and d.day in (22, 23, 24): f *= 1.25
    if black_friday(d): f *= 1.5
    return f * CRECIMIENTO_ANUAL ** ((d - BASE0).days / 365)
def online_trend(d): return 0.7 + 0.2 * (d - BASE0).days / 365


class Shards:
    def __init__(self, folder, prefix, ext, rows_per_file, header=None):
        os.makedirs(folder, exist_ok=True)
        self.folder, self.prefix, self.ext, self.max, self.header = folder, prefix, ext, rows_per_file, header
        self.n = 0; self.part = 0; self.f = None; self.w = None; self.bytes = 0; self.files = 0
    def _open(self):
        self.part += 1; self.files += 1; self.n = 0
        self.f = open(os.path.join(self.folder, f"{self.prefix}_part{self.part:03d}.{self.ext}"), "w", newline="", encoding="utf-8")
        if self.ext == "csv":
            self.w = csv.writer(self.f); self.w.writerow(self.header)
    def write(self, row):
        if self.f is None or self.n >= self.max:
            self._close(); self._open()
        if self.ext == "csv": self.w.writerow(row)
        else: self.f.write(row + "\n")
        self.n += 1
    def _close(self):
        if self.f: self.bytes += self.f.tell(); self.f.close(); self.f = None
    def close(self): self._close(); return self.bytes, self.files


def new_stats():
    return dict(csv_rows=0, csv_defect=0, csv_valid=0, csv_valid_amount=0, csv_dup=0, csv_def_types={}, csv_rec_types={}, csv_rec_rows=0,
                ord_rows=0, ord_defect=0, ord_valid=0, ord_valid_lines=0, ord_valid_amount=0, ord_cancelled=0,
                ord_cancelled_lines=0, ord_cancelled_amount=0, ord_def_types={}, ord_rec_types={}, ord_rec_rows=0,
                bytes=0, files=0, por_anio={}, por_tienda={})


def gen_day(a):
    d, out, scale, rpf, defect_rate, messy_rate, seed = a
    rnd = random.Random(f"{seed}-{d}")
    f = day_factor(d)
    promo = {p[0]: rnd.choice([0.9, 0.85]) for p in rnd.sample(PRODUCTS, 3)}
    infl = INFLACION_ANUAL ** ((d - dt.date(2026, 1, 1)).days / 365)
    price = {p[0]: max(50, round(p[3] * infl * promo.get(p[0], 1.0) / 50) * 50) for p in PRODUCTS}
    pw = [p[4] for p in PRODUCTS]
    ph, wh = POS_HOURS[1], WEB_HOURS[1]
    st = new_stats(); sold = {}
    ds = d.isoformat(); dm = d.strftime("%Y%m%d"); yk = str(d.year)
    cs = Shards(os.path.join(out, "ventas", f"fecha_carga={ds}"), f"ventas_{ds}", "csv", rpf, CSV_HEADER)
    js = Shards(os.path.join(out, "ordenes", f"fecha_carga={ds}"), f"ordenes_{ds}", "json", rpf)

    def ok_line(sid, amount, lines=1):
        bump(st["por_anio"], yk + "_filas_validas", lines); bump(st["por_anio"], yk + "_monto_cop", amount)
        bump(st["por_tienda"], sid, amount)

    for sid, sname, city, sw in STORES:
        if d < APERTURA.get(sid, BASE0): continue
        # ---------- POS (CSV) ----------
        for n in range(1, int(POS_TICKETS_PER_STORE_DAY * sw * f * scale * rnd.uniform(0.9, 1.1)) + 1):
            pid, pname, cat, base, _ = rnd.choices(PRODUCTS, pw)[0]
            units = rnd.randint(1, 2) if base > 50000 else rnd.randint(1, 6)
            up = price[pid]; amt = units * up
            h, mi, se = rnd.choices(POS_HOURS[0], ph)[0], rnd.randint(0, 59), rnd.randint(0, 59)
            pay = rnd.choices(*PAY_POS)[0]
            row = [f"T{dm}-{sid}-{n:07d}", sid, sname, city, f"{ds} {h:02d}:{mi:02d}:{se:02d}", pid, pname, cat,
                   units, up, amt, pay, f"POS-{rnd.randint(1,6):02d}"]
            sold[(sid, pid)] = sold.get((sid, pid), 0) + units
            st["csv_rows"] += 1
            x = rnd.random()
            if x < defect_rate:
                k = rnd.choice(CSV_DEFECTS); bump(st["csv_def_types"], k); st["csv_defect"] += 1
                if k == "unidades_vacias": row[8] = ""
                elif k == "monto_no_numerico": row[10] = "N/A"
                elif k == "tienda_vacia": row[1] = ""
                elif k == "fecha_invalida": row[4] = "31/02/2026"
                elif k == "unidades_negativas": row[8] = -units; row[10] = -amt
                elif k == "producto_inexistente": row[5] = "P999"; row[6] = "Producto desconocido"
                elif k == "fecha_fuera_de_rango": row[4] = "2099-01-01 10:00:00"
                elif k == "monto_inconsistente": row[10] = amt + rnd.choice([1000, 500, 50000])
                else:  # duplicado: el original es válido, la copia se descarta
                    cs.write(row); st["csv_rows"] += 1; st["csv_dup"] += 1
                    st["csv_valid"] += 1; st["csv_valid_amount"] += amt; ok_line(sid, amt)
                cs.write(row); continue
            if x < defect_rate + messy_rate:
                k = rnd.choice(CSV_REC); bump(st["csv_rec_types"], k); st["csv_rec_rows"] += 1
                if k == "ciudad_mayuscula_sin_tilde": row[3] = strip_accents(city).upper()
                elif k == "espacios_en_nombre_tienda": row[2] = "  " + sname + " "
                elif k == "medio_pago_alias": row[11] = rnd.choice(PAY_ALIAS[pay])
                elif k == "fecha_dd_mm_aaaa": row[4] = f"{d:%d/%m/%Y} {h:02d}:{mi:02d}"
                else: row[9] = f"{up}.00"
            st["csv_valid"] += 1; st["csv_valid_amount"] += amt; ok_line(sid, amt)
            cs.write(row)
        # ---------- E-commerce (JSON) ----------
        cnt = int(ONLINE_ORDERS_PER_STORE_DAY * online_trend(d) * (1.6 if black_friday(d) else 1.0) * sw * f * scale * rnd.uniform(0.9, 1.1))
        for n in range(1, cnt + 1):
            items, seen = [], set()
            for _ in range(rnd.randint(1, 4)):
                pid, pname, cat, base, _p = rnd.choices(PRODUCTS, pw)[0]
                if pid in seen: continue
                seen.add(pid)
                q = rnd.randint(1, 2) if base > 50000 else rnd.randint(1, 5)
                items.append({"product_id": pid, "product_name": pname, "category": cat, "quantity": q,
                              "unit_price": price[pid], "line_total": q * price[pid]})
            sub = sum(i["line_total"] for i in items); fee = 0 if sub >= 100000 else 6900
            status = rnd.choices(["entregada", "en_camino", "cancelada"], [90, 6, 4])[0]
            if status != "cancelada":
                for i in items: sold[(sid, i["product_id"])] = sold.get((sid, i["product_id"]), 0) + i["quantity"]
            c = pick_customer(rnd, d, city)
            ts = f"{ds}T{rnd.choices(WEB_HOURS[0], wh)[0]:02d}:{rnd.randint(0,59):02d}:{rnd.randint(0,59):02d}-05:00"
            od = {"order_id": f"W{dm}-{sid}-{n:07d}", "channel": rnd.choices(["web", "app_ios", "app_android"], [40, 25, 35])[0],
                  "order_datetime": ts, "fulfillment_store": {"store_id": sid, "name": sname, "city": city},
                  "customer": {"customer_id": f"C{c:06d}", "segment": segment(c)},
                  "payment": {"method": rnd.choices(*PAY_WEB)[0]}, "items": items,
                  "subtotal": sub, "delivery_fee": fee, "order_total": sub + fee, "order_status": status}
            st["ord_rows"] += 1
            x = rnd.random()
            if x < defect_rate:
                k = rnd.choice(JSON_DEFECTS); bump(st["ord_def_types"], k); st["ord_defect"] += 1
                if k == "sin_items": od["items"] = []
                elif k == "tienda_nula": od["fulfillment_store"] = None
                elif k == "fecha_invalida": od["order_datetime"] = "fecha-invalida"
                elif k == "cantidad_negativa": items[0]["quantity"] = -items[0]["quantity"]; items[0]["line_total"] = -items[0]["line_total"]
                else: items[0]["product_id"] = "P999"
            else:
                if x < defect_rate + messy_rate:
                    k = rnd.choice(JSON_REC); bump(st["ord_rec_types"], k); st["ord_rec_rows"] += 1
                    if k == "canal_en_mayusculas": od["channel"] = od["channel"].upper()
                    elif k == "cantidad_como_texto": items[0]["quantity"] = str(items[0]["quantity"])
                    elif k == "delivery_fee_nulo": od["delivery_fee"] = None
                    elif k == "fecha_sin_zona_horaria": od["order_datetime"] = ts[:19].replace("T", " ")
                    else: items[0]["unit_price"] = str(items[0]["unit_price"])
                st["ord_valid"] += 1; st["ord_valid_lines"] += len(items); st["ord_valid_amount"] += sub
                ok_line(sid, sub, len(items))
                if status == "cancelada":
                    st["ord_cancelled"] += 1; st["ord_cancelled_lines"] += len(items); st["ord_cancelled_amount"] += sub
            js.write(json.dumps(od, ensure_ascii=False))
    b1, f1 = cs.close(); b2, f2 = js.close()
    st["bytes"] = b1 + b2; st["files"] = f1 + f2
    return d, st, sold


def gen_inventario(dates, sold_days, out, scale, defect_rate, seed, rpf):
    rnd = random.Random(f"{seed}-inv")
    pop_sum = sum(p[4] for p in PRODUCTS)
    par = {}
    for sid, _, _, sw in STORES:
        for pid, _, _, _, pop in PRODUCTS:
            e = POS_TICKETS_PER_STORE_DAY * sw * scale * 1.8 * 3.2 * pop / pop_sum * 1.3
            par[(sid, pid)] = (max(5, int(e * 4)), max(12, int(e * 12)))
    cat_of = {p[0]: p[2] for p in PRODUCTS}
    stock, wk = {}, {}
    st = dict(inv_rows=0, inv_defect=0, inv_valid=0, inv_def_types={}, inv_snapshots=0, inv_restocks=0, inv_quiebres=0, bytes=0, files=0)
    for d, sold in zip(dates, sold_days):
        ds = d.isoformat(); evs = []
        def ev(kind, sid, pid, qty, after, rp, wk7):
            evs.append({"event_id": f"E{d:%Y%m%d}-{len(evs)+1:06d}", "event_type": kind, "event_date": ds, "store_id": sid,
                        "product_id": pid, "quantity": qty, "stock_after": after, "units_sold_7d": wk7, "reorder_point": rp,
                        "warehouse_zone": ZONA[cat_of[pid]], "supplier_id": f"SUP-{int(pid[1:]) % 8 + 1:02d}" if qty is not None else None})
        for sid, _, _, _ in STORES:
            if d < APERTURA.get(sid, BASE0): continue
            for pid, _, _, _, _ in PRODUCTS:
                k = (sid, pid); rp, lot = par[k]
                if k not in stock:
                    stock[k] = lot; wk[k] = 0; ev("reposicion", sid, pid, lot, lot, rp, None); st["inv_restocks"] += 1
                s = sold.get(k, 0)
                if s > stock[k]: st["inv_quiebres"] += 1; s = stock[k]
                stock[k] -= s; wk[k] += s
                if stock[k] < rp:
                    stock[k] += lot; ev("reposicion", sid, pid, lot, stock[k], rp, None); st["inv_restocks"] += 1
                if d.weekday() == 0:
                    ev("snapshot_semanal", sid, pid, None, stock[k], rp, wk[k]); wk[k] = 0; st["inv_snapshots"] += 1
        if not evs: continue
        sh = Shards(os.path.join(out, "inventario", f"fecha_carga={ds}"), f"inventario_{ds}", "json", rpf)
        for e in evs:
            st["inv_rows"] += 1
            if rnd.random() < defect_rate:
                kd = rnd.choice(INV_DEFECTS); bump(st["inv_def_types"], kd); st["inv_defect"] += 1
                if kd == "stock_nulo": e["stock_after"] = None
                elif kd == "stock_negativo": e["stock_after"] = -abs(e["stock_after"] or 1)
                else: e["product_id"] = "P999"
            else: st["inv_valid"] += 1
            sh.write(json.dumps(e, ensure_ascii=False))
        b, fl = sh.close(); st["bytes"] += b; st["files"] += fl
    return st


def write_refs(out, dates):
    ref = os.path.join(out, "referencias"); os.makedirs(ref, exist_ok=True)
    with open(os.path.join(ref, "tiendas.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["store_id","store_name","city","departamento","formato","area_m2","fecha_apertura"])
        for sid, sn, city, _ in STORES:
            e = STORE_EXTRA[sid]; w.writerow([sid, sn, city, e[0], e[1], e[2], e[3]])
    with open(os.path.join(ref, "productos.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["product_id","product_name","category","subcategory","precio_base_ene2026_cop","costo_ene2026_cop","supplier_id"])
        for pid, pn, cat, base, _ in PRODUCTS:
            ratio = 0.70 + (int(pid[1:]) % 7) * 0.02
            w.writerow([pid, pn, cat, SUBCAT[pid], base, int(round(base * ratio / 50) * 50), f"SUP-{int(pid[1:]) % 8 + 1:02d}"])
    n_end = n_avail(dates[-1])
    with open(os.path.join(ref, "clientes.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["customer_id","segment","city","signup_date"])
        for c in range(1, n_end + 1): w.writerow([f"C{c:06d}", segment(c), CITIES[c % 7], signup(c).isoformat()])
    dias = ["lunes","martes","miércoles","jueves","viernes","sábado","domingo"]
    with open(os.path.join(ref, "calendario.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(["fecha","anio","mes","dia","semana_iso","dia_semana","es_fin_de_semana","es_festivo","es_quincena","es_black_friday"])
        for d in dates:
            last = calendar.monthrange(d.year, d.month)[1]
            w.writerow([d.isoformat(), d.year, d.month, d.day, d.isocalendar()[1], dias[d.weekday()], int(d.weekday() >= 5),
                        int(d in festivos(d.year)), int(d.day in (15, last)), int(black_friday(d))])
    return n_end


def merge(a, b):
    for k, v in b.items():
        if isinstance(v, dict):
            for kk, vv in v.items(): a[k][kk] = a[k].get(kk, 0) + vv
        else: a[k] += v
    return a


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="./retail-landing")
    ap.add_argument("--start", default="2023-01-01")
    ap.add_argument("--days", type=int, default=1430)
    ap.add_argument("--scale", type=float, default=1.0, help="multiplicador de volumen (1 = ~0,13 GB en 1.430 días)")
    ap.add_argument("--target-gb", type=float, default=None, help="tamaño total aproximado; calcula --scale solo")
    ap.add_argument("--rows-per-file", type=int, default=250000)
    ap.add_argument("--defect-rate", type=float, default=0.012, help="fracción de registros inválidos a descartar")
    ap.add_argument("--messy-rate", type=float, default=0.08, help="fracción de registros 'sucios pero recuperables' (requieren transformación)")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    ap.add_argument("--seed", type=int, default=2026)
    a = ap.parse_args()
    start = dt.date.fromisoformat(a.start)
    dates = [start + dt.timedelta(days=i) for i in range(a.days)]
    scale = a.scale
    if a.target_gb:
        tmp = tempfile.mkdtemp(); dm_ = dates[len(dates) // 2]
        _, s0, _ = gen_day((dm_, tmp, 1.0, a.rows_per_file, a.defect_rate, a.messy_rate, a.seed)); shutil.rmtree(tmp)
        scale = a.target_gb * 0.97e9 / (s0["bytes"] / day_factor(dm_) * sum(day_factor(d) for d in dates))
        print(f"Escala calculada: {scale:.2f} (objetivo {a.target_gb} GB)")
    t0 = time.time(); os.makedirs(a.out, exist_ok=True)
    jobs = [(d, a.out, scale, a.rows_per_file, a.defect_rate, a.messy_rate, a.seed) for d in dates]
    tot = new_stats(); sold_days = []
    if a.workers > 1:
        with Pool(a.workers) as p:
            for _, r, s in p.imap(gen_day, jobs): merge(tot, r); sold_days.append(s)
    else:
        for j in jobs:
            _, r, s = gen_day(j); merge(tot, r); sold_days.append(s)
    inv = gen_inventario(dates, sold_days, a.out, scale, a.defect_rate, a.seed, a.rows_per_file)
    n_cli = write_refs(a.out, dates)
    uniq_csv = tot["csv_rows"] - tot["csv_dup"]
    manifest = {
        "cadena": "Supermercados Andina (ficticia)", "desde": dates[0].isoformat(), "hasta": dates[-1].isoformat(), "dias": a.days,
        "escala": round(scale, 3), "tamano_total_gb": round((tot["bytes"] + inv["bytes"]) / 1e9, 3), "archivos_datos": tot["files"] + inv["files"],
        "ventas_csv": {"filas_totales": tot["csv_rows"], "filas_invalidas_a_descartar": tot["csv_defect"], "tipos_invalidos": tot["csv_def_types"],
                       "duplicados_exactos": tot["csv_dup"], "filas_validas_unicas": tot["csv_valid"],
                       "filas_recuperables_que_requieren_transformacion": tot["csv_rec_rows"], "tipos_recuperables": tot["csv_rec_types"],
                       "monto_valido_cop": tot["csv_valid_amount"]},
        "ordenes_json": {"ordenes_totales": tot["ord_rows"], "ordenes_invalidas": tot["ord_defect"], "tipos_invalidos": tot["ord_def_types"],
                         "ordenes_validas": tot["ord_valid"], "lineas_validas": tot["ord_valid_lines"],
                         "ordenes_recuperables_que_requieren_transformacion": tot["ord_rec_rows"], "tipos_recuperables": tot["ord_rec_types"],
                         "subtotal_valido_cop": tot["ord_valid_amount"], "ordenes_canceladas_validas": tot["ord_cancelled"],
                         "lineas_en_ordenes_canceladas": tot["ord_cancelled_lines"], "subtotal_en_ordenes_canceladas_cop": tot["ord_cancelled_amount"]},
        "inventario_json": {"eventos_totales": inv["inv_rows"], "eventos_invalidos": inv["inv_defect"], "tipos_invalidos": inv["inv_def_types"],
                            "eventos_validos": inv["inv_valid"], "snapshots_semanales": inv["inv_snapshots"], "reposiciones": inv["inv_restocks"],
                            "dias_producto_tienda_con_quiebre_de_stock": inv["inv_quiebres"]},
        "referencias": {"tiendas": len(STORES), "productos": len(PRODUCTS), "clientes": n_cli, "calendario": a.days},
        "filas_esperadas_fct_ventas": tot["csv_valid"] + tot["ord_valid_lines"],
        "filas_esperadas_fct_inventario": inv["inv_valid"],
        "porcentaje_valido_ventas_y_ordenes": round(100 * (tot["csv_valid"] + tot["ord_valid"]) / (uniq_csv + tot["ord_rows"]), 2),
        "por_anio": dict(sorted(tot["por_anio"].items())), "monto_valido_por_tienda_cop": dict(sorted(tot["por_tienda"].items())),
        "reglas_de_validez": {
            "ventas_csv": "store_id presente y existente; product_id existente; units entero > 0; total_amount numérico y = units*unit_price; fecha parseable (AAAA-MM-DD HH:MM:SS o DD/MM/AAAA HH:MM) dentro del rango; ticket_id no repetido",
            "ordenes_json": "fulfillment_store no nulo; items no vacío; product_id existente; quantity > 0 (puede venir como texto); order_datetime parseable (con o sin zona horaria) dentro del rango",
            "inventario_json": "product_id existente y stock_after no nulo y >= 0",
            "recuperables": "se corrigen con transformación (normalizar ciudad/tienda/medio de pago/canal, convertir tipos y formatos de fecha, recalcular delivery_fee = 0 si subtotal >= 100000, si no 6900)"},
    }
    with open(os.path.join(a.out, "_manifest.json"), "w", encoding="utf-8") as fh: json.dump(manifest, fh, ensure_ascii=False, indent=2)
    print(json.dumps({k: manifest[k] for k in ("tamano_total_gb","archivos_datos","filas_esperadas_fct_ventas","filas_esperadas_fct_inventario","porcentaje_valido_ventas_y_ordenes")}, ensure_ascii=False, indent=1))
    print(f"Listo en {time.time()-t0:.0f} s")

if __name__ == "__main__":
    main()
