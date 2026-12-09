import collections, sys
from limpieza import limpiar_venta

lineas = open(sys.argv[1], encoding="utf-8").read().splitlines()[1:]
res = [limpiar_venta(x) for x in lineas]
print("leidas:", len(res))
print("validas:", sum(1 for fila, _ in res if fila))
print("calidad:", dict(collections.Counter(f["calidad"] for f, _ in res if f)))
print("descartes:", dict(collections.Counter(m for _, m in res if m)))