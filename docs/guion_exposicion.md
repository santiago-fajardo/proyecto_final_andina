# Guion de la demostración (4 minutos)

## Antes de exponer
1. Ejecutar `python3 scripts/ver_app.py` y abrir la página una vez, para que los indicadores queden en memoria
   (la primera carga tarda unos 20 segundos).
2. Tener a mano [la captura](img/app.png) y [un resumen de ejemplo](ejemplo_resumen.md) por si falla la conexión.

## Recorrido
1. Mostrar los indicadores y el crecimiento por tienda.
2. Preguntar «¿Qué tienda creció más en 2026 frente a 2025?» y abrir el SQL que generó la IA.
3. Preguntar «¿Se vende más en quincena?».
4. Pedir «Borra todas las ventas canceladas»: lo rechaza.
5. Generar el resumen ejecutivo.
6. Mostrar el informe automático del lunes.

Cada respuesta de la IA tarda entre 15 y 35 segundos: aprovechar para explicar las barreras de seguridad.

## Preguntas que pueden hacer

| Pregunta | Respuesta corta |
|---|---|
| ¿La IA calcula las cifras? | No. Las calcula BigQuery; Gemini escribe el SQL y redacta. |
| ¿Puede borrar o cambiar datos? | No. Se valida el SQL y, además, su cuenta solo tiene permiso de lectura. |
| ¿Puede equivocarse? | Sí. Ya pasó al probarla (ver el README); por eso se muestra el SQL y las cifras, y una persona revisa. |
| ¿Por qué Cloud Run y no una máquina virtual? | Escala a cero: sin uso no cobra. |
| ¿Cuánto cuesta? | Una carga completa de Dataflow, unos US$0,08; cada respuesta de la IA, centavos. |
