# Autonomy · Inventario de Rita · 2026-12-27

## Rutas por proyecto · cambio local

La admisión, la comisión y el registro de la ruta efectiva consultan
`project_allows_route`. Solo `strict_routes: true` exige una entrada exacta
en `allowed_routes`. Una lista ausente o inválida con modo estricto bloquea
la ruta. Un indicador mal formado también bloquea. Los proyectos nuevos
aprovisionados automáticamente dejan de copiar el catálogo. El piloto conserva
su lista histórica para poder repetir la inicialización de forma idempotente.

**Protección perdida.** Con el indicador ausente o falso, cualquier principal
con permiso de envío puede seleccionar otras rutas aceptadas por el ejecutor.
Incluye proyectos antiguos con listas deliberadas. Se pierde el veto por
proyecto sobre coste, proveedor y destino de datos. El impacto potencial es
alto para proyectos que dependieran de ese veto. Se desconoce cuántos lo usan.
Para conservarlo se requiere activar el modo estricto con una lista válida.

**Límites comprobados en código.** La comisión firmada vincula rol y ruta.
El registro exige coincidencia entre tarea, ruta observada y evidencia de
ejecución. Esa verificación ocurre después del arranque. El worker revisado
en task-system, autonomy_worker_runtime.resolve_executor_backend, reconoce
prefijos. Un nombre inventado con prefijo válido puede fallar tarde.
La disponibilidad de cada modelo depende del ejecutor y del proveedor.

## Otros bloqueos revisados · pendientes

| Ubicación | Efecto | Protección que afectaría su retirada |
| --- | --- | --- |
| autonomy_commission.py, CODEX_COMMISSION_MODELS | Solo gpt-6-sol y gpt-6-luna en comisiones firmadas. Cada cambio de nombre exige código. | Ampliaría los modelos habilitados para recibir delegación firmada. |
| autonomy_commission.py, authorize_task y may_publish | Solo Luna puede recibir ingeniería y publicar bajo esta comisión. | Ampliaría autoridad de escritura y publicación. |
| autonomy_store.py, validación de usage provider/model | Solo admite openai en ese formato de recibo. | Aceptar otro proveedor exige validar su evidencia contable. |
| autonomy_interaction.py, default_project_route_policy | El alias mid necesita resolución. El worker revisado rechaza mid literal. | Resolver el alias antes del despacho evita errores sin cambiar permisos. Verificar la variante del VPS. |

Al revisar otro bloqueo, registrar la operación, el control que se pierde,
el alcance, la prueba y el estado del despliegue.
