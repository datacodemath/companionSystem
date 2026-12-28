# Autonomy — Plan de enrutamiento y delegación

Propuesta de diseño · 27 de diciembre de 2026

El objetivo es obtener más trabajo verificado de nuestras suscripciones sin saturar los slots de ejecución. Cambiar de generación de modelos debería requerir actualizar un registro central. Antes de implementar cada fase se contrastará la propuesta con lo que ya funciona en GitHub, Yoga y el VPS.

## 1. Registro de modelos y recursos

Registrar por separado cada combinación de modelo y esfuerzo. Incluir el proveedor, el identificador de ejecución, el Intelligence Index con fuente y fecha, las capacidades y la experiencia operacional. Vincular cada combinación a los ejecutores y pools que la ofrecen. Consultar disponibilidad, cuota y plazas libres al decidir la ruta.

Los pools principales son OpenAI/Codex y AGY/Gemini. AGY/Anthropic tiene capacidad limitada. Muse y Claude Free son experimentales y pueden requerir recogida manual según las condiciones del servicio. Muse Code es un posible recurso futuro.

Usar el [registro de modelos](../models/README.md) y el [registro de capacidad](../models/EXECUTION-CAPACITY.md). Conservar las observaciones sobre combinaciones de orquestador y ejecutor con su contexto. El primer caso de referencia es Neon Low coordinando a Sol. Medir consumo de ambos, calidad, retrabajo y atención humana.

## 2. Selección de ruta

| Categoría | Intelligence Index por modelo y esfuerzo |
|---|---|
| Alta | 50 o más |
| Media-alta | Desde 42 hasta menos de 50 |
| Media | Desde 35 hasta menos de 42 |
| Baja | Desde 24 hasta menos de 35 |

Una puntuación corresponde al esfuerzo evaluado. Cuando falte evidencia para un esfuerzo, marcarlo como desconocido. Queda abierta la clasificación por debajo de 24.

- **Exacta.** Respetar modelo y esfuerzo. Si están indisponibles, indicar el motivo y esperar o devolver el bloqueo según el mandato.
- **Equivalente.** Preferir la combinación solicitada y permitir otra de inteligencia comparable. Ejemplo de aceptación propuesto: Luna Max agotado puede pasar a Helium Low si el registro confirma la equivalencia.
- **Por categoría.** Elegir una combinación apta según capacidades, disponibilidad, presupuesto y coste de oportunidad.

Resolver categorías y alias antes del despacho. Registrar petición, decisión, motivo de sustitución y ejecución observada. Quedan por decidir la tolerancia de equivalencia y el comportamiento predeterminado de una petición sin modalidad explícita.

## 3. Ciclo de la raíz

Aplicar [Productive Laziness](../standards/PRODUCTIVE-LAZINESS.md). La raíz recibe el mandato, resuelve directamente lo trivial y divide el resto en unidades verificables cuando compense. Prepara el contexto mínimo, asigna inteligencia y restricciones, crea los hijos mediante Autonomy y se suspende al quedar a la espera. Libera el slot y se reactiva por resultados o bloqueos para verificar, integrar o replantear. Evitar duplicar trabajo delegado y consultar repetidamente una tarea terminada.

## 4. Admisión progresiva

Distinguir el plan pendiente, los hijos admitidos sin terminar y las ejecuciones que ocupan slots. Compartir la ventana de admisión entre todos los descendientes de una raíz. Cada nivel consume la misma ventana. Coordinar las raíces concurrentes según la capacidad global y la de cada pool.

Con 100 unidades independientes y dos slots disponibles, conservar el plan y admitir inicialmente dos hijos. Al terminar uno, revisar el resultado y admitir la siguiente unidad útil. Una pequeña reserva de cola será opcional y acotada. Agrupar trabajo diminuto cuando sea rentable. Priorizar dependencias que permitan terminar ramas y asegurar que un padre suspendido pueda dejar paso a sus hijos incluso con un solo slot.

Probar árboles anidados, reintentos, cancelación y dos raíces competidoras. Verificar que la cola queda acotada, que ambas raíces progresan y que los reintentos no duplican hijos. Revisar los límites observados de 32 tareas, 64 turnos de proveedor, profundidad 4 y 120 minutos antes de modificarlos.

## 5. Permisos

La raíz hereda la autoridad del proyecto. Cada hijo hereda los permisos efectivos del padre y puede recibir restricciones adicionales, transitivas. El caso habitual «hazlo tú» se expresa con `delegate: false`. Ningún descendiente recupera un permiso retirado. Autonomy aplica estas reglas al admitir y ejecutar, con independencia del modelo.

Conservar la trazabilidad hasta la raíz, las restricciones de la comisión firmada y el ámbito de proyecto. Verificar que la sustitución de modelo conserva la autoridad efectiva y respeta los límites deliberados sobre proveedores y destino de datos.

## 6. Presupuesto y detención

Suponer una asignación semanal abstracta de capacidad. Toda la descendencia comparte el presupuesto de la raíz. Admitir techos por rama, reservas para integración, verificación y recuperación, consulta de saldo y suspensión recuperable por renovación o ampliación. Aplazar la conversión entre pools, las subastas y el reparto semanal.

Distinguir objetivo cumplido, espera de hijos, capacidad o intervención humana, presupuesto agotado, plazo vencido, ausencia de progreso, cancelación y fallo recuperable o definitivo. Terminar al satisfacer los criterios de aceptación y liberar recursos. Propagar la cancelación a los descendientes.

## 7. Inventario de seguridad y auditoría

Rita mantendrá por cambio la garantía afectada, alcance, evidencia, protección conservada, perdida o sustituida y estado del despliegue. Punto de partida: auditoría parcial `qjob_efe131be26d44fbe`. Falta comprobar la política efectiva del VPS y completar pruebas con PostgreSQL aislado.

| Hallazgo | Comprobación para aceptar el cambio |
|---|---|
| Listas heredadas y candidato local 13e37cd | Identificar vetos deliberados de coste y proveedor antes de promoverlo. |
| Alias mid y catálogos divergentes | Una ruta predeterminada llega al ejecutor como modelo válido. |
| Comisiones con IDs fijos e ingeniería exclusiva de Luna | Verificar firma, ruta y permisos de escritura y publicación por rol. |
| Autoprovisión y RPC entre proyectos | Probar aislamiento con la configuración activa. |
| AGY y esfuerzo contradictorio | Rechazar evidencia contradictoria y distinguir valores desconocidos. |
| Contabilidad atribuida a OpenAI | Registrar proveedor real, pool, sesión y consumo conocido sin duplicados. |
| Ejecutores externos | Probar identidad, aislamiento, expiración, reentrega y vínculo con el recibo. |

## 8. Secuencia de implementación

1. Reconciliar versiones y configuración de GitHub, Yoga y VPS.
2. Consolidar el registro de modelos, esfuerzos, pools e inteligencia.
3. Unificar rutas exactas, equivalentes y por categoría.
4. Verificar herencia de permisos y restricciones de delegación.
5. Acotar la admisión progresiva y el reparto de slots.
6. Verificar suspensión, reanudación, cancelación y terminación.
7. Corregir recibos y telemetría multiproveedor.
8. Integrar y validar los ejecutores externos.
9. Diseñar la economía del presupuesto semanal.

La implementación posterior se prevé con Sol Low y auditoría independiente de Rita.

## Panel de telemetría y cuota

El panel `Telemetry & Quota` se abre desde Aprobaciones y Pausas. Usa la
sesión TOTP existente y el permiso `metrics` del proyecto. Los filtros de
proyecto, tarea y run muestran hasta 50 runs y sus intentos. El MCP permite
agrupar las métricas por `run_id` además de las dimensiones existentes.

Para incorporar observaciones de Yoga, el gateway lee el archivo JSON local
configurado en `AUTONOMY_YOGA_TELEMETRY_FILE`. El exportador autorizado de Yoga
debe normalizar la salida de `agy usage --json` y de
`quota_extract.py report --timeout 30` y entregar el archivo de forma atómica.
El gateway solo necesita acceso de lectura al archivo de observaciones.

- `quota` contiene objetos con `source` (el comando completo), `pool`,
  `window`, `observed_at` (ISO 8601 con zona horaria) y `remaining_pct`
  (0–100 o `null`). El panel muestra la observación más reciente de cada
  combinación de pool y ventana y conserva su fecha de recogida.
- `external_usage` contiene observaciones explícitas de uso externo con
  `source`, `pool`, `observed_at`, `tokens_in` y `tokens_out` (enteros
  no negativos o `null`). Sus IDs de tarea y run se muestran como desconocidos.
  Los saldos de cuenta por sí solos no generan registros de uso externo.

Sin un archivo utilizable, los saldos aparecen como desconocidos y el panel
sigue mostrando las fases y el consumo de los recibos del proyecto.
