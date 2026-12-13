# ADR 0002 — Cierre del ciclo en `ms-crud` con consumidores idempotentes

- **Estado:** Aceptado
- **Fecha:** 2026-12-13
- **Contexto del pipeline:** `ventas-procesadas` / `ventas-rechazadas` → `ms-crud` → PostgreSQL

## Contexto

Hasta este punto el pipeline publicaba resultados, pero **nadie los consumía**: una venta creada por
HTTP quedaba en `PENDING` para siempre aunque el procesador 2 ya hubiera calculado su total, y un
rechazo del validador no se reflejaba en la base.

El estado final de la venta vive en PostgreSQL (`sales.status`), mientras que la decisión llega por
Kafka. No hay transacción distribuida entre ambos: los consumidores trabajan con entrega
**at-least-once**, por lo que el mismo evento puede reentregarse (rebalanceo, reinicio, reintento).

## Decisión

`ms-crud` consume **ambos topics de resultado** y aplica transiciones **idempotentes** sobre `sales`:

- `ventas-procesadas` (clave `correlationId`): `PENDING → PROCESSED` guardando `total`.
- `ventas-rechazadas` (clave `correlationId`): `PENDING → REJECTED` guardando `reason` en `reject_reason`.

La idempotencia se implementa en el `UPDATE`, sin tabla de deduplicación:

```sql
UPDATE sales SET status = 'PROCESSED', total = ?, updated_at = now()
 WHERE id = ? AND status = 'PENDING';
```

Si la venta ya está en un estado final, el `UPDATE` afecta 0 filas y el mensaje se descarta como
duplicado. **El primer resultado que llega define el estado**; los siguientes no lo revierten.

Además:

- El `correlationId` es la clave del mensaje y coincide con `sales.id`, así que no hace falta índice extra.
- Los errores de base de datos se reintentan indefinidamente (`FixedBackOff(2000, UNLIMITED_ATTEMPTS)`):
  una base caída no debe dejar ventas en `PENDING` por un mensaje salteado.
- Un JSON ilegible o un `correlationId` inválido se registra en el log y se omite, para no bloquear la
  partición con un mensaje irrecuperable.
- Un resultado cuyo `correlationId` no existe en `sales` (por ejemplo, eventos de prueba publicados a
  mano en los topics) se registra y se ignora.

## Motivos

1. **Idempotencia sin estado extra.** La condición `status = 'PENDING'` convierte el `UPDATE` en una
   operación naturalmente idempotente: reentregar el mismo evento no cambia nada y no requiere guardar
   IDs de mensajes ya vistos.
2. **Sin transacción distribuida.** No se intenta atomicidad entre Kafka y PostgreSQL (imposible sin
   protocolos adicionales). Se acepta at-least-once y se hace que el efecto sea repetible.
3. **Replay seguro.** Se puede reiniciar el grupo de consumidores con `auto-offset-reset=earliest`
   (útil en la demo y en recuperación) sin miedo a duplicar estados ni totales.
4. **No se pierde el resultado.** Reintentar en vez de saltear evita el peor caso: una venta `PENDING`
   eterna porque la base estaba momentáneamente caída.

## Consecuencias

**Positivas**

- El ciclo queda cerrado: `PENDING → PROCESSED/REJECTED` visible por HTTP.
- Duplicados y replays son inofensivos sin costo de almacenamiento adicional.
- El panel puede consultar solo las ventas `PROCESSED` con un listado paginado.

**Negativas / costos**

- Ventana de inconsistencia: entre el `COMMIT` en PostgreSQL y el commit del offset, una caída provoca
  reentrega (resuelta por la condición de estado, pero genera trabajo repetido).
- Los mensajes dirigidos a un `correlationId` inexistente no tienen efecto; quedan solo en el log.
- Un evento con JSON roto se omite: si el contrato de los topics cambiara, ese caso requiere revisión manual.
- El último resultado en llegar no "corrige" al primero: es una decisión deliberada (estado final único).

## Alternativas consideradas

- **Tabla de deduplicación por `messageId`:** más almacenamiento y una escritura extra; la condición de
  estado ya resuelve el problema con menos piezas.
- **Transacción Kafka + PostgreSQL (`exactly-once` extremo a extremo):** no es posible sin coordinación
  externa; el costo y la complejidad no se justifican para un `UPDATE` idempotente.
- **Consumir solo `ventas-procesadas` y marcar rechazos por tiempo de espera:** pierde el motivo real del
  rechazo y confunde "no procesada aún" con "rechazada".
- **Marcar desde el BFF al consultar:** mezcla lectura con escritura y no garantiza que el estado se
  actualice si nadie consulta.

## Notas de implementación

- Grupo de consumidores `ms-crud` (configurable con `KAFKA_GROUP_ID`), offset inicial `earliest`
  (configurable con `KAFKA_AUTO_OFFSET_RESET`).
- `GET /ventas?status=PROCESSED&limit=50` alimenta el panel, ordenado por `processed_at DESC`
  (índice parcial `idx_sales_panel` definido en `V2__resultado_ventas.sql`).
- Los eventos sin `correlationId` (por ejemplo, `JSON_INVALIDO`) quedan solo en `ventas-raw-dlq` y no
  tocan la base: no hay venta que actualizar.
