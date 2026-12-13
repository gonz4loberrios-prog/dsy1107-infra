# ADR 0001 — Separación entre validación y negocio

- **Estado:** Aceptado
- **Fecha:** 2026-12-13
- **Contexto del pipeline:** `ventas-raw` → `ventas-validadas` → `ventas-procesadas`

## Contexto

El flujo de una venta tiene dos tipos de procesamiento con características opuestas:

1. **Validación de forma:** comprobar que el evento cumple el contrato (campos obligatorios, `schemaVersion`, tipos, rangos, UUIDs válidos). Es una operación **sin estado, determinista y barata**.
2. **Procesamiento de negocio:** calcular totales, deduplicar, aplicar ventanas temporales y agregados. Es una operación **con estado**, sensible al orden y a las particiones.

Ambas etapas podrían vivir en un solo microservicio. Este ADR documenta por qué se separan en `ms-validacion` (procesador 1) y `ms-negocio` (procesador 2).

## Decisión

Se implementan como **dos microservicios independientes**, comunicados por el topic intermedio `ventas-validadas`:

- `dsy1107-ms-validacion` consume `ventas-raw`, valida y publica en `ventas-validadas`; ante un evento inválido publica en `ventas-rechazadas` y deja evidencia en `ventas-raw-dlq`.
- `dsy1107-ms-negocio` consume **solo** `ventas-validadas` (eventos ya bien formados), calcula totales/agregados y publica en `ventas-procesadas`.

## Motivos

1. **Responsabilidad distinta.** El validador es **sin estado y barato**: solo mira la forma del dato. El de negocio es **con estado**: deduplicación, ventanas y totales. Mezclarlos obliga a que el código de negocio cargue también la responsabilidad (y los errores) del contrato.
2. **Escalado independiente.** El validador escala horizontalmente con réplicas **sin coordinar nada** entre instancias. El de negocio depende de **particiones y state stores**, y su escalado está atado a la topología de Kafka Streams. Cada uno se escala según su propia carga.
3. **Fallos aislados.** Un evento malformado se detiene en el validador y **nunca entra al procesador con estado**. Así se evita corromper estado, agregados o deduplicación con datos basura.
4. **Costo aceptado.** Se asume un **topic intermedio extra** (`ventas-validadas`) y **un salto más de latencia** en el pipeline. Se considera un precio razonable frente a los beneficios anteriores.

## Consecuencias

**Positivas**

- Contratos claros: cada servicio tiene una única razón para fallar.
- El procesador 2 puede asumir que todo lo que recibe ya es válido (menos ramas defensivas).
- Escalado y despliegue independientes.
- Observabilidad separada: rechazos de forma vs. errores de negocio.

**Negativas / costos**

- Un topic más que operar y versionar (`ventas-validadas`).
- Mayor latencia extremo a extremo por el salto adicional.
- Más piezas desplegables (dos servicios que mantener).
- La idempotencia y la deduplicación pasan a ser responsabilidad explícita del procesador 2.

## Alternativas consideradas

- **Un solo microservicio (validar + negocio):** menos topics y menos latencia, pero acopla escalado, mezcla estado con validación y permite que datos inválidos alcancen la lógica con estado.
- **Validar dentro de `ms-crud` antes de publicar:** descarta responsabilidad del consumidor y no cubre eventos que lleguen por otras vías ni reprocesamientos.
- **Validar dentro del procesador 2:** un evento malformado podría afectar el estado antes de ser detectado; se pierde el aislamiento de fallos.

## Notas de implementación

- `ms-validacion` publica el evento normalizado (SKU en mayúsculas, `storeId` en minúsculas) y conserva `eventId`/`correlationId` para trazabilidad.
- Los rechazos llevan cabeceras (`error.reason`, `failed.by`, `source.topic/partition/offset`) y un evento `REJECTED` correlacionable en `ventas-rechazadas`.
- El procesador 2 es el lugar designado para la **idempotencia por `eventId`** y los agregados por ventana.
