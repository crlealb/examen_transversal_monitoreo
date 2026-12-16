# Informe Técnico de Ingeniería: Arquitectura de Observabilidad y Gobierno FinOps — Sector Contabilidad y Finanzas

**Asignatura:** Observabilidad y Optimización Cloud (ADY1103)  
**Institución:** Duoc UC — Sede Puente Alto  
**Autor:** Cristóbal Leal  
**Entorno Cloud:** Amazon Web Services (`us-east-1`) + Docker Stack (Prometheus & Grafana)

---

## 1. Introducción

La empresa opera en el sector de **Contabilidad y Servicios Financieros**, gestionando un ecosistema crítico de facturación electrónica tributaria (emisión y validación de Documentos Tributarios Electrónicos — DTE, cálculo de retenciones de IVA y conciliación contable en tiempo real). 

El modelo de negocio depende de la continuidad operativa ininterrumpida de su API transaccional (`/api/auth`, `/api/invoice`, `/api/confirm`) y de su motor de integración con bases de datos maestras y colas de mensajería asíncrona. Cualquier degradación en la latencia o pérdida de disponibilidad bloquea la emisión de comprobantes fiscales de clientes corporativos, generando incumplimientos normativos directos y pérdidas financieras inmediatas por minuto de indisponibilidad.

---

## 2. Planteamiento del Problema

### Análisis del Incidente Histórico (Post-Mortem `SEV-1`)
Durante el incidente crítico documentado en el Post-Mortem del área contable, la plataforma experimentó una interrupción total de **95 minutos** causada por el agotamiento del *pool* de conexiones de la base de datos maestra y bloqueos mutuos (*deadlocks*) bajo carga transaccional. La ausencia de telemetría unificada y alertas proactivas provocó que el equipo de operaciones detectara la falla de forma reactiva tras los reclamos de clientes, acumulando un impacto financiero directo de **$66,500 USD** ($700 USD por cada minuto de caída).

### Comportamiento Anómalo Simulado
Al reproducir el escenario de falla controlada mediante el inyector de carga (`load_generator.py`) y el disparador de incidentes (`POST /simulate_downtime`), se identificaron los siguientes síntomas técnicos:
* **Saturación de concurrencia:** Los hilos activos de la API alcanzaron su límite operativo mientras el consumo del *pool* de base de datos superó el 90% y el rezago de la cola de mensajería Kafka (*lag*) escaló abruptamente.
* **Degradación de latencia y errores en cascada:** El tiempo de respuesta superó los 7 segundos (`7,335 ms`), desencadenando excepciones `ConnectionError: Fallo de conexión con la base de datos maestra` con códigos HTTP `500` y `503`.

### Compromisos de Nivel de Servicio (SLA / SLI / SLO) Afectados

| Indicador / Acuerdo | Definición Técnica | Compromiso (Objetivo) | Comportamiento en Incidente |
| :--- | :--- | :--- | :--- |
| **SLA de Disponibilidad** | Porcentaje de transacciones HTTP exitosas (`2xx`) respecto al total procesado. | **$\ge 99.95\%$** (máx. 21.6 min de caída/mes) | **0.00%** durante los 95 min (consumió >4.3x el *Error Budget* mensual). |
| **SLI / SLO de Latencia** | Percentil 95 (`P95`) del tiempo de procesamiento del integrador tributario. | **$\le 1.0\text{ s}$** (umbral crítico $> 3.0\text{ s}$) | **$> 7.3\text{ s}$** por *timeouts* en cascada hacia la base de datos. |
| **SLI / SLO de Tasa de Errores** | Volumen de errores críticos de servidor (`status_code >= 500`) por minuto. | **$< 15\text{ errores/min}$** | **48 errores/min** sostenidos durante la inyección de falla. |
| **MTTD (Tiempo de Detección)** | Tiempo transcurrido desde el inicio de la anomalía hasta la notificación al equipo. | **$\le 2\text{ minutos}$** | **95 minutos** (sin instrumentación ni alarmas automáticas). |

---

## 3. Objetivos de la Observabilidad

Frente a las brechas detectadas en el incidente histórico, la implementación técnica persigue cuatro objetivos medibles:
1. **Reducir el MTTD de 95 minutos a menos de 2 minutos:** Automatizar la detección de errores `5xx` directamente desde los flujos de logs estructurados mediante métricas personalizadas y notificaciones inmediatas por correo vía Amazon SNS.
2. **Correlacionar infraestructura, negocio y costos en tiempo real:** Unificar la telemetría de hardware (EC2), salud de aplicación (Prometheus) y facturación cloud (CloudWatch) para traducir fallas técnicas a impacto financiero en dólares por minuto.
3. **Establecer visibilidad proactiva basada en SLO:** Implementar tableros semaforizados que alerten degradaciones de latencia (`P95`) o saturación de hilos antes de alcanzar el colapso total del servicio.
4. **Optimizar el gasto cloud bajo principios FinOps:** Auditar el consumo horario por ambiente (`Production` vs. `Development`) y servicio (`RDS`, `Lambda`, `CloudWatch`) mediante etiquetado obligatorio para eliminar recursos ociosos fuera de horario laboral.

---

## 4. Desarrollo de la Solución

### Arquitectura Integral Propuesta
Se diseñó una arquitectura de observabilidad híbrida desplegada sobre una instancia **Amazon EC2 (`us-east-1`)** que ejecuta los contenedores de **Prometheus** y **Grafana**, complementada con el **CloudWatch Unified Agent** para la ingesta centralizada de registros hacia AWS:

```text
[app.py + load_generator.py]
       │
       ├──► /metrics (HTTP :5000) ──► [Prometheus :9090] ◄──┐
       │                                                    ├──► [Grafana :3000] (3 Dashboards + GIFs)
       └──► transactions.log (JSON) ──► [CloudWatch Agent] ─┤
                                              │             │
                                              ▼             │
                                   [CloudWatch Logs]        │
                                              │             │
                                     (Metric Filter)        │
                                              ▼             │
                                   [CloudWatch Metrics] ────┘
                                    ├── EFT/Contabilidad/Alertas ──► [Alarma CloudWatch] ──► [AWS SNS (Email)]
                                    └── EFT/FinOpsLab/Billing    ──► [Dashboard Unificado AWS]
```

### 4.1. Métricas de Infraestructura y Consultas PromQL
Se configuró **Node Exporter** junto con el endpoint nativo `/metrics` de la API en `config/prometheus.yml` con un intervalo de recolección (`scrape_interval`) de 5 segundos. Las consultas **PromQL** clave implementadas en `config/consultas_promql.txt` son:

* **Saturación de CPU de la instancia EC2 (%):**
  ```promql
  100 - (avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[1m])) * 100)
  ```
* **Cumplimiento dinámico de SLA de Facturación (%):**
  ```promql
  (sum(rate(http_requests_total{status_code=~"2.."}[1m])) / sum(rate(http_requests_total[1m]))) * 100
  ```
* **Latencia Percentil 95 (`P95`) del Integrador Tributario (segundos):**
  ```promql
  histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[1m])))
  ```
* **Pérdida Financiera Estimada por Minuto de Caída (USD/min):**
  ```promql
  (1 - (sum(rate(http_requests_total{status_code=~"2.."}[1m])) / sum(rate(http_requests_total[1m])))) * 700
  ```

### 4.2. Instrumentación y Logs Estructurados
El **CloudWatch Unified Agent** (`config/amazon-cloudwatch-agent.json`) monitorea continuamente el archivo `/root/eft-observabilidad/logs/transactions.log` y envía los eventos en formato JSON hacia el grupo de registros `/eft/contabilidad/transactions`. Sobre este grupo se configuró el filtro métrico **`FiltroErroresCriticosContabilidad`** con el patrón `{ $.status_code >= 500 }`, transformando cada fallo de servidor (`500`/`503`) en la métrica personalizada `ErroresCriticosFacturacion` dentro del namespace `EFT/Contabilidad/Alertas`.

![Evidencia Logs JSON Error](evidencias/01_logs_json_error.png)
![Evidencia Filtro Métrico](evidencias/02_metric_filter.png)

### 4.3. Alarmas y Notificaciones Tempranas
Se configuró la alarma **`Alarma_contabilidad`** evaluando la suma de `ErroresCriticosFacturacion` en ventanas de **1 minuto** con un umbral estático **`>= 15`**. Durante la simulación de caída, la métrica registró **48 errores/min**, cambiando el estado de la alarma a `En modo alarma` y disparando una notificación automática vía el tópico SNS **`Alarma-Critica-Contabilidad`** al correo del equipo de guardia.

![Evidencia Alarma Disparada](evidencias/03_alarma_disparada.png)
![Evidencia Correo SNS](evidencias/04_correo_sns.png)

### 4.4. Estrategia FinOps y Optimización de Costos
Para garantizar la trazabilidad financiera de los recursos desplegados, se aplicó una política estándar de etiquetado (*Tagging*) en los recursos de AWS:
* `Proyecto`: `EFT-Observabilidad`
* `Ambiente`: `Produccion`
* `CentroDeCosto`: `TI-Contabilidad`
* `Responsable`: `Cristobal-Leal`

![Evidencia Tags FinOps](evidencias/07_tags_finops.png)

#### Análisis Financiero (Ventana Histórica de 14 Días — `EFT/FinOpsLab/Billing`)
Al auditar los registros horarios (`HourlyEstimatedCharge`) en `us-east-1`, se determinó la siguiente estructura de costos operativos base en **Producción**:
* **Amazon RDS:** `$5.52 USD/hora` (52.6% del gasto total)
* **AWS Lambda:** `$4.20 USD/hora` (40.1% del gasto total)
* **Amazon CloudWatch:** `$0.764 USD/hora` (7.3% del gasto total)
* **Costo Total Producción:** **`$10.484 USD/hora`** (`~$251.62 USD/día` | `~$7,548.48 USD/mes`).

**Hallazgo de Optimización y Recomendaciones:**
1. **Apagado programado de Desarrollo (*Instance Scheduler*):** El historial de 14 días evidencia que el ambiente `Development` mantiene consumo activo continuo durante noches (20:00 a 08:00 hrs) y fines de semana completos (~112 horas ociosas por semana). Programar su detención automática fuera de horario laboral reduce el gasto de desarrollo en un **~66%**.
2. **Retorno de Inversión (ROI) del Stack de Observabilidad:** Mantener la plataforma de monitoreo cuesta aproximadamente `$0.76 USD/hora` en CloudWatch (`~$550 USD/mes`), cifra que representa menos del **0.85%** de los **$66,500 USD** perdidos en un único incidente `SEV-1` no detectado a tiempo.

![Evidencia Dashboard Unificado CloudWatch](evidencias/05_cloudwatch_dashboard.png)
![Evidencia Historial FinOps 14 Días](evidencias/06_finops_14_dias.png)

### 4.5. Evidencias Dinámicas y Dashboards Semaforizados
Se construyeron tres dashboards independientes en **Grafana**, cada uno con 4 paneles, distintos tipos de visualización (*Gauge*, *Stat*, *Bar Gauge*, *Time Series*), lenguaje adaptado a su audiencia y semaforización dinámica alineada a los SLO:

1. **Dashboard 01 — Infraestructura (Auditoría Contable):** Monitorea saturación de CPU EC2, estado de salud de la API tributaria (`healthy`/`down`), hilos activos procesando XML y saturación del *pool* de BD / cola Kafka.
   ![GIF Infraestructura](evidencias/gifs/01_infraestructura.gif)

2. **Dashboard 02 — Negocio (Control Tributario y Facturación):** Visualiza cumplimiento de SLA (`>= 99.95%`), monto de IVA retenido en tránsito, latencia `P95` del integrador y flujo por minuto de folios DTE validados vs. rechazados.
   ![GIF Negocio](evidencias/gifs/02_negocio.gif)

3. **Dashboard 03 — Costos y Pérdidas FinOps (Contabilidad):** Traduce en tiempo real la tasa de error a pérdida financiera en USD/min (base Post-Mortem `$700/min`), compara el costo horario de Producción vs. Desarrollo y desglosa el gasto por servicio cloud.
   ![GIF Costos FinOps](evidencias/gifs/03_costos_finops.gif)

---

## 5. Conclusiones

La implementación de esta arquitectura híbrida demuestra que la observabilidad moderna no se limita a recolectar métricas de hardware, sino a conectar el comportamiento técnico del sistema con su impacto económico y regulatorio. Al instrumentar los registros JSON de la API contable y vincularlos con filtros métricos y alarmas SNS, el tiempo de detección de fallas críticas (`MTTD`) se reduce de **95 minutos a menos de 2 minutos**.

Si este modelo hubiera estado operativo durante el incidente histórico `SEV-1`, la alerta temprana habría notificado al equipo de ingeniería apenas al segundo minuto de iniciada la saturación de base de datos, permitiendo ejecutar acciones de mitigación (reinicio de *pool* o escalamiento) y evitando pérdidas superiores a **$65,100 USD**, amortizando por completo la inversión mensual de la plataforma de monitoreo en un solo evento.

---

### Declaración de Uso de Inteligencia Artificial
De acuerdo con los lineamientos de integridad académica de Duoc UC, se declara que se utilizó asistencia de IA generativa como herramienta de apoyo técnico para la depuración de consultas PromQL, validación de sintaxis en archivos JSON de dashboards de Grafana y estructuración de la documentación técnica del presente informe. Toda la implementación, despliegue en AWS, captura de evidencias y análisis financiero fueron ejecutados y verificados directamente por el autor.
