# Sistema de Consolidación de Ventas Omnicanal Super-Market

**Integrantes del Equipo:**
* Benjamin Araos

## Descripción del Proyecto
Este ecosistema automatiza la ingesta, limpieza, denormalización y modelado analítico de ventas de la corporación Super-Market, garantizando integridad de datos y resiliencia mediante una arquitectura orquestada por Apache Airflow.

## Arquitectura del Ecosistema
* **Ingesta/Procesamiento:** Apache Beam (Python + PyArrow)
* **Transformación/Modelado:** dbt (PostgreSQL)
* **Orquestación:** Apache Airflow
* **Entorno:** Docker (Contenedores aislados)

## Instrucciones de Despliegue

### Requisitos previos
* Tener instalado Docker Desktop y Docker Compose.

### Pasos para ejecutar el pipeline
1. **Levantar el entorno:**
- Ejecute el siguiente comando en la raíz del proyecto para iniciar la base de datos, Airflow y las dependencias:
- docker-compose up -d

2. **Acceso a Airflow:**
- Navegue a http://localhost:8080.
- Usuario: admin | Contraseña: admin.
- Active el DAG global_mart_consolidation_pipeline y realice un Trigger DAG.

3. **Validación de Resultados:**
- Side Outputs: Los registros rechazados se encuentran en data/rejected_sales.csv.
- Capa Gold: Puede conectarse a la base de datos en localhost:5432 (User: airflow, Pass: airflow, DB: supermarket_gold) para visualizar la tabla fct_sales_daily.
- Resumen por consola: ejecute docker-compose run --rm postgres-summary para imprimir las tablas cargadas y el resultado de fct_sales_daily.
