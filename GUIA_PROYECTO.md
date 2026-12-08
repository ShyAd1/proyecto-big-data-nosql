# Ecosistema de Analítica para _Amazon Reviews '23_

## 1. Objetivo General

Diseñar, implementar y documentar una arquitectura integral de Big Data de extremo a extremo (_end-to-end_) utilizando el conjunto de datos **Amazon Reviews '23 (McAuley Lab)** —específicamente la categoría **Appliances**—, integrando prácticas de ingeniería de datos, procesamiento distribuido, almacenamiento NoSQL, gobierno de datos y alta disponibilidad.

## 2. Fuente de Datos e Ingesta

- **Dataset Principal:** _Amazon Reviews '23_ (McAuley Lab) – Categoría **Appliances** (archivos de reseñas de usuarios y metadatos de productos en formato JSONL).
    
- **Extracción Complementaria (Opcional / Enriquecimiento):**
    
    - **Crawling / Scraping:** Extracción automatizada de información complementaria desde páginas públicas o repositorios (ej. especificaciones adicionales de productos, precios actuales o precios de referencia) respetando políticas `robots.txt` y límites de tasa (_rate limiting_).
        
    - **Parsing:** Estandarización y validación de esquemas semiestructurados (JSON, HTML o XML) hacia formatos tabulares optimizados para análisis distribuido (ej. **Apache Parquet**).
        

## 3. Arquitectura e Infraestructura

Seleccionar, justificar y documentar un modelo de despliegue según las capacidades técnicas disponibles:

- **Modelos posibles:**
    
    - _On-Premise:_ Clúster local virtualizado o contenedorizado (ej. Docker Compose / Kubernetes local con múltiples nodos).
        
    - _Cloud:_ Despliegue en nube pública (ej. AWS, GCP o Azure utilizando servicios administrados o máquinas virtuales).
        
    - _Híbrido:_ Almacenamiento e ingesta local conectados a procesamiento o analítica en la nube (o viceversa).
        
- **Alta Disponibilidad, Replicación y Tolerancia a Fallos:**
    
    - Implementar un sistema de archivos distribuido o almacenamiento de objetos con factor de replicación configurado (ej. HDFS con replicación $\ge 2$ o almacenamiento en clústeres multi-nodo).
        
    - Configurar clústeres con nodos maestros y trabajadores (_Master/Worker_ o _Replica Sets_ en NoSQL) que demuestren continuidad operativa ante la caída simulada de un nodo.
        

## 4. Pipeline de Procesamiento (ETL / ELT) y Cómputo Distribuido

- **Motor de Procesamiento:** **Apache Spark (PySpark)** para el procesamiento distribuido en memoria.
    
- **Flujo ETL / ELT:**
    
    - **Extracción (Extract):** Carga de los archivos crudos de _Appliances_ (`reviews` y `meta`) hacia una zona de aterrizaje (_Landing/Bronze Zone_).
        
    - **Transformación (Transform):**
        
        - Limpieza de valores nulos, duplicados y registros corruptos.
            
        - Normalización de fechas (`timestamp`), calificaciones (`rating`), texto de reseñas y atributos anidados de metadatos.
            
        - _Join_ distribuido entre reseñas y metadatos del producto usando `parent_asin`.
            
        - Almacenamiento en capas refinadas (_Silver / Gold Zone_) en formato **Parquet** particionado (ej. por año o calificación).
            
    - **Carga (Load):** Ingesta de los datos procesados hacia el motor NoSQL y/o _Data Lakehouse_ para su consumo analítico.
        

## 5. Persistencia NoSQL (Investigación e Implementación)

- **Fase de Investigación:**
    
    - Comparar familias de bases de datos NoSQL (Documentales, Columnares, Clave-Valor y Grafos) frente al modelo relacional tradicional para datos de reseñas y catálogos.
        
    - Justificar la elección tecnológica (ej. **MongoDB** o **Apache Cassandra**) con base en el teorema CAP, escalabilidad horizontal y patrones de consulta.
        
- **Fase de Implementación:**
    
    - Diseñar el modelo de datos NoSQL (embebido vs. referenciado) adaptado a las consultas analíticas.
        
    - Configurar replicación (_Replica Set_ o _Cluster Ring_) para garantizar tolerancia a fallos.
        

## 6. Gobierno de Datos (Data Governance)

- **Catálogo y Diccionario de Datos:** Documentar esquema, tipos de datos, origen y descripción de cada campo (tanto de reseñas como de metadatos).
    
- **Calidad de Datos (Data Quality):** Definir y aplicar reglas de validación (completitud, unicidad, validez de rangos como `rating` entre 1 y 5, e integridad referencial entre reseñas y productos).
    
- **Linaje y Seguridad:** Trazabilidad del dato desde su descarga/scraping hasta su visualización (_Data Lineage_), control de acceso basado en roles (RBAC) y anonimización/enmascaramiento de identificadores sensibles (`user_id`).
    

## 7. Analítica de Datos y Resultados

Explotar los datos procesados mediante **PySpark SQL / MLlib** y herramientas de visualización para responder preguntas de negocio, tales como:

1. **Análisis descriptivo:** Evolución temporal de reseñas, distribución de calificaciones y marcas/productos mejor y peor evaluados en _Appliances_.
    
2. **Análisis de texto / NLP (Opcional con Spark ML):** Detección de palabras clave frecuentes en reseñas negativas (`rating <= 2`), análisis de sentimiento o correlación entre longitud de la reseña y compras verificadas (`verified_purchase`).
    
3. **Detección de anomalías:** Identificación de posibles reseñas atípicas o picos inusuales de actividad por producto/usuario.
    

## 8. Entregables Sugeridos del Proyecto

1. **Documento Técnico y de Investigación:** Justificación de arquitectura, comparativa NoSQL, diseño de esquema, políticas de gobierno de datos y pruebas de tolerancia a fallos.
    
2. **Repositorio de Código:** Scripts de ingesta/scraping, pipelines en PySpark, configuración de infraestructura (`docker-compose.yml` o scripts de despliegue) y cuadernos de análisis.
    
3. **Evidencia de Ejecución y Dashboard:** Capturas o métricas de rendimiento del clúster (Spark UI), logs de replicación/caída de nodos y visualizaciones de los hallazgos analíticos.