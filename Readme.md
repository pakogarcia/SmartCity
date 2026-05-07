# Big Data Aplicado
## Proyecto Final

> Como proyecto final y para la evaluación del aprendizaje de todos los RAs del módulo, el alumnado realizara un proyecto completo que incluya la demostración de todo el Stack y los RAs del módulo, siguiente los requisitos que se expondrán a continuación

> La evaluación de este proyecto equivale a lo que sería el examen final del módulo.

> Desde el Departamento se darán los medios que estén a su alcance para dar soporte al proyecto.

### Requisitos

1. El proyecto deberá tener todo el stack de todos los sistemas vistos en clase perfectamente instalado, configurado y funcionando como un Sistema completo de Big Data, desde la ingesta de datos, ETL, BI y su visualización.
2. El alumnado elegirá el origen, los tipos y la temática de los datos que se van a procesar en el Sistema Big Data.
3. Deben establecer, desarrollar y justificar el tipo de **conocimiento** que van a obtener de los datos origen después de su ingesta y procesamiento (ETL) en el sistema. 
4. El procesamiento de los datos lo realizarán a través de SPARK, utilizando alguna de sus 3 APIs disponibles. Esto no quita que puedan realizar algún tipo de procesamiento de datos anteriormente, como por ejemplo en Kafka.
5. El sistema debe poder soportar la ingesta de datos tanto en **batch** como en **streaming**.
6. Los datos de origen podrán ser sintéticos, reales o una combinación de ambos.
7. Puedes usar las Api/s que creas necesaria/s. Incluso la creación de tus propios datos sintéticos en batch y streaming (Estos deben cumplir con los requisitos del puntos 1 al 3)
8. Todo el ETL realizado deberá estar correctamente desarrollado y justificado.
9. Se deberá añadir al stack algún sistema, servicio, ... de investigación propia (al menos 1, aunque puede añadir todos los que quieras). Se propone una lista de ellos, que podrán ser ampliados a propuesta del alumnado:
   1. AWS GLUE
   2. AWS S3
   3. Nifi
   4. Flink
   5. Tableau
   6. PowerBI
   7. Elasticsearch
   8. Kibana
   9. RabbitMQ
   10. Otros (deben ser consensuados y aprobados)


### Proyectos. Requisitos comunes

1. El sistema completo será, como mínimo (más la investigación propia):
   1. Apache Hadoop Common
   2. HDFS
   3. MapReduce
   4. Yarn
   5. Spark
   6. Kafka
   7. Grafana
2. Debe haber como mínimo 3 nodos en los clusters (en cada uno):
   1. Hadoop (HDFS/Yarn)
   2. Spark
   3. Kafka
3. Añade todos los nodos que necesites para desplegar todo el stack Big Data del proyecto.
4. Deben soportar acceso concurrente desde varios nodos Edge.

### Consideraciones

1. El proyecto se entregará a través de este repositorio de Github que se te ha creado, con toda la documentación necesaria para su correcta instalación, configuración y funcionamiento. Además de toda la documentación que justifique el proyecto, su desarrollo, los conocimientos obtenidos, etc... Todo lo que se considere necesario para que el proyecto sea completamente entendible y reproducible por cualquier persona.
2. El proyecto se presentará a través de una **demo en directo** (además de una demo grabada), donde se demostrará el correcto funcionamiento de todo el stack y los RAs del módulo, así como **la obtención de conocimiento a través del procesamiento de los datos junto con una justificación del Business Intelligence (BI) obtenido y las decisiones basadas en los datos**. Además de la explicación de todo el proyecto, su desarrollo, los conocimientos obtenidos, etc... Todo lo que se considere necesario para que el proyecto sea completamente entendible y reproducible por cualquier persona.
3. **El proyecto se evaluará de forma global, dependiendo de los niveles de aprendizaje que se demuestres superados acorde al nivel de conocimiento que exige el módulo del CE. Se valorará especialmente la demostración de la obtención de conocimiento a través del procesamiento de los datos, así como la investigación propia realizada**.
4. El proyecto se podrá realizar tanto en **máquinas virtuales** como en contenedores **Docker**. Además, se valorará especialmente la correcta configuración y funcionamiento de todo el stack y los RAs del módulo, así como la obtención de conocimiento a través del procesamiento de los datos.
5. A mayor y mejor ETL y mayor y mejor Business Intelligence, mejor calificación.
6. Si un proyecto no tiene suficiente procesamiento de datos y obtención de conocimiento, mayor será la exigencia de la investigación propia o viceversa. 


### Recursos

1. Dejo algunos recursos de APis que quizá te resulten interesantes
   1. [A Collaborative List Of 1400+ Public APIs For Developers](https://publicapis.dev/)
   2. [Create AI-generated API endpoints](https://www.jsondataai.com/)
   3. [Public APIs](https://publicapis.io/)


---

# Proyecto Final: O.I.E.M. (Optimización Integral de Edificios de Montilla)

**Módulo:** Big Data Aplicado  
**Alumno:** Francisco José García Jurado

---

## 1. Introducción y Objetivos del Proyecto

### 1.1. Resumen
El proyecto **O.I.E.M.** es una plataforma integral de **Big Data e IoT** diseñada para el Ayuntamiento. Su objetivo es monitorizar, analizar y mejorar el comportamiento de todas las dependencias municipales mediante una red de sensores.

El sistema no solo vigila, sino que transforma los datos en conocimiento accionable para:
* Reducir costes.
* Mejorar la seguridad.
* Optimizar el uso de los espacios públicos.
* Reducir la huella de carbono del municipio.

### 1.2. Misión de Business Intelligence
La misión de BI se centra en 3 pilares estratégicos (KPIs):

1.  **Eficiencia Energética y Ahorro Económico:** Cruzar datos de presencia con temperatura, luz y consumo eléctrico, junto con API de tiempo real.
    * *Conocimiento:* Detectar gasto innecesario (ej. luces encendidas sin presencia) para reducir la huella de carbono.
    * *Conocimiento:* El ahorro potencial mediante mejoras en aislamiento y ventanas puede oscilar entre el **30% y el 50%**.
2.  **Seguridad y Mantenimiento Predictivo:** Monitorización de humo, agua y presencia fuera de horario.
    * *Conocimiento:* Alertas tempranas de incendios, fugas de agua en fines de semana e intrusiones.
3.  **Optimización de Recursos Humanos:** Analizar mapas de presencia y calidad del aire (CO2).
    * *Conocimiento:* Adaptar rutas de limpieza según el uso real y detectar dependencias saturadas o infrautilizadas.
    * *Conocimiento:* Apoyo en la Oficina de Turismo mediante el análisis de datos de visitantes.

### 1.3. Origen y Temática de los Datos
Se utiliza una combinación de fuentes de datos:

* **Streaming (Datos Sintéticos vía Nodos Edge):** Scripts en Python que simulan telemetría en tiempo real:
    * Humo (booleano), Agua/Inundación (booleano).
    * Presencia (conteo de personas).
    * Temperatura interior (float), Nivel de Luz (lux), CO2 (ppm).
    * Consumo Eléctrico (kWh).
* **Batch (Datos Reales y Metadatos):**
    * **API del Clima (Real):** Datos meteorológicos de *Open-meteo* (Temperatura, Viento, Lluvia).
    * **Metadatos de Edificios:** Dataset estático (CSV/JSON) con ID, departamento, metros cuadrados, horarios y coste de kWh.

### 1.4. El Proceso ETL y Obtención de Conocimiento con SPARK
Se utiliza **Spark** para dos caminos de procesamiento simultáneos:

#### Procesamiento en Streaming (Spark Structured Streaming API)
* **Extracción:** Lectura directa de topics de Kafka.
* **Transformación:** Limpieza de nulos y agrupación en ventanas de tiempo (medias móviles de 5 min).
* **Carga y Conocimiento:** Reglas de negocio en tiempo real. Emisión de alertas críticas a Grafana (ej. humo detected).

#### Procesamiento en Batch (Spark SQL / DataFrame API)
* **Extracción:** Lectura de datos históricos masivos de HDFS.
* **Transformación:** JOIN de telemetría con metadatos de edificios y clima externo.
* **Carga y Conocimiento:** Cálculo del **"Índice de Derroche Energético"**. Los informes se guardan en HDFS para su visualización en Grafana.

### 1.5. Justificación de la “Investigación Propia”
Se ha seleccionado **Apache NiFi** para complementar el stack. Mientras Spark procesa y Kafka transporta, NiFi permite crear visualmente flujos de ingesta, manejando seguridad, compresión y distribución inteligente de datos hacia Kafka o HDFS.

### 1.6. Arquitectura General del Sistema O.I.E.M.

1.  **Capa de Generación**
    * **Componentes:** Simulador IoT (Python) + API Open-Meteo.
    * **Misión:** Recolectar la realidad física y empaquetar en JSON con Timestamp ISO.
2.  **Capa de Ingesta y Control de Calidad**
    * **Componente:** Apache NiFi.
    * **Misión:** Actuar como "filtro inteligente", extrayendo variables y separando datos válidos de corrompidos.
3.  **Capa de Encolado y Distribución**
    * **Componente:** Apache Kafka.
    * **Misión:** Sistema nervioso central. Retiene datos en el topic `telemetria-limpia` asegurando alta disponibilidad.
4.  **Capa de Procesamiento y ETL**
    * **Componente:** Apache Spark.
    * **Misión:** Procesamiento en micro-lotes para cruzar datos y estructurar la información para analistas.
5.  **Capa de Almacenamiento y Visualización**
    * **Componentes:** Hadoop (HDFS) / Grafana.
    * **Misión:** HDFS funciona como Data Lake histórico; Grafana sirve los cuadros de mando interactivos para la toma de decisiones.

