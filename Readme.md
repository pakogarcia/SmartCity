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
    * *Conocimiento:* Detectar gasto innecesario (ej. luces encendidas sin presencia) para reducir la huella de carbono. El ahorro potencial mediante mejoras en aislamiento y ventanas puede oscilar entre el **30% y el 50%**.
    * *Conocimiento Estratégico*: Identificar patrones estacionales mediante el análisis histórico. La correlación entre picos térmicos externos y el consumo en climatización permite anticipar la facturación eléctrica mensual y auditar el éxito de las políticas de ahorro implantadas a largo plazo.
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

<img width="2330" height="2476" alt="mermaid-diagram-2026-05-07-180016" src="https://github.com/user-attachments/assets/80dfb5ad-8a21-4be4-a238-d54be42f33fe" />


## 2. Modelado de Datos (Catálogo Maestro)

Para garantizar la **escalabilidad** del sistema y evitar la redundancia, se ha diseñado un modelo de datos basado en un esquema relacional. Este servirá como **“Tabla de Dimensiones”** para enriquecer los datos brutos de la telemetría (**“Tabla de Hechos”**) durante el proceso **ETL**.

Se han generado dos catálogos estáticos:

* **Catálogo de Espacios (`espacios_montilla.csv`):** Define de manera unívoca cada departamento, su aforo máximo, metros cuadrados y su prioridad operativa.

<img width="941" height="221" alt="image" src="https://github.com/user-attachments/assets/6c7599bc-a4bb-4253-8cdb-ccb1c2640bc0" />


* **Catálogo de Sensores (`catalogo_sensores.csv`):** Asigna un ID único a cada dispositivo IoT (más de 40 sensores virtuales de temperatura, CO2, humedad, etc.) y lo vincula a un ID de espacio, indicando además su frecuencia de envío en segundos.

<img width="941" height="688" alt="image" src="https://github.com/user-attachments/assets/1f9efc47-bd70-4011-89d6-629d8585ca1b" />


## 3. Arquitectura y Despliegue de la Infraestructura Base

Para soportar la ingesta concurrente masiva, el almacenamiento histórico y el procesamiento de datos, se ha desplegado un clúster local utilizando **contenedores Docker**[cite: 58]. [cite_start]La arquitectura garantiza el aislamiento de entornos mediante *Namespacing* (sufijo `-oiem`) y está optimizada a nivel de hardware, limitando la **JVM a 3GB de RAM** y asignando **3 hilos de procesamiento** por worker de Spark para no saturar la máquina anfitriona.

El flujo de datos procesado por Spark se bifurca en dos direcciones:
* **Hadoop HDFS:** Para persistencia y análisis a largo plazo.
* **InfluxDB:** Para alimentar cuadros de mando instantáneos en la capa de servicio.

### 3.1. Componentes del Stack Desplegado

El stack tecnológico se divide en las siguientes capas funcionales:

* **Enrutamiento y Proxy Inverso:** Traefik v3.
* **Ingesta Inteligente (Investigación Propia):** Apache NiFi.
* **Capa de Ingesta Streaming:** Apache Kafka 4.2.0 en modo KRaft (3 Controllers y 3 Brokers).
* **Capa de Servicio en Tiempo Real (Speed Layer):** InfluxDB 2.7 (TSDB) para métricas de baja latencia.
* **Capa de Procesamiento (Compute):** Apache Spark 4.0.1 en modo Standalone.
* **Capa de Almacenamiento (Data Lake):** Apache Hadoop 3.4.1 (HDFS) gestionado por YARN.
* [cite_start]**Capa de Observabilidad:** Prometheus y Grafana, junto con Kafbat UI para la gestión de Kafka.

### 3.2. Validación del Despliegue

El sistema se ha levantado mediante **Docker Compose**, orquestando un total de **32 contenedores** interconectados a través de una red virtual denominada `oiem-network`. Gracias al proxy inverso **Traefik**, el acceso a las interfaces gráficas se realiza mediante dominios locales, eliminando la gestión manual de puertos.

#### Catálogo de Servicios y Puntos de Acceso

| Servicio (Componente) | URL de Acceso Local | Usuario | Contraseña | Misión |
| :--- | :--- | :--- | :--- | :--- |
| **Traefik (Proxy)** | http://localhost:8089 | (Sin login) | (Sin login) | Enrutador central del tráfico de la Smart City. |
| **Hadoop NameNode** | http://namenode.localhost | (Sin login) | (Sin login) | Estado de salud del Data Lake. |
| **YARN** | http://yarn.localhost | (Sin login) | (Sin login) | Gestión y reparto de memoria RAM. |
| **Apache Spark** | http://spark.localhost | (Sin login) | (Sin login) | Procesamiento de datos (3 Workers). |
| **Kafbat UI** | http://kafka.localhost | (Sin login) | (Sin login) | Gestión de Topics y mensajes de sensores. |
| **Prometheus** | http://prometheus.localhost | (Sin login) | (Sin login) | Extracción de métricas vitales (CPU, RAM). |
| **Grafana** | http://grafana.localhost | `admin` | `admin` | Panel de control técnico y monitorización. |
| **Apache NiFi** | https://localhost:8443/nifi | `admin` | `adminadmin12345` | Ingesta de datos IoT (Investigación Propia). |
| **Portainer** | http://portainer.localhost | (Definido por usuario) | (Definido por usuario) | Gestión y visión general de contenedores. |
| **InfluxDB** | http://localhost:8086 | `admin` | `adminadmin12345` | Base de datos de series temporales para Grafana. |

---

### 3.3. Justificación Técnica: Acceso Seguro a Apache NiFi

Apache NiFi se ha configurado de forma singular debido a sus requerimientos de seguridad nativos:

1.  **Seguridad por Defecto:** Desde la versión 1.14+, NiFi obliga al uso de **HTTPS con cifrado TLS** para proteger flujos de datos sensibles y evitar ataques *Man-in-the-Middle*.
2.  **Aislamiento de Puerto:** Se ha expuesto a través del puerto **8443**, separando el tráfico administrativo (puerto 80) de la orquestación IoT.
3.  **Autenticación:** Implementa un sistema de *Single User Auth* con tokens de sesión cifrados inyectados mediante variables de entorno en Docker.

### 3.4. Orquestación con Portainer

A través de **Portainer**, se confirma el estado 'Running' de los 32 contenedores activos. El entorno garantiza la persistencia mediante volúmenes dedicados y el aislamiento total gracias a la red `oiem-network`, permitiendo que el stack de O.I.E.M. conviva con otros entornos de desarrollo sin conflictos.

<img width="841" height="451" alt="image" src="https://github.com/user-attachments/assets/89901110-5cce-4784-8d0f-fa38999cd279" />

<img width="940" height="425" alt="image" src="https://github.com/user-attachments/assets/b335323f-9fdc-40ca-8793-b42f2cfe3e77" />

<img width="862" height="419" alt="image" src="https://github.com/user-attachments/assets/acfb1e7b-8da6-4fbb-9f4e-e4a5985fc884" />

<img width="862" height="422" alt="image" src="https://github.com/user-attachments/assets/1d4d8e53-9713-4cb8-9c32-5493088cec65" />

<img width="848" height="387" alt="image" src="https://github.com/user-attachments/assets/c1969a55-4ad0-4291-9dd7-8ae707ae3316" />

<img width="823" height="534" alt="image" src="https://github.com/user-attachments/assets/f79db16a-a6ea-492d-a93f-04810ffa47eb" />

<img width="774" height="370" alt="image" src="https://github.com/user-attachments/assets/8e5bd337-7b7a-46c9-bc54-e206ec5b193f" />

<img width="940" height="471" alt="image" src="https://github.com/user-attachments/assets/8bfeeca3-4fa7-46bf-b8fe-d94c34187990" />

En esta vista se observa el despliegue del stack tecnológico del proyecto O.I.E.M. conviviendo con el entorno de clase. Se han orquestado un total de 32 contenedores activos, garantizando el aislamiento mediante el direccionamiento de red oiem-network y la persistencia de datos a través de volúmenes dedicados. Se confirma el estado ‘Running’ de los servicios críticos de ingesta (Kafka), procesamiento (Spark), almacenamiento (Hadoop) y orquestación (NiFi).


## 4. Ingesta de Datos IoT en Tiempo Real con Apache NiFi

### 4.1. Arquitectura de Red y Persistencia en Docker
Para habilitar la comunicación entre el simulador IoT (Windows) y Apache NiFi (Docker), se mapeó el puerto **8081 externo** al **8080 interno** del contenedor. Además, se implementaron **Volúmenes Nativos de Docker** (nomenclatura `oiem_nifi_*`) para persistir la configuración, el estado y los repositorios de flujo, garantizando la resiliencia ante reinicios.

### 4.2. Configuración del Procesador de Recepción (ListenHTTP)
El punto de entrada de la telemetría es el procesador **ListenHTTP**, configurado como un servidor web embebido que escucha en el puerto 8080 bajo la ruta `/contentListener`. Se validó la ingesta sin pérdida de paquetes (0% de caída) mediante el uso temporal de colas de retención y embudos (*Funnels*) para inspeccionar los *FlowFiles* en tiempo real, que han sido eliminados para la presentación final del proyecto.

<img width="829" height="485" alt="image" src="https://github.com/user-attachments/assets/80a0307a-49ca-4a1b-ab5f-d17d18cb8dea" />

<img width="844" height="408" alt="image" src="https://github.com/user-attachments/assets/258f5453-1645-4410-9ef9-c48e064d2d17" />


### 4.3. Evolución del Simulador IoT: Limpieza y Resiliencia (Chaos Engineering)
El script en Python que simula la red de sensores se ha optimizado bajo dos reglas clave:
* **Limpieza de origen:** Las métricas discretas, como el conteo de personas, se envían siempre como números enteros.
* **Inyección de Caos:** Se ha programado una **probabilidad de fallo del 5%** que inyecta aleatoriamente "datos sucios", como valores nulos, rangos anómalos (ej. -9999.99) y errores de tipado (`ERR_SENSOR_FAIL`).
* **Tolerancia a fallos:** Esta configuración pone a prueba la resiliencia del sistema; NiFi detecta estos errores mediante `RouteOnAttribute` y los desvía a una relación de *Failure* para auditoría o descarte en un topic secundario.

<img width="819" height="473" alt="image" src="https://github.com/user-attachments/assets/2e6a7bc6-2a7c-4617-a478-7d7643a5937f" />

### 4.4. Implementación del Procesador EvaluateJsonPath
Tras la ingesta de los paquetes JSON, se utiliza el procesador **EvaluateJsonPath** para deserializar los datos y convertir el contenido del JSON en **atributos (metadatos) del FlowFile**.

<img width="907" height="454" alt="image" src="https://github.com/user-attachments/assets/6a582df7-cdcf-4b7e-8ffa-3705fed9faf9" />

### 4.5. Configuración de Atributos y JSONPath
La configuración del procesador sigue estos criterios técnicos:
* **Destination:** Se utiliza `flowfile-attribute` para que el contenido original del JSON permanezca intacto mientras se generan etiquetas externas.
* **Mapeo de variables:** Se han definido rutas JSONPath para capturar campos críticos: `sensor_valor` (`$.valor`) y `sensor_unidad` (`$.unidad`).

<img width="774" height="368" alt="image" src="https://github.com/user-attachments/assets/94fe4d27-5111-4e24-af31-793709d29f12" />

### 4.6. Gestión de Relaciones y Flujo de Datos
* **Failure / Unmatched:** Configurados como *Terminated* para evitar bloqueos en el flujo ante formatos inesperados.
* **Matched:** Conectado a un embudo de inspección, activándose cuando el procesador identifica correctamente los campos definidos.

<img width="767" height="371" alt="image" src="https://github.com/user-attachments/assets/c3f07318-1557-4170-957e-0f06cd057ee5" />

### 4.7. Verificación de Metadatos
Se ha validado la correcta extracción inspeccionando los atributos de los *FlowFiles* en tránsito. Se confirma la existencia de las variables `sensor_valor` y `sensor_unidad` con datos reales provenientes del simulador

<img width="907" height="431" alt="image" src="https://github.com/user-attachments/assets/1bc2ecb1-1dff-4267-a706-263a7b5b9d90" />

<img width="903" height="377" alt="image" src="https://github.com/user-attachments/assets/b61881c8-db10-4bd5-9e2f-a240a95b8832" />


## 5. Integración y Distribución mediante Apache Kafka

### 5.1. Conexión NiFi-Kafka (Controller Services)
Una vez perfilados y limpios los datos en Apache NiFi, el flujo validado se ha enrutado hacia un clúster de **Apache Kafka** para su distribución y almacenamiento temporal. 

Para ello, se ha configurado el procesador `PublishKafka` haciendo uso de un **KafkaConnectionService**. Este enfoque moderno permite centralizar las credenciales y los *Bootstrap Servers* (`kafka-broker-1-oiem:9092`), garantizando una conexión segura, eficiente y reutilizable para futuros flujos de datos.


### 5.2. Tópics y Particionado
Los datos limpios se publican en el topic **`telemetria-limpia`**, el cual ha sido previamente aprovisionado mediante **Infraestructura como Código (IaC)**. 

Este topic cuenta con las siguientes características técnicas:
* **Particiones:** 3 particiones para permitir un consumo paralelo y escalable.
* **Factor de Replicación:** 2, lo que garantiza la alta disponibilidad del sistema frente a posibles caídas de nodos.

La validación a través de **Kafbat UI** confirma la correcta persistencia de los mensajes en tiempo real, finalizando con éxito la capa de ingesta del sistema **O.I.E.M.** y preparando el terreno para el análisis en la siguiente fase del proyecto.

<img width="905" height="439" alt="image" src="https://github.com/user-attachments/assets/8b71eac8-4c0b-4239-b84b-d2fee7353d97" />


Aquí tienes el **Tema 6** adaptado a Markdown. He puesto especial cuidado en resaltar los comandos de Docker en bloques de código independientes para que tu profesor pueda copiarlos y pegarlos fácilmente.

---

## 6. Procesamiento y Analítica con Apache Spark (PySpark)

Para el motor de procesamiento del sistema O.I.E.M., se utiliza **Apache Spark 4.0.1** bajo el paradigma de **Structured Streaming** y procesamiento **Batch**. Spark actúa como el procesador central que transforma los datos en bruto de Kafka en conocimiento accionable para el ayuntamiento.

### 6.1. Infraestructura del Clúster
El despliegue se basa en un clúster distribuido real ejecutándose en contenedores Docker:
* **`spark-master-oiem`**: El nodo maestro encargado de la orquestación.
* **`spark-worker-1/2/3-oiem`**: Tres nodos trabajadores listos para procesar datos en paralelo.
* **`spark-connect-oiem`**: Pasarela moderna para conexiones externas.


### 6.2. Procesamiento ETL en Tiempo Real (Streaming)
Spark se suscribe al topic `telemetria-limpia` de Kafka, tratando el flujo como una tabla infinita que crece continuamente. Durante este proceso, se aplica un esquema estructurado estricto (**StructType**) para garantizar la integridad de los datos.

**Transformaciones clave en tiempo real:**
* **Cálculo Económico (`gasto_euros`)**: Se multiplica el consumo eléctrico ($kWh$) por el coste unitario del edificio para que el análisis sea financiero.
* **Categorización de Alertas (`estado_sensor`)**: Clasificación automática en "NORMAL", "ALTO" o "CRÍTICO" según umbrales predefinidos.
* **Enriquecimiento Temporal**: Desglose del *timestamp* en columnas de `fecha`, `hora_del_dia` y `dia_semana` para facilitar comparaciones.

<img width="998" height="537" alt="image" src="https://github.com/user-attachments/assets/075e7d26-8c69-4634-9acd-8e98d49d0760" />

### 6.3. Procesamiento Batch y Capa Gold (Business Intelligence)
Para la explotación analítica profunda, se ha desarrollado un proceso Batch (`spark_batch.py`) que genera la **Capa Gold** del Data Lake.

<img width="455" height="236" alt="image" src="https://github.com/user-attachments/assets/96b9854f-b944-43df-852e-286c6ba2cda2" />

Para los propósitos de esta Prueba de Concepto (PoC) académica, la ingesta en tiempo real (Kafka/NiFi) se mantiene en ejecución continua, mientras que el procesamiento Batch (Spark) se lanza bajo demanda mediante un script de ejecución local (.bat). Esto permite una depuración controlada y la visualización paso a paso del pipeline de datos durante la defensa del proyecto.

**Evolución hacia un entorno de Producción:**
En un despliegue real para el Ayuntamiento, este flujo no requeriría intervención manual. La arquitectura está diseñada para integrarse con un orquestador de tareas de grado empresarial, siendo Apache Airflow el estándar propuesto.

**Fases del proceso Gold:**
1.  **Lectura Histórica**: Extracción de archivos comprimidos en formato **Parquet** desde la capa Silver de HDFS.
2.  **Agregación**: Cruce de telemetría con los metadatos de los edificios (`espacios_montilla.csv`).
3.  **KPI Estratégico**: Cálculo del **Índice de Derroche Energético** mediante la fórmula:

<img width="326" height="74" alt="image" src="https://github.com/user-attachments/assets/0bde30d6-2546-49c1-ba42-3078a7b04484" />

5.  **Persistencia**: El resultado se consolida diariamente en `/datalake/gold/resumen_diario` para su visualización en Grafana.

## 🚀 Instrucciones de Ejecución

A continuación, se detallan los comandos necesarios para desplegar y ejecutar los trabajos de Spark en el clúster Docker.

### A. Ejecución del Proceso Streaming
Este proceso requiere inyectar las dependencias de conexión con Kafka.

```bash
# 1. Copiar el script al contenedor maestro
docker cp spark_streaming.py spark-master-oiem:/opt/spark/spark_streaming.py

# 2. Lanzar el trabajo al clúster (incluye paquete de Kafka)
docker exec -it spark-master-oiem /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 /opt/spark/spark_streaming.py
```

### B. Ejecución del Proceso Batch (Capa Gold)
Este proceso requiere el catálogo de espacios y el script de agregación.

```bash
# 1. Copiar el Catálogo de Espacios
docker cp espacios_montilla.csv spark-master-oiem:/opt/spark/espacios_montilla.csv
docker cp espacios_montilla.csv spark-worker-1-oiem:/opt/spark/espacios_montilla.csv

# 2. Copiar el script de Batch
docker cp spark_batch.py spark-master-oiem:/opt/spark/spark_batch.py

# 3. Lanzando calculo de Indice de Derroche e Inyeccion en PostgreSQL
docker exec -it spark-master-oiem /opt/spark/bin/spark-submit --packages org.postgresql:postgresql:42.6.0 /opt/spark/spark_batch.py
```

## 7. Almacenamiento en HDFS

Para la persistencia de datos a largo plazo, se ha configurado Apache Spark para que escriba la telemetría procesada directamente en el sistema de archivos distribuido de Hadoop (**HDFS**). En esta fase se han aplicado estándares de la industria para optimizar el rendimiento y la escalabilidad del Data Lake.

### 7.1. Estándares de Almacenamiento Aplicados

* **Formato Parquet:** Se ha sustituido el uso de JSON/CSV por Parquet, un formato de almacenamiento por columnas y comprimido. Es ideal para herramientas de **Business Intelligence**, ya que permite realizar búsquedas y agregaciones de forma ultrarrápida.
* **Particionado Dinámico:** Spark crea automáticamente una estructura de carpetas basada en la columna `fecha` extraída durante el proceso ETL. Esto permite que las consultas posteriores solo lean los directorios necesarios, ahorrando recursos de computación.
* **Mecanismo de Trigger:** Para evitar el problema de los "archivos pequeños" (*small files problem*), se ha configurado un disparador temporal para acumular datos en memoria y escribirlos en un único archivo cada 15 segundos:
    ```
    .trigger(processingTime="15 seconds")
    ``` 

<img width="959" height="487" alt="image" src="https://github.com/user-attachments/assets/081f346b-9f52-4d27-8dca-df310c5121f2" />

<img width="987" height="508" alt="image" src="https://github.com/user-attachments/assets/3243ebab-d3ce-4066-b43d-8aede0cbbfaa" />

En la captura hay dos columnas clave:

* **La columna Size (El tamaño real):** Los archivos ocupan 4.48 KB, 4.55 KB, 6.35 KB, etc. Esto es gracias a que Spark los está guardando en formato Parquet y, además, los está comprimiendo (el nombre del archivo, pone .snappy.parquet, Snappy es un algoritmo de compresión ultra-eficiente).
* **La columna Block Size (El bloque de Hadoop):** Aquí es donde pone 128 MB. Este no es el tamaño del archivo, sino el tamaño del "bloque" estándar de Hadoop. HDFS controla la capacidad lógica del bloque sea de 128 MB, solo se están ocupando los 4.48 KB reales. El número 128 MB es solo el límite que usa Hadoop para saber cuándo tiene que "cerrar" ese bloque y abrir un nuevo bloque de datos.


## 8. Cumplimiento Normativo HDFS: MapReduce vs Apache Spark

El ecosistema **O.I.E.M.** está construido sobre la base estándar de **Apache Hadoop**, lo que garantiza la compatibilidad total con el paradigma clásico de procesamiento distribuido: **MapReduce** y la gestión de recursos mediante **YARN**.

A modo de demostración y cumplimiento normativo de la arquitectura, se ha desarrollado un Job clásico de MapReduce (archivo `mr_sensores.py`). Este trabajo implementa las fases de *mapper* y *reducer* para procesar los catálogos del Data Lake y realizar un conteo distribuido de la tipología de dispositivos IoT desplegados en el municipio.

<img width="871" height="459" alt="image" src="https://github.com/user-attachments/assets/6a9089af-ddb3-459e-884d-0e2e28578ad3" />

```
python mr_sensores.py ./catalogo_sensores.csv
```

### 8.1. Justificación Arquitectónica: Por qué Spark sustituye a MapReduce en O.I.E.M.

Aunque MapReduce es funcional y robusto, para el entorno de producción de este proyecto se ha tomado la decisión estratégica de delegar todo el procesamiento ETL (Streaming y Batch) a **Apache Spark**. La justificación técnica radica en la eficiencia del modelo de gestión de memoria:

* **MapReduce (Hadoop Clásico):** Por diseño, MapReduce escribe resultados intermedios en el disco físico (HDFS) después de cada fase de mapeo y reducción. Esto genera un cuello de botella significativo debido a las operaciones de Entrada/Salida (I/O) masivas.
* **Apache Spark:** Utiliza el procesamiento **In-Memory**, manteniendo los RDDs y DataFrames en la memoria RAM. Para un proyecto IoT como O.I.E.M., donde se calculan ventanas de tiempo en tiempo real y se realizan cruces complejos (JOINs) para obtener el "Índice de Derroche Energético", Spark es hasta **100 veces más rápido** que MapReduce.

En consecuencia, MapReduce queda relegado en este proyecto como un motor de respaldo o para tareas batch de mantenimiento nocturno extremadamente pesadas, mientras que Spark asume el rol de **motor analítico principal**.

## 9. Capa de Servicio (Serving Layer): Integración Spark-PostgreSQL-Grafana

En el diseño de la arquitectura **O.I.E.M.**, se abordó un desafío técnico habitual en los ecosistemas Big Data (Arquitectura Lambda): la herramienta de Business Intelligence (**Grafana**) está optimizada para consultar bases de datos relacionales o de series temporales, pero no interactúa de forma nativa con sistemas de archivos distribuidos como **HDFS** (donde reside nuestra Capa Gold en formato Parquet).

Para solucionar esta brecha sin extraer archivos locales —lo cual rompería el paradigma distribuido—, se ha implementado una **Capa de Servicio (Serving Layer)** utilizando **PostgreSQL**.

### El flujo de datos diseñado es el siguiente:

* **Procesamiento:** Apache Spark lee el histórico masivo desde HDFS y calcula el **Índice de Derroche Energético**.
* **Inyección (JDBC):** Mediante el driver oficial de PostgreSQL integrado en la sesión de Spark, el DataFrame resultante se escribe de forma automática y distribuida en el contenedor de PostgreSQL (`postgres-oiem`) utilizando la red interna de Docker (`oiem-network`).
* **Visualización:** Grafana se conecta nativamente a PostgreSQL para consultar esta tabla consolidada, ofreciendo cuadros de mando en tiempo real con latencia de consulta milisegunda, aislando así el motor visual del motor de procesamiento pesado.

## 10. Orquestación y Despliegue en Producción

Para los propósitos de esta **Prueba de Concepto (PoC)** académica, la ingesta en tiempo real (Kafka/NiFi) se mantiene en ejecución continua, mientras que el procesamiento Batch (Spark) se lanza bajo demanda mediante un script de ejecución local (`.bat`). Esta configuración permite una depuración controlada y la visualización paso a paso del pipeline de datos durante la defensa del proyecto.

### Evolución hacia un entorno de Producción
En un despliegue real para el Ayuntamiento de Montilla, este flujo no requeriría intervención manual. La arquitectura está diseñada para integrarse con un orquestador de tareas de grado empresarial, siendo **Apache Airflow** el estándar propuesto. 

Airflow permitiría definir un **Grafo Acíclico Dirigido (DAG)** que, de forma automatizada, realizaría las siguientes tareas:
* **Ejecución Programada:** Lanzar el Job de Spark automáticamente cada madrugada (ej. 02:00 AM).
* **Verificación de Integridad:** Comprobar la correcta escritura de los datos en PostgreSQL tras el procesamiento.
* **Gestión de Errores:** Administrar alertas y reintentos automáticos en caso de fallos en la red o caída de nodos en el clúster.


## 11. Visualización y Business Intelligence con Grafana

La capa de visualización del proyecto **O.I.E.M.** se materializa en **Grafana**, la herramienta de observabilidad y Business Intelligence seleccionada para transformar los flujos de datos procesados en conocimiento accionable para el Ayuntamiento de Montilla. 

Se han diseñado y desplegado **6 dashboards** complementarios que abarcan desde la capa de negocio hasta la capa de infraestructura profunda. Estos cubren el contexto meteorológico externo del municipio y el estado operativo en tiempo real de los **14 espacios municipales** monitorizados.

### 11.1. Dashboard Principal: Smart City BI — Ayuntamiento de Montilla

Este es el cuadro de mando central o "Dashboard Operativo", diseñado para ofrecer una visión panorámica y en tiempo real del estado del municipio. Su arquitectura visual está dividida en los 3 pilares estratégicos definidos para la Smart City:

* **Pilar 1 - Eficiencia Energética y Ahorro Económico:** Muestra la **Huella de Carbono Emitida (kg CO₂)**, el consumo eléctrico total y el coste estimado en euros. Incluye además cruces gráficos de consumo eléctrico frente a la temperatura interior de los edificios.
* **Pilar 2 - Seguridad y Mantenimiento Predictivo:** Agrupa la telemetría de sensores críticos, mostrando detecciones de **humo activas**, alertas de **inundación** y control de **presencia fuera de horario (PIR)**. Asimismo, monitoriza la infraestructura del propio clúster (temperatura en Sala RACK y niveles de ruido).
* **Pilar 3 - Optimización de Recursos Humanos y Turismo:** Despliega métricas de afluencia en tiempo real y estadísticas de visitantes turísticos (Castillo, Museos, Oficina de Turismo). Incluye un **mapa de calor** para identificar los recintos más transitados y optimizar las rutas de limpieza.

**Valor de Negocio:** Permite la toma de decisiones ágil y centralizada, transformando datos brutos de decenas de sensores en información procesable sobre consumo, seguridad y aforo.

<img width="1091" height="543" alt="image" src="https://github.com/user-attachments/assets/5a4800f6-67c5-43fa-9810-f96baed0ff02" />


### 11.2. Dashboard Analítico: Índice de Derroche Energético

Este panel está enfocado puramente en la analítica de eficiencia y se alimenta directamente de la base de datos relacional **PostgreSQL**, actuando esta como **Serving Layer** (Capa de Servicio).

* **Arquitectura de Datos (Procesamiento Batch):** A diferencia de los paneles en tiempo real de InfluxDB, la información de este dashboard no fluye directamente desde los sensores a la pantalla. Los datos se generan a través de un trabajo de procesamiento estructurado en **Batch** (ejecutado por Apache Spark). Este proceso programado lee la telemetría acumulada, calcula matemáticamente el **"Índice de Derroche"** (cruzando el consumo eléctrico contra la afluencia real de personas o el horario) y vuelca el resultado final en PostgreSQL. Por tanto, la visualización en Grafana requiere que este job haya sido ejecutado previamente para mostrar la auditoría del día anterior.
* **Métricas Clave:** Presenta un ranking ordenado de los edificios municipales basándose en su "Índice de Derroche", mostrando tanto un gráfico de barras comparativo como la evolución temporal de este índice para cada instalación.
* **Valor de Negocio:** Permite al Ayuntamiento auditar sus instalaciones de forma inteligente, identificando qué edificios presentan peores hábitos de consumo (como luces encendidas o climatización en recintos vacíos) independientemente del tamaño del edificio. Esto es vital para priorizar las futuras auditorías e inversiones energéticas donde el retorno sea mayor.

<img width="1091" height="523" alt="image" src="https://github.com/user-attachments/assets/1f113971-6b0e-4179-b65e-eb8200508007" />

### 11.3. Dashboard Ambiental: Tiempo en Montilla (Open-Meteo Live)

Este cuadro de mando actúa como el contexto medioambiental de la ciudad, consumiendo datos en tiempo real de la **API de Open-Meteo**.

* **Métricas Clave:** Monitoriza variables críticas como la temperatura exterior, sensación térmica, humedad relativa, cobertura nubosa, milímetros de precipitación, velocidad y ráfagas del viento, índice UV y energía potencial convectiva (CAPE).
* **Valor Técnico:** Es fundamental para alimentar los modelos predictivos y justificar el comportamiento de los algoritmos de simulación. Por ejemplo, permite automatizar el incremento de iluminación artificial en días con alta cobertura nubosa o el ajuste de aforos ante avisos por precipitación.

<img width="1091" height="548" alt="image" src="https://github.com/user-attachments/assets/3757306b-5df2-46c9-838c-03f13798c910" />

### 11.4. Dashboard de Infraestructura: Observabilidad Apache Kafka (KRaft)

Diseñado para el equipo de Ingeniería de Datos, este panel monitoriza la salud de la capa de mensajería y *buffering* del proyecto.

* **Métricas Clave:** Controla los *Active Brokers* y *Active Controllers* para asegurar la alta disponibilidad del clúster. Monitoriza el *Throughput* global (Bytes in/out), el número de mensajes entrantes por segundo y vigila alertas críticas como las particiones *Offline* o sub-replicadas.
* **Valor Técnico:** Su métrica estrella es el **"Retraso de los Consumidores (Consumer Lag)"**, que permite detectar si el motor de procesamiento (Spark) se está quedando atrás respecto a la velocidad de ingesta de los sensores, evitando cuellos de botella.

<img width="1091" height="501" alt="image" src="https://github.com/user-attachments/assets/53d6f027-0346-4feb-a74a-c50bf067f417" />

### 11.5. Dashboard de Infraestructura: Observabilidad Apache Spark

Monitoriza el rendimiento del motor de procesamiento distribuido (**Capa Compute**).

* **Métricas Clave:** Muestra el número de *Workers* activos enviando *heartbeats*, el total de núcleos de CPU (*Cores*) consumidos a nivel global y la RAM reservada por los ejecutores.
* **Valor Técnico:** Incluye gráficas de **"Uso de CPU y RAM por Worker"**, lo cual es indispensable para detectar problemas de **Data Skew** (desbalanceo de datos) o verificar si un nodo específico está asumiendo más carga que el resto.

<img width="1091" height="535" alt="image" src="https://github.com/user-attachments/assets/7b20f719-8bfe-4906-bfa7-145d0b606f23" />

### 11.6. Dashboard de Infraestructura: Observabilidad Hadoop HDFS

Supervisa la capa de almacenamiento persistente o **Data Lake** (Capa Cold/Batch).

* **Métricas Clave:** Vigila la salud de los **DataNodes**, el estado del **Secondary NameNode** (vital para los Checkpoints) y alerta sobre posibles "Bloques Perdidos" que implicarían corrupción de datos. También visualiza la capacidad total usada del **HDFS** y la evolución de los metadatos (ficheros y bloques).
* **Valor Técnico:** Garantiza la integridad a largo plazo del histórico de la Smart City, asegurando que la memoria **JVM** de los nodos de datos y el espacio en disco operan dentro de márgenes seguros para el futuro entrenamiento de algoritmos de **Inteligencia Artificial**.

<img width="1091" height="557" alt="image" src="https://github.com/user-attachments/assets/8a02ce02-3640-410a-a61b-e8528439b246" />

### 11.7. Dashboard Estratégico: Análisis Histórico Energético y Climático

Este cuadro de mando representa la cúspide analítica del proyecto **O.I.E.M.**, alejándose de la monitorización en tiempo real para centrarse en el **"Cold Data"** y la inteligencia de negocio a largo plazo (**Business Intelligence puro**). Está diseñado específicamente para la gerencia y la alcaldía.

* **Estructura Analítica:** El cuadro de mando está compuesto por una **"Trinidad Temporal"**, dividiendo el análisis en tres paneles interconectados que muestran la misma información con distinta granularidad: Evolución Mensual (macrotendencia global), Evolución Semanal y Evolución Diaria (detalle granular).
* **Métricas Clave:** Cruza el **Consumo Eléctrico General** de la ciudad (representado en bloques/barras acumulativas) contra la **Temperatura Ambiente** exterior (representada mediante una línea de tendencia continua superpuesta).
* **Valor de Negocio:** Permite a la administración pública responder a preguntas estratégicas basadas en el histórico. Ayuda a visualizar el impacto de la estacionalidad (ej. cómo las olas de calor disparan el gasto en climatización). Es la herramienta definitiva para justificar presupuestos anuales, anticipar facturas eléctricas y medir el éxito de las políticas de ahorro energético.
* **Valor Técnico:** A nivel de arquitectura, este panel demuestra la potencia del lenguaje **Flux de InfluxDB**, utilizando funciones avanzadas de agrupación temporal (`aggregateWindow` con parámetros de `1mo`, `1w` y `1d`). Además, en Grafana se emplean técnicas de **Overrides** (Anulaciones) para combinar diferentes representaciones visuales (Líneas y Barras) sobre un **doble eje Y independiente**, permitiendo comparar métricas con escalas dispares (Celsius frente a kWh).

<img width="1091" height="554" alt="image" src="https://github.com/user-attachments/assets/e39ec482-cfe7-46ac-ace8-6ed5064ab6fa" />

## 12. Developer Portal: Centro de Mando O.I.E.M.

Para unificar el acceso a la extensa infraestructura desplegada y mejorar la **Developer Experience (DX)**, se ha diseñado y programado un portal web estático que actúa como punto de entrada centralizado a todo el ecosistema de la Smart City.

### Arquitectura y Diseño
El portal es una **"Landing Page de Infraestructura"** construida en un único archivo (**HTML5 y CSS3 nativo**). Presenta un diseño moderno en modo oscuro (*dark mode*), es completamente responsivo y no utiliza dependencias externas pesadas, garantizando una carga instantánea.

### Funcionalidad
Actúa como un **índice interactivo** que mapea y redirige el tráfico hacia los distintos puertos expuestos por el proxy **Traefik** y los contenedores Docker locales. Desde este Centro de Mando, el equipo de ingeniería puede acceder con un solo clic a las diferentes capas del sistema:

* **Capa de Orquestación e Ingesta:** Traefik (Proxy) y Apache NiFi.
* **Capa de Mensajería y Procesamiento:** Kafbat UI (Broker) y Apache Spark (Workers).
* **Capa de Almacenamiento:** Hadoop NameNode, Hadoop YARN e InfluxDB.
* **Capa de Observabilidad:** Grafana, Prometheus y Portainer.

### Valor Técnico y Operativo
Este portal elimina la **fricción operativa** de tener que memorizar o gestionar marcadores para más de 10 puertos diferentes (ej. 8089, 8443, 8086, etc.). Centraliza la administración del clúster y profesionaliza la entrega del proyecto al ofrecer una interfaz unificada de gestión.

## 13. Videos demostrativos del proceso.

### Despliegue de la estructura en Docker Compose

https://github.com/user-attachments/assets/4de80d79-b55d-477f-8575-f6afe5b69751

### Ingesta de datos y preprocesamiento

https://github.com/user-attachments/assets/847f0066-cb5b-4b0a-adc2-29589023d7e6

### Representación en Grafana 

https://github.com/user-attachments/assets/82a2d45c-93a2-4045-87c7-03b59ca51a33

### Trabajo en batch para nuevo cálculo de BI

https://github.com/user-attachments/assets/dfa9ab54-147f-4909-bd36-594fe7ee88c4

### Web de acceso a la infraestructura

https://github.com/user-attachments/assets/f980c3db-44d0-4c38-841e-b1950b4fdb18

---

### Preparación del Entorno Python (Simulador):
* Antes de arrancar el simulador de sensores, es necesario instalar las dependencias de Python. Se recomienda usar un entorno virtual (venv).
  ```
  pip install -r requirements.txt
  ```
  
* Descargar Plugins y Datos de Configuración (.jar)

¡Importante! Para mantener el repositorio ligero y seguir las buenas prácticas de Git, los binarios pesados (como los conectores .jar de Kafka Connect y los datos de estado de NiFi) se alojan externamente.

Descargar Paquete de Plugins y Volúmenes https://drive.google.com/file/d/1aGgqbg_xI_xSqYf8Pg9V8Iq5x9ahi3s5/view?usp=sharing

Instrucción: Descarga el archivo, descomprímelo y coloca las carpetas (kafka_connect_plugins, monitoring y nifi_data) directamente en la carpeta 01_Infraestructura

<img width="233" height="94" alt="image" src="https://github.com/user-attachments/assets/d1d3fad5-88e3-4382-9d54-c0396ec36a2d" />

* Levantar la Infraestructura

Navega a la carpeta de infraestructura y levanta los 32 contenedores en segundo plano:
```
cd 01_Infraestructura
docker-compose up -d
```




