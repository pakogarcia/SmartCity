import pandas as pd
import requests
import time
import random
from datetime import datetime
from prometheus_client import start_http_server, Gauge

# ==========================================
# CONFIGURACIÓN DE ENTORNO
# ==========================================
CARPETA_DATOS = "../02_Datos"
URL_NIFI = "http://127.0.0.1:8081/contentListener"
LAT_MONTILLA = 37.5865
LON_MONTILLA = -4.6392

METRICA_TEMP    = Gauge('montilla_clima_temperatura', 'Temperatura exterior de Montilla')
METRICA_VIENTO  = Gauge('montilla_clima_viento', 'Velocidad del viento')
METRICA_LLUVIA  = Gauge('montilla_clima_lluvia', 'Precipitación actual')

data_buffer = []

# ==========================================
# GESTIÓN DEL CLIMA (API REAL)
# ==========================================
def obtener_clima_completo():
    """Consulta variables climáticas que influyen en el comportamiento del edificio."""
    try:
        url = (f"https://api.open-meteo.com/v1/forecast?latitude={LAT_MONTILLA}&longitude={LON_MONTILLA}"
               f"&current_weather=true&hourly=cloudcover,precipitation&timezone=auto")
        res = requests.get(url, timeout=5).json()
        current = res["current_weather"]
        return {
            "temp_ext": current["temperature"],
            "viento":   current["windspeed"],
            "es_de_dia": current["is_day"],
            "nubes":    res["hourly"]["cloudcover"][0],
            "lluvia":   res["hourly"]["precipitation"][0]
        }
    except Exception as e:
        print(f"Fallo API Clima: {e}. Usando valores neutros.")
        return {"temp_ext": 22.0, "viento": 0, "es_de_dia": 1, "nubes": 0, "lluvia": 0}

# ==========================================
# LÓGICA DE NEGOCIO (SIMULACIÓN INTELIGENTE)
# ==========================================
def generar_valor_bi(sensor, espacio, clima):
    """Genera telemetría basada en horario, tipo de sensor y clima."""
    ahora   = datetime.now().strftime("%H:%M")
    abierto = espacio['HORA_APERTURA'] <= ahora <= espacio['HORA_CIERRE']
    tipo    = sensor['TIPO_SENSOR']
    unidad  = sensor['UNIDAD_MEDIDA']  

    es_cpd = (espacio['ID_ESPACIO'] == 'LOC_014') or ("CPD" in str(espacio['SERVICIO']).upper()) or ("RACK" in str(espacio['SERVICIO']).upper())

    # 0. TERMOHIGRÓMETRO (Celsius_Humedad) 
    #    Transmite solo la temperatura para mantener el esquema DoubleType en Spark.
    if unidad == "Celsius_Humedad":
        return round(random.uniform(10.0, 35.0), 2)

    # 1. PRESENCIA Y AFORO
    elif "Personas" in tipo or "Aforo" in tipo or "PIR" in tipo:
        if es_cpd:
            return random.choices([0, 1, 2], weights=[0.98, 0.015, 0.005])[0]
        if not abierto:
            return 0
        factor_clima = 0.6 if (clima['lluvia'] > 0 and "Museo" in str(espacio.get('TIPO_EDIFICIO', ''))) else 1.0
        return random.randint(1, int(espacio['AFORO_MAXIMO'] * factor_clima))

    # 2. TEMPERATURA
    elif "Temperatura" in tipo or "Celsius" in tipo:
        if es_cpd:
            return round(random.uniform(19.0, 21.0), 1)
        base_temp = 23.0 if abierto else (clima['temp_ext'] + 2)
        return round(base_temp + random.uniform(-1, 1), 1)

    # 3. CONSUMO ELÉCTRICO
    elif "Consumo_Electrico" in tipo:
        if es_cpd:
            return round(random.uniform(6.0, 8.0), 3) 
        base = 3.5 if abierto else 0.15
        if clima['nubes'] > 60 or clima['temp_ext'] < 15 or clima['temp_ext'] > 30:
            base *= 1.5
        return round(base + random.uniform(-0.1, 0.3), 3)

    # 4. ILUMINACIÓN
    elif "Luminosidad" in tipo or "Lux" in tipo:
        if not clima['es_de_dia']: return random.randint(5, 15)
        if clima['nubes'] > 75:    return random.randint(150, 300)
        return random.randint(700, 1000)

    # 5. SEGURIDAD Y MANTENIMIENTO
    elif "Humo" in tipo or "Inundacion" in tipo or "Apertura_Puerta" in tipo:
        return 1 if random.random() < 0.002 else 0

    # 6. CALIDAD DEL AIRE
    elif "CO2" in tipo:
        if es_cpd:
            return random.randint(380, 410)
        return random.randint(500, 950) if abierto else random.randint(380, 420)

    return round(random.uniform(10, 20), 2)

# ==========================================
# COMUNICACIÓN Y BUFFERING
# ==========================================
def enviar_a_nifi(payload):
    """Envía el JSON a NiFi con visualización en consola, limpieza y simulación de errores."""
    global data_buffer

    # 1. LIMPIEZA: enteros para unidad Personas
    if payload.get('unidad') == 'Personas':
        payload['valor'] = int(round(float(payload['valor'])))

    # 2. INYECCIÓN DE CAOS (5%)
    if random.random() < 0.05:
        tipo_error = random.choice(["nulo", "extremo", "texto"])
        if tipo_error == "nulo":
            payload['valor'] = None
            payload['unidad'] = "ERROR_NULO"
        elif tipo_error == "extremo":
            payload['valor'] = -9999.99
            payload['unidad'] = "ERROR_RANGO"
        elif tipo_error == "texto":
            payload['valor'] = "ERR_SENSOR_FAIL"
            payload['unidad'] = "ERROR_TIPO"

    print(f"[{payload['id_sensor']}] {payload['servicio'][:15]}... -> {payload['valor']} {payload['unidad']}")

    try:
        res = requests.post(URL_NIFI, json=payload, timeout=2)
        if res.status_code == 200:
            if data_buffer:
                print(f"Conexión recuperada. Vaciando {len(data_buffer)} mensajes...")
                while data_buffer:
                    old_payload = data_buffer.pop(0)
                    try:
                        requests.post(URL_NIFI, json=old_payload, timeout=1)
                    except:
                        data_buffer.insert(0, old_payload)
                        break
            return True
        else:
            # FIX #3: NiFi responde pero con error HTTP (404, 500…)
            print(f"ERROR HTTP {res.status_code}: NiFi rechazó el mensaje. Añadiendo al buffer.")
            data_buffer.append(payload)
            return False
    except:
        data_buffer.append(payload)
        print(f"ERROR DE ENVÍO: NiFi no escucha. Buffer acumulado: {len(data_buffer)}")
        return False

# ==========================================
# BUCLE PRINCIPAL
# ==========================================
def ejecutar():
    try:
        espacios = pd.read_csv(f"{CARPETA_DATOS}/espacios_montilla.csv", sep=";")
        sensores = pd.read_csv(f"{CARPETA_DATOS}/catalogo_sensores.csv", sep=";")
    except Exception as e:
        print(f"Error fatal: No se encuentran los CSVs en {CARPETA_DATOS}: {e}")
        return

    print("--- SISTEMA O.I.E.M. INICIADO ---")
    segundos_transcurridos = 0

    clima = obtener_clima_completo()

    # FIX #5: inicializar métricas Prometheus desde el arranque
    METRICA_TEMP.set(clima['temp_ext'])
    METRICA_VIENTO.set(clima['viento'])
    METRICA_LLUVIA.set(clima['lluvia'])

    start_http_server(8000)
    print("--- Servidor de métricas Prometheus arrancado en el puerto 8000 ---")

    while True:
        if segundos_transcurridos > 0 and segundos_transcurridos % 1800 == 0:
            clima = obtener_clima_completo()
            print("Datos del clima actualizados.")
            METRICA_TEMP.set(clima['temp_ext'])
            METRICA_VIENTO.set(clima['viento'])
            METRICA_LLUVIA.set(clima['lluvia'])

        for _, sensor in sensores.iterrows():
            frecuencia = int(sensor['FRECUENCIA_ENVIO_SEG'])

            # FIX #4: sensores de alta frecuencia (<=5s) disparan siempre
            if frecuencia <= 5 or segundos_transcurridos % frecuencia == 0:
                espacio = espacios[espacios['ID_ESPACIO'] == sensor['ID_ESPACIO']].iloc[0]
                valor   = generar_valor_bi(sensor, espacio, clima)

                payload = {
                    "timestamp":     datetime.now().isoformat(),
                    "id_sensor":     sensor['ID_SENSOR'],
                    "id_espacio":    espacio['ID_ESPACIO'],
                    "servicio":      espacio['SERVICIO'],
                    "tipo_sensor":   sensor['TIPO_SENSOR'],
                    "valor":         valor,
                    "unidad":        sensor['UNIDAD_MEDIDA'],
                    "categoria_bi":  sensor['CATEGORIA_BI'],
                    "costo_kwh":     espacio['COSTO_KWH'],
                    "temp_exterior": clima['temp_ext'],
                    "clima_lluvia":  clima['lluvia']
                }
                enviar_a_nifi(payload)

        time.sleep(5)
        segundos_transcurridos += 5
        if segundos_transcurridos % 30 == 0:
            print(f"{datetime.now().strftime('%H:%M:%S')} | Buffer: {len(data_buffer)}")

if __name__ == "__main__":
    ejecutar()
