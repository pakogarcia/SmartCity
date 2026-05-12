import sys
from collections import defaultdict

def mapper(archivo):
    """Fase Map: Lee línea a línea y extrae el par (Tipo_Sensor, 1)"""
    resultados = []
    try:
        with open(archivo, 'r', encoding='utf-8') as f:
            for linea in f:
                if "ID_SENSOR" not in linea: # Ignorar cabecera
                    columnas = linea.strip().split(";")
                    if len(columnas) > 1:
                        tipo_sensor = columnas[1]
                        resultados.append((tipo_sensor, 1))
    except FileNotFoundError:
        print(f"Error: No se encuentra el archivo {archivo}")
    return resultados

def reducer(datos_mapeados):
    """Fase Reduce: Agrupa y suma los valores por clave"""
    conteo_final = defaultdict(int)
    for clave, valor in datos_mapeados:
        conteo_final[clave] += valor
    return conteo_final

if __name__ == '__main__':
    print("--- INICIANDO TRABAJO MAP-REDUCE (PYTHON PURO) ---")
    
    if len(sys.argv) < 2:
        print("Uso: python mr_sensores.py <ruta_al_archivo.csv>")
        sys.exit(1)
        
    archivo_csv = sys.argv[1]
    
    # 1. Fase MAP
    datos_intermedios = mapper(archivo_csv)
    
    # 2. Fase REDUCE
    resultados = reducer(datos_intermedios)
    
    # 3. Mostrar resultados ordenados
    print("\n[RESULTADO DEL CONTEO DISTRIBUIDO]")
    print("-" * 40)
    for tipo, cantidad in sorted(resultados.items()):
        print(f"{tipo.ljust(30)} : {cantidad}")
    print("-" * 40)