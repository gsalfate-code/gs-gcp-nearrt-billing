import os
import random
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from faker import Faker
from google.cloud import bigquery

# Carga las variables definidas en .env (PROJECT_ID, DATASET_BRONZE, etc.)
load_dotenv()

# Faker con locale chileno para generar datos con contexto local
fake = Faker('es_CL')

# Referencias a BigQuery leídas desde .env — nunca hardcodeadas
PROJECT_ID     = os.getenv("BQ_PROJECT_ID") or os.getenv("PROJECT_ID")
DATASET_BRONZE = os.getenv("BQ_DATASET_BRONZE") or os.getenv("DATASET_BRONZE")
TABLE_REF      = f"{PROJECT_ID}.{DATASET_BRONZE}.cdr_raw"

# Timezone de Chile continental — usado para determinar la franja horaria Erlang
# Los timestamps de los CDR se almacenan en UTC en BigQuery
TZ_CHILE = ZoneInfo('America/Santiago')

# Comunas de origen del tráfico SALIENTE — zona oriente/centro RM
COMUNAS_SAL = [
    {"nombre": "Santiago",    "lat": -33.4489, "lon": -70.6693},
    {"nombre": "Providencia", "lat": -33.4328, "lon": -70.6189},
    {"nombre": "Las Condes",  "lat": -33.4103, "lon": -70.5680},
    {"nombre": "Vitacura",    "lat": -33.3942, "lon": -70.5771},
]

# Comunas de origen del tráfico ENTRANTE dentro de la RM (70% de los entrantes)
COMUNAS_ENT_RM = [
    {"nombre": "Maipu",        "lat": -33.5116, "lon": -70.7683, "region": "RM"},
    {"nombre": "Puente Alto",  "lat": -33.6116, "lon": -70.5752, "region": "RM"},
    {"nombre": "La Florida",   "lat": -33.5228, "lon": -70.5980, "region": "RM"},
    {"nombre": "San Bernardo", "lat": -33.5928, "lon": -70.6993, "region": "RM"},
    {"nombre": "Nunoa",        "lat": -33.4569, "lon": -70.5980, "region": "RM"},
    {"nombre": "Macul",        "lat": -33.4850, "lon": -70.5930, "region": "RM"},
]

# Comunas de origen del tráfico ENTRANTE desde otras regiones de Chile (30% de los entrantes)
COMUNAS_ENT_REG = [
    {"nombre": "Valparaiso",   "lat": -33.0458, "lon": -71.6197, "region": "Valparaiso"},
    {"nombre": "Vina del Mar", "lat": -33.0247, "lon": -71.5518, "region": "Valparaiso"},
    {"nombre": "Concepcion",   "lat": -36.8270, "lon": -73.0503, "region": "Biobio"},
    {"nombre": "Temuco",       "lat": -38.7359, "lon": -72.5904, "region": "Araucania"},
    {"nombre": "Antofagasta",  "lat": -23.6509, "lon": -70.3975, "region": "Antofagasta"},
    {"nombre": "Rancagua",     "lat": -34.1703, "lon": -70.7444, "region": "OHiggins"},
]

# Prefijos internacionales con cantidad de dígitos estándar por país
# Cubre América, Europa y Asia — los números se generan aleatoriamente
INTL_DEST_COUNTRIES = [
    {"prefix": "+54",  "digits": 10, "pais": "AR"},
    {"prefix": "+55",  "digits": 11, "pais": "BR"},
    {"prefix": "+52",  "digits": 10, "pais": "MX"},
    {"prefix": "+57",  "digits": 10, "pais": "CO"},
    {"prefix": "+51",  "digits": 9,  "pais": "PE"},
    {"prefix": "+58",  "digits": 10, "pais": "VE"},
    {"prefix": "+1",   "digits": 10, "pais": "US"},
    {"prefix": "+1",   "digits": 10, "pais": "CA"},
    {"prefix": "+44",  "digits": 10, "pais": "GB"},
    {"prefix": "+34",  "digits": 9,  "pais": "ES"},
    {"prefix": "+33",  "digits": 9,  "pais": "FR"},
    {"prefix": "+49",  "digits": 10, "pais": "DE"},
    {"prefix": "+39",  "digits": 10, "pais": "IT"},
    {"prefix": "+31",  "digits": 9,  "pais": "NL"},
    {"prefix": "+81",  "digits": 10, "pais": "JP"},
    {"prefix": "+82",  "digits": 10, "pais": "KR"},
    {"prefix": "+86",  "digits": 11, "pais": "CN"},
    {"prefix": "+91",  "digits": 10, "pais": "IN"},
    {"prefix": "+65",  "digits": 8,  "pais": "SG"},
]

# Pool de clientes B2C — 11 PREPAID, 5 POSTPAID, 2 HYBRID (60/30/10 según diseño)
B2C_POOL = [
    {"ms": "+56912301001", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56923402002", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56934503003", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56945604004", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56956705005", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56967806006", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56978907007", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56989008008", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56990109009", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56901210010", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56912311011", "plan": "PREPAID",  "seg": "B2C"},
    {"ms": "+56923412012", "plan": "POSTPAID", "seg": "B2C"},
    {"ms": "+56934513013", "plan": "POSTPAID", "seg": "B2C"},
    {"ms": "+56945614014", "plan": "POSTPAID", "seg": "B2C"},
    {"ms": "+56956715015", "plan": "POSTPAID", "seg": "B2C"},
    {"ms": "+56967816016", "plan": "POSTPAID", "seg": "B2C"},
    {"ms": "+56978917017", "plan": "HYBRID",   "seg": "B2C"},
    {"ms": "+56989018018", "plan": "HYBRID",   "seg": "B2C"},
]

# Pool de clientes B2B — 100% POSTPAID (corporativo siempre postpago)
B2B_POOL = [
    {"ms": "+56221001001", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56222002002", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56223003003", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56224004004", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56225005005", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56226006006", "plan": "POSTPAID", "seg": "B2B"},
    {"ms": "+56227007007", "plan": "POSTPAID", "seg": "B2B"},
]

# Distribución de tráfico por franja horaria — patrón Erlang telco
# Define el rango (min, max) de CDR a generar en un ciclo de 15 minutos
# B2C activo las 24 horas, B2B solo en horario laboral (8-19 L-S)
TRAFFIC_PROFILE = {
    0:  {"b2c": (1, 3),  "b2b": (0, 0)},
    1:  {"b2c": (1, 2),  "b2b": (0, 0)},
    2:  {"b2c": (0, 2),  "b2b": (0, 0)},
    3:  {"b2c": (0, 1),  "b2b": (0, 0)},
    4:  {"b2c": (0, 1),  "b2b": (0, 0)},
    5:  {"b2c": (1, 3),  "b2b": (0, 0)},
    6:  {"b2c": (2, 5),  "b2b": (0, 0)},
    7:  {"b2c": (4, 8),  "b2b": (0, 1)},
    8:  {"b2c": (6, 12), "b2b": (2, 4)},
    9:  {"b2c": (7, 13), "b2b": (3, 5)},
    10: {"b2c": (6, 11), "b2b": (2, 4)},
    11: {"b2c": (5, 10), "b2b": (2, 4)},
    12: {"b2c": (6, 11), "b2b": (2, 3)},
    13: {"b2c": (5, 10), "b2b": (2, 3)},
    14: {"b2c": (5, 9),  "b2b": (2, 4)},
    15: {"b2c": (5, 9),  "b2b": (2, 4)},
    16: {"b2c": (6, 11), "b2b": (2, 4)},
    17: {"b2c": (7, 13), "b2b": (2, 4)},
    18: {"b2c": (8, 15), "b2b": (1, 3)},
    19: {"b2c": (7, 13), "b2b": (1, 2)},
    20: {"b2c": (6, 11), "b2b": (0, 0)},
    21: {"b2c": (4, 8),  "b2b": (0, 0)},
    22: {"b2c": (3, 6),  "b2b": (0, 0)},
    23: {"b2c": (2, 4),  "b2b": (0, 0)},
}

# Tipos de evento con sus pesos de probabilidad
# VOICE domina, DATA segundo, SMS menor frecuencia
EVENT_TYPES = [
    ("VOICE", "ORIGINATING"),
    ("VOICE", "ORIGINATING"),
    ("VOICE", "TERMINATING"),
    ("DATA",  "ORIGINATING"),
    ("DATA",  "ORIGINATING"),
    ("SMS",   "ORIGINATING"),
    ("SMS",   "TERMINATING"),
]

# Estado de saldo y bolsa por cliente — se mantiene en memoria durante la ejecución
# En producción esto vendría de una tabla de estado en BigQuery
estado = {}
for c in B2C_POOL + B2B_POOL:
    estado[c["ms"]] = {
        "saldo":    random.randint(200, 3000)    if c["plan"] == "PREPAID"  else
                    random.randint(40000, 120000) if c["seg"]  == "B2B"     else
                    random.randint(5000, 20000),
        "bolsa_mb": random.randint(50, 300)      if c["plan"] == "HYBRID"   else
                    random.randint(500, 5000)     if c["plan"] == "POSTPAID" else 0,
        "plan": c["plan"],
        "seg":  c["seg"],
    }

def random_national():
    """Genera un número móvil chileno aleatorio con formato +569XXXXXXXX."""
    return "+569" + "".join([str(random.randint(0, 9)) for _ in range(8)])

def random_intl():
    """Genera un número internacional aleatorio con prefijo y dígitos del país.
    Retorna tupla (numero, codigo_pais_iso)."""
    c = random.choice(INTL_DEST_COUNTRIES)
    return c["prefix"] + "".join([str(random.randint(0, 9)) for _ in range(c["digits"])]), c["pais"]

def ent_comuna():
    """Selecciona la comuna de origen del tráfico entrante.
    70% desde RM, 30% desde otras regiones de Chile."""
    return random.choice(COMUNAS_ENT_RM) if random.random() < 0.7 else random.choice(COMUNAS_ENT_REG)

def get_cdr_count(hora):
    """Retorna la cantidad de CDR a generar en este ciclo de 15 minutos
    según el perfil de tráfico Erlang de la hora actual en Chile.

    Args:
        hora: hora del día en timezone America/Santiago (0-23)
    Returns:
        tupla (n_b2c, n_b2b) con cantidad de CDR por segmento
    """
    profile = TRAFFIC_PROFILE[hora]
    n_b2c   = random.randint(*profile["b2c"])
    n_b2b   = random.randint(*profile["b2b"])
    return n_b2c, n_b2b

def make_cdr(cliente, ts_utc):
    """Genera un registro CDR completo con nomenclatura 3GPP.

    Args:
        cliente: dict con ms, plan y seg del cliente
        ts_utc:  timestamp del evento en UTC (datetime con timezone)
    Returns:
        dict con todos los campos del schema bronze.cdr_raw
    """
    e = estado[cliente["ms"]]
    record_type, call_direction = random.choice(EVENT_TYPES)

    # Valores por defecto — se sobreescriben según el tipo de evento
    network_type             = None
    call_duration            = None
    data_volume_mb           = None
    charge_amount            = 0
    bolsa_post               = e["bolsa_mb"]
    billing_alert_code       = None
    serving_location         = None
    cell_latitude            = None
    cell_longitude           = None
    destination_location     = None
    destination_region       = None
    destination_country_code = "CL"
    calling_party_number     = cliente["ms"]
    called_party_number      = None

    if record_type == "VOICE":
        if call_direction == "ORIGINATING":
            # Tráfico saliente — siempre desde comunas RM zona oriente/centro
            co               = random.choice(COMUNAS_SAL)
            serving_location = co["nombre"]
            cell_latitude    = co["lat"]
            cell_longitude   = co["lon"]
            if random.random() < 0.15:
                # 15% de las salientes son internacionales
                num, pais                = random_intl()
                network_type             = "OFFNET"
                called_party_number      = num
                destination_country_code = pais
                destination_location     = "International"
                destination_region       = "International"
                call_duration            = random.randint(60, 600)
                charge_amount            = random.randint(250, 1400)
            else:
                # 85% nacionales — 60% ONNET, 40% OFFNET
                is_onnet             = random.random() < 0.6
                network_type         = "ONNET" if is_onnet else "OFFNET"
                called_party_number  = random_national()
                dc                   = ent_comuna()
                destination_location = dc["nombre"]
                destination_region   = dc["region"]
                call_duration        = random.randint(30, 480)
                charge_amount        = random.randint(10, 60) if is_onnet else random.randint(20, 100)
        else:
            # Tráfico entrante — origen puede ser nacional o internacional
            oc                   = ent_comuna()
            serving_location     = oc["nombre"]
            cell_latitude        = oc["lat"]
            cell_longitude       = oc["lon"]
            network_type         = "ONNET" if random.random() < 0.6 else "OFFNET"
            if random.random() < 0.1:
                # 10% de las entrantes vienen del exterior
                num, pais                = random_intl()
                calling_party_number     = num
                destination_country_code = pais
            else:
                calling_party_number = random_national()
            called_party_number  = cliente["ms"]
            dc                   = random.choice(COMUNAS_SAL)
            destination_location = dc["nombre"]
            destination_region   = "RM"
            call_duration        = random.randint(20, 360)
            charge_amount        = 0

    elif record_type == "DATA":
        # Datos móviles — siempre ORIGINATING, sin called_party_number
        co               = random.choice(COMUNAS_SAL)
        serving_location = co["nombre"]
        cell_latitude    = co["lat"]
        cell_longitude   = co["lon"]
        mb               = round(random.uniform(5, 400), 1)
        data_volume_mb   = mb

        if e["plan"] == "HYBRID":
            if e["bolsa_mb"] > 0:
                # Consume bolsa incluida — sin costo adicional
                e["bolsa_mb"]      = round(max(0, e["bolsa_mb"] - mb), 1)
                bolsa_post         = e["bolsa_mb"]
                charge_amount      = 0
                if e["bolsa_mb"] == 0:
                    billing_alert_code = "BUNDLE_EXHAUSTED"
            else:
                # Bolsa agotada — cobra tarifa premium (problema de negocio #2)
                bolsa_post         = 0
                charge_amount      = random.randint(150, 600)
                billing_alert_code = "OVERAGE_PREMIUM_RATE"
        elif e["plan"] == "POSTPAID":
            # Descuenta de bolsa incluida en el plan — sin costo adicional
            e["bolsa_mb"] = round(max(0, e["bolsa_mb"] - mb), 1)
            bolsa_post    = e["bolsa_mb"]
            charge_amount = 0
        else:
            # PREPAID paga por MB consumido
            charge_amount = random.randint(100, 400)

    else:
        # SMS — puede ser ORIGINATING o TERMINATING
        if call_direction == "ORIGINATING":
            co                   = random.choice(COMUNAS_SAL)
            serving_location     = co["nombre"]
            cell_latitude        = co["lat"]
            cell_longitude       = co["lon"]
            is_onnet             = random.random() < 0.6
            network_type         = "ONNET" if is_onnet else "OFFNET"
            called_party_number  = random_national()
            dc                   = ent_comuna()
            destination_location = dc["nombre"]
            destination_region   = dc["region"]
            charge_amount        = 10 if e["plan"] != "POSTPAID" else 0
        else:
            oc                   = ent_comuna()
            serving_location     = oc["nombre"]
            cell_latitude        = oc["lat"]
            cell_longitude       = oc["lon"]
            network_type         = "ONNET" if random.random() < 0.6 else "OFFNET"
            calling_party_number = random_national()
            called_party_number  = cliente["ms"]
            dc                   = random.choice(COMUNAS_SAL)
            destination_location = dc["nombre"]
            destination_region   = "RM"
            charge_amount        = 0

    # Lógica de saldo según tipo de plan
    account_balance_before = e["saldo"]
    if e["plan"] == "PREPAID":
        e["saldo"] = max(0, e["saldo"] - charge_amount)
        if e["saldo"] == 0 and charge_amount > 0:
            # Saldo agotado — riesgo de deuda incobrable (problema de negocio #1)
            billing_alert_code = "BALANCE_EXHAUSTED"
        elif e["saldo"] < 300 and charge_amount > 0 and not billing_alert_code:
            # Saldo bajo — candidato a campaña de recarga (problema de negocio #3)
            billing_alert_code = "LOW_BALANCE"
    elif e["plan"] == "POSTPAID":
        # Postpago puede quedar negativo — se factura a fin de mes
        e["saldo"] = e["saldo"] - charge_amount
    else:
        e["saldo"] = max(0, e["saldo"] - charge_amount)
        if e["saldo"] < 500 and charge_amount > 0 and not billing_alert_code:
            billing_alert_code = "LOW_BALANCE"

    return {
        "record_sequence_number":   f"CDR-{ts_utc.strftime('%Y%m%d%H%M%S')}-{cliente['ms'][-4:]}",
        "record_opening_time":      ts_utc.isoformat(),
        "calling_party_number":     calling_party_number,
        "called_party_number":      called_party_number,
        "customer_segment":         cliente["seg"],
        "subscription_type":        e["plan"],
        "record_type":              record_type,
        "call_direction":           call_direction,
        "network_type":             network_type,
        "serving_location":         serving_location,
        "cell_latitude":            cell_latitude,
        "cell_longitude":           cell_longitude,
        "destination_location":     destination_location,
        "destination_region":       destination_region,
        "destination_country_code": destination_country_code,
        "call_duration":            call_duration,
        "data_volume_mb":           data_volume_mb,
        "charge_amount":            charge_amount,
        "account_balance_before":   account_balance_before,
        "account_balance_after":    e["saldo"],
        "data_bundle_remaining":    bolsa_post if e["plan"] in ("POSTPAID", "HYBRID") else None,
        "billing_alert_code":       billing_alert_code,
        "radio_access_technology":  random.choice(["4G", "4G", "4G", "5G", "VoLTE"]),
    }

def main():
    """Genera CDR para el ciclo de 15 minutos actual según el perfil
    de tráfico Erlang de la hora del día en Chile.
    Los timestamps se almacenan en UTC en BigQuery."""

    # Hora actual en Chile — determina cuántos CDR generar según perfil Erlang
    now_chile = datetime.now(TZ_CHILE)
    hora      = now_chile.hour

    # Hora actual en UTC — usada para los timestamps de los CDR en BigQuery
    now_utc   = now_chile.astimezone(timezone.utc)

    n_b2c, n_b2b = get_cdr_count(hora)

    print(f"Cycle: {now_chile.strftime('%Y-%m-%d %H:%M')} CLT (hora Chile) | UTC: {now_utc.strftime('%H:%M')} | Hour: {hora}h | B2C: {n_b2c} | B2B: {n_b2b}")

    rows = []

    # Genera CDR B2C con timestamps UTC distribuidos en los últimos 15 minutos
    clientes_b2c = random.choices(B2C_POOL, k=n_b2c)
    for cliente in clientes_b2c:
        offset  = random.randint(0, 14 * 60)
        ts_utc  = now_utc.replace(second=0, microsecond=0) - timedelta(seconds=offset)
        rows.append(make_cdr(cliente, ts_utc))

    # Genera CDR B2B con timestamps UTC distribuidos en los últimos 15 minutos
    clientes_b2b = random.choices(B2B_POOL, k=n_b2b)
    for cliente in clientes_b2b:
        offset  = random.randint(0, 14 * 60)
        ts_utc  = now_utc.replace(second=0, microsecond=0) - timedelta(seconds=offset)
        rows.append(make_cdr(cliente, ts_utc))

    if not rows:
        print("No traffic in this cycle — low traffic window.")
        return

    # Ordenar por timestamp para simular flujo real de eventos
    rows.sort(key=lambda r: r["record_opening_time"])

    # Insertar en BigQuery usando streaming insert — disponible en segundos
    client = bigquery.Client(project=PROJECT_ID)
    errors = client.insert_rows_json(TABLE_REF, rows)

    if errors:
        print(f"Errors: {errors}")
    else:
        print(f"{len(rows)} CDR records inserted into {TABLE_REF}")

if __name__ == "__main__":
    main()