"""Importa los Process Groups de nifi/flow/ en NiFi y los deja corriendo.

Lo ejecuta el servicio `nifi-init` de docker-compose. Solo usa la libreria estandar.
Es idempotente: si un Process Group con el mismo nombre ya existe, no lo vuelve a subir.
"""
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

NIFI_URL = os.environ.get("NIFI_URL", "https://nifi:8443").rstrip("/") + "/nifi-api"
USERNAME = os.environ["NIFI_USERNAME"]
PASSWORD = os.environ["NIFI_PASSWORD"]
AUTOSTART = os.environ.get("NIFI_AUTOSTART", "true").lower() == "true"
FLOW_DIR = os.environ.get("FLOW_DIR", "/flows")

# Orden de importacion: primero el consumidor, luego el generador de datos.
FLOWS = [
    ("flow.json", "vector-voyage-mongo", (0, 0)),
    ("data.json", "Data", (0, 800)),
]

SENSITIVE_PARAMS = {"otel-password"}

TLS = ssl.create_default_context()
TLS.check_hostname = False
TLS.verify_mode = ssl.CERT_NONE  # NiFi usa un certificado autofirmado dentro del contenedor

TOKEN = None


def log(msg):
    print(f"[nifi-init] {msg}", flush=True)


def request(method, path, body=None, content_type="application/json", raw=False):
    headers = {"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}
    if body is not None and not isinstance(body, bytes):
        body = json.dumps(body).encode()
    if body is not None:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(NIFI_URL + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, context=TLS, timeout=120) as resp:
            data = resp.read()
    except urllib.error.HTTPError as err:
        raise RuntimeError(f"{method} {path} -> {err.code}: {err.read().decode(errors='replace')[:500]}") from None
    if raw:
        return data.decode()
    return json.loads(data) if data else None


def wait_for_token(timeout=600):
    global TOKEN
    form = urllib.parse.urlencode({"username": USERNAME, "password": PASSWORD}).encode()
    deadline = time.time() + timeout
    while True:
        try:
            TOKEN = request("POST", "/access/token", form, "application/x-www-form-urlencoded", raw=True)
            return
        except (urllib.error.URLError, ConnectionError, OSError, RuntimeError) as err:
            if time.time() > deadline:
                raise SystemExit(f"NiFi no respondio a tiempo: {err}")
            log("esperando a que NiFi termine de arrancar...")
            time.sleep(10)


def parameter_values():
    """Valores reales de los parametros, tomados del .env (nunca del repo)."""
    values = {
        "kafka-bootstrap-servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "buscadorExito-topic": os.environ.get("KAFKA_TOPIC", "streaming-buscador-dev"),
        "buscadorExito-groupId": os.environ.get("KAFKA_GROUP_ID", "nifi-consumidor-prueba"),
        "mongo-uri": os.environ.get("MONGO_URI") or "mongodb://mongo:27017",
        "buscadorExito-db": os.environ.get("MONGO_DB", "search_db"),
        "buscadorExito-collectionName": os.environ.get("MONGO_COLLECTION", "products"),
        "otel-url-logs": os.environ.get("OTEL_LOGS_URL") or "http://loki:3100/otlp/v1/logs",
        # InvokeHTTP -> Request Username / Request Password (vacios = sin auth, Loki local)
        "otel-user": os.environ.get("GRAFANA_USER") or None,
        "otel-password": os.environ.get("GRAFANA_API_KEY") or None,
    }
    voyage_key = os.environ.get("VOYAGE_API_KEY", "")
    if voyage_key:
        values["buscadorExito-authorization"] = f"Bearer {voyage_key}"
    return values


def inject_parameters(flow):
    values = parameter_values()
    for ctx in flow.get("parameterContexts", {}).values():
        for param in ctx["parameters"]:
            if param["name"] in values:
                param["value"] = values[param["name"]]
    return flow


def multipart(fields, filename, content):
    boundary = uuid.uuid4().hex
    parts = []
    for key, value in fields.items():
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode())
    parts.append(
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/json\r\n\r\n".encode() + content + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode())
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def existing_groups(root_id):
    flow = request("GET", f"/flow/process-groups/{root_id}")["processGroupFlow"]["flow"]
    return {pg["component"]["name"]: pg["component"]["id"] for pg in flow["processGroups"]}


def upload(root_id, filename, name, position):
    with open(os.path.join(FLOW_DIR, filename), encoding="utf-8") as f:
        flow = inject_parameters(json.load(f))
    body, ctype = multipart(
        {"groupName": name, "positionX": position[0], "positionY": position[1],
         "clientId": str(uuid.uuid4()), "disconnectedNodeAcknowledged": "false"},
        filename, json.dumps(flow).encode(),
    )
    entity = request("POST", f"/process-groups/{root_id}/process-groups/upload", body, ctype)
    return entity["id"]


def ensure_sensitive_parameters(group_id, timeout=120):
    """NiFi descarta los valores sensibles al importar una definicion: se asignan por API."""
    wanted = {k: v for k, v in parameter_values().items() if k in SENSITIVE_PARAMS and v}
    if not wanted:
        return
    ctx_id = request("GET", f"/process-groups/{group_id}")["component"]["parameterContext"]["id"]
    ctx = request("GET", f"/parameter-contexts/{ctx_id}")
    current = {p["parameter"]["name"]: p["parameter"] for p in ctx["component"]["parameters"]}
    missing = {k: v for k, v in wanted.items() if not current.get(k, {}).get("value")}
    if not missing:
        return
    log(f"  asignando parametros sensibles: {sorted(missing)}")
    body = {
        "revision": ctx["revision"],
        "id": ctx_id,
        "component": {
            "id": ctx_id,
            "parameters": [{"parameter": {"name": k, "sensitive": True, "value": v}} for k, v in missing.items()],
        },
    }
    update = request("POST", f"/parameter-contexts/{ctx_id}/update-requests", body)["request"]
    deadline = time.time() + timeout
    while not update["complete"] and time.time() < deadline:
        time.sleep(2)
        update = request("GET", f"/parameter-contexts/{ctx_id}/update-requests/{update['requestId']}")["request"]
    request("DELETE", f"/parameter-contexts/{ctx_id}/update-requests/{update['requestId']}")
    if update.get("failureReason"):
        raise RuntimeError(f"no se pudieron asignar los parametros sensibles: {update['failureReason']}")


def enable_services(group_id, timeout=120):
    request("PUT", f"/flow/process-groups/{group_id}/controller-services", {"id": group_id, "state": "ENABLED"})
    deadline = time.time() + timeout
    while time.time() < deadline:
        services = request(
            "GET", f"/flow/process-groups/{group_id}/controller-services"
                   "?includeAncestorGroups=false&includeDescendantGroups=true")["controllerServices"]
        pending = [s["component"]["name"] for s in services if s["component"]["state"] != "ENABLED"]
        if not pending:
            return
        time.sleep(3)
    log(f"  aviso: servicios sin habilitar: {pending}")


def start(group_id):
    request("PUT", f"/flow/process-groups/{group_id}", {"id": group_id, "state": "RUNNING"})


def report_invalid(group_id, name):
    status = request("GET", f"/flow/process-groups/{group_id}/status?recursive=true")
    invalid = []

    def walk(snapshot):
        for proc in snapshot.get("processorStatusSnapshots", []):
            if proc["processorStatusSnapshot"]["runStatus"] == "Invalid":
                invalid.append(proc["processorStatusSnapshot"]["name"])
        for child in snapshot.get("processGroupStatusSnapshots", []):
            walk(child["processGroupStatusSnapshot"])

    walk(status["processGroupStatus"]["aggregateSnapshot"])
    if invalid:
        log(f"  aviso: procesadores invalidos en '{name}': {sorted(invalid)}")


def main():
    wait_for_token()
    root_id = request("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    groups = existing_groups(root_id)
    for filename, name, position in FLOWS:
        if name in groups:
            log(f"'{name}' ya existe; no se vuelve a importar")
            continue
        log(f"importando '{name}' desde {filename}")
        group_id = upload(root_id, filename, name, position)
        ensure_sensitive_parameters(group_id)
        log("  habilitando controller services")
        enable_services(group_id)
        if AUTOSTART:
            log("  arrancando procesadores")
            start(group_id)
        report_invalid(group_id, name)
    log("listo")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as err:
        log(f"ERROR: {err}")
        sys.exit(1)
