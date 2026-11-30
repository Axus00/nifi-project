# Apache NiFi Flow — Stud-IA

Flujo de Apache NiFi 2.12 que consume productos desde un tópico de Kafka, los sincroniza en MongoDB y envía la **trazabilidad** de cada ejecución (OTLP logs) a Grafana.

Todo corre en Docker: no hace falta instalar NiFi, Kafka ni MongoDB.

```
 PG "Data"                         PG "vector-voyage-mongo"
 GenerateFlowFile ─► PublishKafka ─► [Kafka: streaming-buscador-dev] ─► ConsumeKafka
   (cada 1 min)                                                            │
                                         ┌─────────────────────────────────┤
                                         ▼                                 ▼
                          Sincronización Masiva a Mongo     Trazabilidad (IN / OUT / ERROR)
                                         │                                 │
                                         ▼                                 ▼
                                      MongoDB                  Loki (OTLP) ─► Grafana
```

## Requisitos

- Docker Desktop (o Docker Engine + Compose v2) con **al menos 4 GB de RAM** asignados.
- Puertos libres: `8443` (NiFi), `3000` (Grafana), `9094` (Kafka), `27017` (Mongo), `3100` (Loki). Se pueden cambiar en `.env`.

## Cómo ejecutarlo

```bash
git clone https://github.com/Axus00/nifi-project.git
cd nifi-project
cp .env.example .env      # o, si recibiste un archivo .env, cópialo aquí en la raíz
docker compose up -d
```

El primer arranque tarda entre 2 y 3 minutos. Para seguir la importación del flujo:

```bash
docker compose logs -f nifi-init
# ... [nifi-init] listo
```

| Servicio | URL | Credenciales |
|---|---|---|
| NiFi | https://localhost:8443/nifi | `admin` / `adminadmin1234` (ver `.env`) |
| Grafana | http://localhost:3000 | sin login; abre directo el dashboard **Trazabilidad NiFi** |

> NiFi usa un certificado autofirmado: el navegador mostrará una advertencia que hay que aceptar.

Cada minuto el PG `Data` publica un mensaje en Kafka. En Grafana aparecen dos trazas por mensaje: `IN` ("Se inicia flujo recibido del ConsumeKafka") y `OUT` ("Se sincronizó la información de manera exitosa.").

## Qué hace `docker compose up`

1. **kafka**: Kafka 4.1 en modo KRaft (sin Zookeeper).
2. **kafka-init**: ejecuta [`kafka/create-topics.sh`](kafka/create-topics.sh), que crea el tópico y el group id.
3. **mongo**, **loki** y **grafana**: destino de los datos y de las trazas. Grafana viene aprovisionado con el datasource de Loki y el dashboard.
4. **nifi**: Apache NiFi 2.12.0.
5. **nifi-init**: ejecuta [`nifi/setup/import_flows.py`](nifi/setup/import_flows.py), que hace lo siguiente:
   - sube los Process Groups de [`nifi/flow/`](nifi/flow);
   - inyecta los valores del `.env` en el Parameter Context `VoyageMongo`;
   - habilita los controller services y arranca el flujo.

   Si los Process Groups ya existen, no los vuelve a importar.

## Ver los datos en MongoDB

Los productos quedan en `search_db.products`. La base que se usa depende de `MONGO_URI` en `.env`:

| `MONGO_URI` | Dónde están los datos | Cómo abrirlo |
|---|---|---|
| vacío (local) | contenedor `mongo` | `docker compose exec mongo mongosh search_db`, o Compass con `mongodb://localhost:27017` |
| Atlas (`mongodb+srv://...`) | MongoDB Atlas | [cloud.mongodb.com](https://cloud.mongodb.com) → *Browse Collections*; Compass pegando el `MONGO_URI`; o `docker run --rm -it --env-file .env mongo:8.0 sh -c 'mongosh "$MONGO_URI/search_db"'` |

> Con Atlas, el contenedor `mongo` local queda vacío: es normal.

```js
db.products.countDocuments()
db.products.find({}, {name: 1, brand: 1, price: 1}).limit(5)
```

## Comprobaciones manuales

```bash
# Ver los mensajes del tópico (con un group distinto para no robarle la partición a NiFi)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic streaming-buscador-dev --from-beginning --group inspector

# Estado del group id de NiFi
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group nifi-consumidor-prueba

# Provocar una traza de ERROR (mensaje que no es JSON)
echo 'esto no es json' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic streaming-buscador-dev
```

Desde fuera de Docker, Kafka escucha en `localhost:9094`.

## Usar servicios en la nube (opcional)

Sin tocar nada, todo es local. Para enviar los datos a la nube, edita el `.env`:

| Para… | Variables |
|---|---|
| Trazas en **Grafana Cloud** | `OTEL_LOGS_URL=https://otlp-gateway-<region>.grafana.net/otlp/v1/logs`, `GRAFANA_USER=<instance id>`, `GRAFANA_API_KEY=<token logs:write>`. En el InvokeHTTP de *Observability-Logging* se usan como `Request Username = #{otel-user}` y `Request Password = #{otel-password}` (parámetro sensible) |
| **MongoDB Atlas** | `MONGO_URI=mongodb+srv://<usuario>:<password>@<cluster>.mongodb.net/` |
| Ruta **Por Lotes** (embeddings con Voyage AI) | `VOYAGE_API_KEY=<key>` y enviar mensajes con `cust_attr_isBatching=true` |

Después de cambiar el `.env`, hay que recrear NiFi para que el flujo se reimporte con los nuevos valores:

```bash
docker compose up -d --force-recreate --renew-anon-volumes nifi nifi-init
```

## Apagar

```bash
docker compose down        # detiene y borra los contenedores; el flujo se reimporta en el próximo up
docker compose down -v     # además borra los volúmenes
```

## Estructura

```
├── docker-compose.yml
├── .env.example                 # configuración (copiar a .env)
├── nifi/
│   ├── flow/flow.json           # PG principal: vector-voyage-mongo
│   ├── flow/data.json           # PG de prueba: genera mensajes y los publica en Kafka
│   └── setup/import_flows.py    # importador (servicio nifi-init)
├── kafka/create-topics.sh       # crea tópico y group id (servicio kafka-init)
├── loki/loki-config.yml         # Loki con ingesta OTLP
└── grafana/
    ├── provisioning/            # datasource + proveedor de dashboards
    └── dashboards/              # dashboard "Trazabilidad NiFi"
```

## Solución de problemas

- **El navegador no deja entrar a NiFi** (error de certificado sin opción de continuar): el navegador guardó HSTS para `localhost` de otra instalación de NiFi. Entra por **https://127.0.0.1:8443/nifi** y acepta la advertencia del certificado. Otra opción en Chrome: abre `chrome://net-internals/#hsts` y borra `localhost`.
- **`nifi-init` termina con error o NiFi se reinicia**: casi siempre es falta de memoria. Sube la RAM de Docker Desktop a 4 GB o más.
- **Un puerto está ocupado**: cambia `NIFI_HTTPS_PORT`, `GRAFANA_PORT`, etc. en `.env` y vuelve a ejecutar `docker compose up -d`.
- **No aparecen trazas en Grafana**: revisa los bulletins (ícono de campana) en NiFi y los logs con `docker compose logs nifi-init loki`.
