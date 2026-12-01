# ShopFlow — Registration & Welcome

Two services connected by Nameko events over RabbitMQ.

| Service | Role | Description |
|---|---|---|
| `registration-service` | producer | Publishes `user_registered` events for activated customer accounts. |
| `welcome-service` | consumer | Consumes registration events and logs the welcome-email action. |

## Local development

Start RabbitMQ, then run each service from its own directory in a separate terminal:

```bash
cd registration-service
pip install -r requirements.txt
nameko run --config config.yaml registration_service:RegistrationService
```

```bash
cd welcome-service
pip install -r requirements.txt
HEALTH_PORT=8081 nameko run --config config.yaml welcome_service:WelcomeService
```

Docker:

```bash
docker build -t shopflow-registration-service ./registration-service
docker build -t shopflow-welcome-service ./welcome-service
```

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `RABBITMQ_HOST` | `localhost` | RabbitMQ host |
| `RABBITMQ_PORT` | `5672` | RabbitMQ AMQP port |
| `RABBITMQ_USER` | `guest` | AMQP username |
| `RABBITMQ_PASSWORD` | `guest` | AMQP password |
| `SERVICE_NAME` | per service | Used in the structured log records |
| `HEALTH_PORT` | `8080` | `GET /healthz`; use different ports when running both services on the same host |

Both services log one JSON object per line to stdout.
