# Builder
FROM python:3.12-alpine AS build

WORKDIR /app

COPY pyproject.toml .
COPY src ./src

RUN pip wheel --no-cache-dir . -w /wheels

# Runner
FROM python:3.12-alpine

RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index --find-links=/wheels garage-operator

ENTRYPOINT ["kopf", "run", "-m", "garage_operator.main"]
CMD ["--all-namespaces", "--standalone", "--liveness=http://0.0.0.0:8080/healthz", "--log-format=json"]
