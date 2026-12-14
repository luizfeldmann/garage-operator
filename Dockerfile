# Deps: Garage SDK
FROM python:3.12-alpine AS garage-sdk

RUN apk add --no-cache git

# note: this must match whatever version exists in pyproject.toml
RUN git clone --depth 1 --branch main-v2 \
    https://git.deuxfleurs.fr/garage-sdk/garage-admin-sdk-python /sdk

RUN pip wheel --no-cache-dir /sdk -w /wheels

# Builder
FROM python:3.12-alpine AS build

WORKDIR /app

COPY pyproject.toml .
COPY src ./src

RUN --mount=type=bind,from=garage-sdk,source=/wheels,target=/garage-wheels \
    pip wheel --no-cache-dir --find-links=/garage-wheels . -w /wheels

# Runner
FROM python:3.12-alpine

RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index --find-links=/wheels garage-operator

ENTRYPOINT ["kopf", "run", "-m", "garage_operator.main"]
CMD ["--all-namespaces", "--standalone", "--liveness=http://0.0.0.0:8080/healthz", "--log-format=json"]
