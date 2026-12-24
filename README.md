# Garage Operator

Synchronizes Garage buckets and access tokens with CRDs.

---

[![.github/workflows/ci.yml](https://github.com/luizfeldmann/garage-operator/actions/workflows/ci.yml/badge.svg)](https://github.com/luizfeldmann/garage-operator/actions/workflows/ci.yml)

# Development

Init a virtual environment:

```sh
python -m venv .venv
source .venv/bin/activate
```

Install Garage SDK:

```sh
pip install git+https://git.deuxfleurs.fr/garage-sdk/garage-admin-sdk-python.git
```

Install direct dependencies:

```sh
# Install editable mode
pip install -e .
```

# Build

Build the docker and push to the in-cluster registry:

```sh
# Build
docker build . -t ghcr.io/luizfeldmann/garage-operator:latest
```
