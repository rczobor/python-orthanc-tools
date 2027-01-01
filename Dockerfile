# The full image builds wheels, including any locked package that ships only
# as a source distribution. Its compilers and libraries stay out of the runtime.
FROM python:3.15@sha256:df4a11766eb1fc814c2c6ee97f40f2b1344721187b8ba625cd4339577823c1c3 AS build

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /src
COPY requirements.lock requirements-build.lock ./
RUN python -m pip install --no-cache-dir --require-hashes -r requirements-build.lock \
    && python -m pip wheel --no-cache-dir --no-deps --no-build-isolation --require-hashes \
       -r requirements.lock --wheel-dir /wheels/runtime \
    && python -m pip wheel --no-cache-dir --no-deps --require-hashes \
       -r requirements-build.lock --wheel-dir /wheels/build

COPY orthanc_tools/ ./orthanc_tools/
COPY LICENSE.txt MANIFEST.in pyproject.toml README.md setup.cfg setup.py requirements.txt ./
RUN python -m build --no-isolation --wheel --outdir /wheels/runtime .

FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a

ARG VCS_REF=unknown
LABEL org.opencontainers.image.source="https://github.com/rczobor/python-orthanc-tools" \
      org.opencontainers.image.version="0.23.3" \
      org.opencontainers.image.revision="${VCS_REF}"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Only the locked pip is taken from the build tools: it replaces the base
# image's pip and its vendored urllib3/msgpack copies.
RUN --mount=type=bind,from=build,source=/wheels,target=/wheels \
    python -m pip install --no-cache-dir --no-index --no-deps /wheels/build/pip-*.whl /wheels/runtime/*.whl \
    && python -m pip check \
    && useradd --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin orthanc-tools

USER 10001
WORKDIR /
