# One image, many services: the container command picks which service runs.
FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY autoheal ./autoheal
COPY config ./config
RUN useradd --uid 10001 --no-create-home autoheal
USER 10001
EXPOSE 8080
ENTRYPOINT ["python", "-m", "autoheal.runner"]
CMD ["all"]
