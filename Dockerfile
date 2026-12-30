FROM ubuntu:24.04
MAINTAINER Yerden Kenzhebayev <240242@astanait.edu.kz>

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

RUN \
  apt-get update && \
  apt-get -y install --no-install-recommends \
    python3 && \
  rm -rf /var/lib/apt/lists/*

COPY . . 

CMD ["python3", "node.py"]
