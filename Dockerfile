# Limitation:
#   - Big image size: gets the whole repo, ...
#   - No caching/multi-stage build: the whole image is rebuilt every time
# Done this way for easier mapping AWS AppRunner from GitHub source <-> Dockerfile

FROM ghcr.io/astral-sh/uv:0.14.0-debian-slim AS builder

WORKDIR /app

COPY . /app/
RUN chmod +x /app/scripts/setup.sh && /app/scripts/setup.sh
CMD ["uv", "run", "--no-dev", "serve"]
