FROM python:3.11-slim

ENV DEBIAN_FRONTEND=noninteractive
ENV PYTHONUNBUFFERED=1
ENV CFSOLVE_DIR=/home/ubuntu/cfsolve
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    git curl ca-certificates build-essential cmake clang libclang-dev pkg-config libssl-dev \
    && curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="/root/.cargo/bin:${PATH}"

RUN git clone --depth 1 https://github.com/chris124567/cfsolve.git /tmp/cfsolve-src \
    && cd /tmp/cfsolve-src \
    && cargo build --release --bin challenge \
    && cp /tmp/cfsolve-src/target/release/challenge /usr/local/bin/challenge \
    && cp /tmp/cfsolve-src/target/release/challenge /usr/local/bin/cfsolve \
    && chmod +x /usr/local/bin/challenge /usr/local/bin/cfsolve \
    && mkdir -p /home/ubuntu/cfsolve/profiles \
    && cp -r /tmp/cfsolve-src/profiles/* /home/ubuntu/cfsolve/profiles/ \
    && cd /app \
    && rm -rf /tmp/cfsolve-src /root/.cargo/registry /root/.cargo/git

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python3", "-u", "checker.py", "bot"]
