#!/usr/bin/env bash
# Sobe instancias extras do app na rede do compose (results/ e ignorado).
# uso: start_instances.sh <redis|rabbitmq> <primeiro_numero> <ultimo_numero>
backend="$1"
first="$2"
last="$3"

for n in $(seq "$first" "$last"); do
  port=$((8000 + n - 1))
  docker rm -f "complexas-instance-$n" >/dev/null 2>&1 || true
  if [ "$backend" = "redis" ]; then
    docker run -d --name "complexas-instance-$n" --network complexas_bus \
      --network-alias "instance-$n" \
      -e HOST=0.0.0.0 -e PORT=8000 -e LOG_LEVEL=warning \
      -e BUS_BACKEND=redis -e REDIS_URL=redis://redis:6379/0 \
      -e REDIS_CHANNEL=complexas:ws -e INSTANCE_ID="instance-$n" \
      -p "$port:8000" complexas:local >/dev/null
  else
    docker run -d --name "complexas-instance-$n" --network complexas_bus \
      --network-alias "instance-$n" \
      -e HOST=0.0.0.0 -e PORT=8000 -e LOG_LEVEL=warning \
      -e BUS_BACKEND=rabbitmq -e RABBITMQ_URL=amqp://complexas:complexas@rabbitmq:5672/ \
      -e RABBITMQ_EXCHANGE=complexas -e INSTANCE_ID="instance-$n" \
      -p "$port:8000" complexas:local >/dev/null
  fi
done
echo "started instances $first..$last on ports $((8000 + first - 1))..$((8000 + last - 1))"
