# Comparação Redis × RabbitMQ — 2026-11-08

Comando base (idêntico nas duas variantes):

```bash
COMPLEXAS_WS_URLS=ws://127.0.0.1:8000,ws://127.0.0.1:8001,ws://127.0.0.1:8002 \
  uv run locust -f loadtest/locustfile.py --headless -u 60 -r 10 -t 3m \
  --csv results/<backend> --only-summary
```

Stack: 3 instâncias (`instance-1/2/3`), 60 usuários (20 por instância), 1 mensagem/s por
usuário, payload JSON pequeno, gerador na mesma máquina (Windows).

## Resultados principais

| Métrica (60 usuários, 3 min) | Redis (run 1) | Redis (run 2) | RabbitMQ |
| ---------------------------- | ------------- | ------------- | -------- |
| Mensagens enviadas (`envio`) | 10.650 | 10.650 | 10.650 |
| Entregas (`latencia_ponta_a_ponta`) | 623.312 | 623.302 | 623.335 |
| Taxa oferecida (`envio`/s) | 59,39 | 59,36 | 59,31 |
| Taxa de entregas (`latencia_ponta_a_ponta`/s) | 3.475,7 | 3.474,9 | 3.471,5 |
| p50 ponta a ponta | 46 ms | 56 ms | 75 ms |
| p95 ponta a ponta | 110 ms | 130 ms | 150 ms |
| p99 ponta a ponta | 140 ms | 150 ms | 300 ms |
| p95 barramento | 110 ms | 130 ms | 150 ms |
| Perda (lacunas) | 0 (0,000%) | 0 (0,000%) | 0 (0,000%) |
| Repetidas/fora de ordem | 0 | 0 | 0 |
| Falhas de conexão/envio | 0/0 | 0/0 | 0/0 |
| CPU pico das instâncias | 25,1% / 12,7% / 24,1% | — | 28,9% / 30,1% / 27,8% |
| Memória das instâncias | 48,4–57,8 MiB | — | 48,6–48,8 MiB |
| Broker (CPU pico / memória) | 3,2% / 9,1 MiB | — | 242,4% / 140,6 MiB |

CSVs: `results/redis_stats.csv`, `results/redis2_stats.csv`, `results/rabbitmq_stats.csv`.
Logs com o resumo: `results/<run>_locust.log`. CPU/memória: `results/<backend>_docker.csv`.

## Evidências adicionais

- Gerador (Locust) no run de 60 usuários: ~34% de CPU em média (pico 47%) — não saturado.
- Degrau de 120 usuários (Redis, 2 min): oferta caiu para ~102/s (configurado 120/s) com o
  gerador em ~99–100% de CPU; p50 1,1 s / p95 2,2 s / p99 2,4 s, 0 perda. O run é limitado pelo
  gerador, não pelo servidor — não use esses números como capacidade.
- Restart do Redis durante 60 s com 20 usuários: 1.094 mensagens perdidas (5,011%), 0 falhas de
  conexão/envio, latência máxima 4,1 s — confirma o at-most-once do Pub/Sub e a resiliência do
  WebSocket do cliente.
- Experimento de overhead do gerador: 60 usuários por 1 min com `COMPLEXAS_BUS_LATENCY=0`
  (uma métrica em vez de duas) deu p50 49 / p95 130 / p99 160 ms, praticamente igual aos runs
  normais — o custo dominante é o recebimento/parse no cliente, não o evento extra de estatística.
- RabbitMQ: filas `complexas.instance-1/2/3` com `messages=0` e `messages_unacknowledged=0`
  durante o regime estável, 1 consumidor cada — o consumidor acompanhou a carga.

## Perda sob queda do broker

| Cenário | Redis | RabbitMQ |
| ------- | ----- | -------- |
| Carga | 20 usuários, 60 s | 20 usuários, 90 s |
| Restart do broker | aos 20 s | aos 30 s |
| Enviadas | 1.170 | 1.770 |
| Recebidas | 20.736 | 29.444 |
| Perda por lacuna | 1.094 (5,011%) | 3.800 (11,431%) |
| Repetidas/fora de ordem | 0 | 0 |
| Falhas de conexão/envio | 0/0 | 0/0 |
| Latência máxima | 4,1 s | 87 ms |
| Filas após o restart | — | 8 mensagens + 1 unacked por fila, drenadas a 0 |

- Redis: o pub/sub perde a janela de reconexão; os clientes ficam conectados (0 falhas) e a
  latência estoura no pico (4,1 s).
- RabbitMQ: as 3 filas duráveis sobreviveram, os consumidores voltaram sozinhos e o backlog
  drenou; as instâncias não reiniciaram. A perda veio dos 200 `publish` que falharam durante a
  indisponibilidade (70/70/60 warnings `falha ao publicar`) — o handler descarta o evento por
  design. Não houve duplicidade observada nesta execução.
- A porcentagem de perda não é comparável diretamente: o tempo de indisponibilidade do RabbitMQ
  foi maior (~10 s de publishes falhando) que o do Redis (~2 s de restart). O que se compara é o
  mecanismo: Redis perde a janela de reconexão; RabbitMQ preserva o que já estava na fila.
- Normalizando: a perda em entregas é `publishes falhados × (N − 1)`. RabbitMQ: 200 publishes
  falhados × 19 = 3.800 entregas, exatamente a perda medida. Redis: 1.094 / 19 ≈ 58 publishes,
  ~2,9 s a 20 msg/s. A diferença entre 5,0% e 11,4% vem da duração da indisponibilidade, não de a
  fila durável perder mensagens.

## 120 usuários com 12 processos (gerador no WSL, RabbitMQ)

**Pré-correção do round-robin** (48/36/36 conexões): os números desta seção estão enviesados e
foram substituídos pela mediana de 3 execuções na seção "Fan-out e escala de instâncias"
(170/310/360 ms). Ficam aqui como registro da execução original.

CSV: `results/oneHtwenty_stats.csv` (2 min, 12 processos, 120 usuários).

| Métrica | Valor |
| ------- | ----- |
| Oferecidas (`envio`) | 13.739 (115,3/s; alvo 120/s ≈ 96%) |
| Entregas (`latencia_ponta_a_ponta`) | 1.593.123 (13.367/s) |
| p50 / p95 / p99 ponta a ponta | 250 / 440 / 530 ms |
| p50 / p95 / p99 barramento | 250 / 440 / 530 ms |
| Máximo | 698 ms |
| Falhas / exceções | 0 / 0 |
| Filas ao fim | 0 mensagens, 0 unacked, 1 consumidor por fila |

Leitura:

- O gerador deixou de ser o teto: contra o run single-process de 120 usuários, a oferta subiu de
  ~102/s para 115/s e o p95 caiu de ~2,2 s para 440 ms.
- Agora a latência cresce com o fan-out por instância: 120 usuários = ~4.600 entregas/s por
  instância (contra ~1.140/s com 60 usuários). `latencia_barramento` é praticamente igual à ponta a
  ponta, então o atraso está depois do ingest (barramento + entrega local), não na recepção do WS.
- Entregas derivadas: 1.593.123 contra ~1.616.000 esperadas pelo modelo N(t) (1,4%). As filas
  drenaram logo após o teste e não houve `falha ao publicar` no período (0 nos 3 logs), então o
  resíduo é o tail do fim do teste (mensagens em voo quando o Locust parou), não perda do broker.

## Fan-out e escala de instâncias (gerador no WSL, 12 processos)

Correção importante: os números anteriores de 120u/12p estavam enviesados. Cada worker iniciava o
round-robin na primeira URL, então 12 workers com 10 usuários em 3 instâncias mandavam 48/36/36
conexões. Corrigido em `rotate_urls()` + `worker_index` (commit `02261fa`); os números abaixo usam
distribuição uniforme (40/40/40 nas 3 instâncias e 20/20 nas 6/12, conferido em `/api/count/users`).

| Cenário | oferecidas/s | entregas/s | entregas/s por instância | p50 | p95 | p99 |
| ------- | ------------ | ---------- | ------------------------ | --- | --- | --- |
| Redis 60u / 6p / 3 inst | 58,3 | 3.368 | 1.123 | 17 ms | 45 ms | 60 ms |
| Redis 120u / 12p / 3 inst (mediana de 3) | 114,4 | 13.374 | 4.458 | 96 ms | 180 ms | 210 ms |
| Redis 120u / 12p / 6 inst | 114,4 | 13.366 | 2.228 | 75 ms | 160 ms | 190 ms |
| Redis 120u / 12p / 3 inst a 0,25 msg/s | 28,9 | 3.363 | 1.121 | 14 ms | 36 ms | 46 ms |
| Redis 120u / 12p / 3 inst a 0,5 msg/s | 57,5 | 6.701 | 2.234 | 39 ms | 86 ms | 110 ms |
| Redis 120u / 12p / 3 inst a 2 msg/s | 229,6 | 26.765 | 8.922 | 99 ms | 190 ms | 210 ms |
| Redis 240u / 12p / 12 inst a 0,25 msg/s | 58,0 | 13.506 | 1.125 | 87 ms | 190 ms | 220 ms |
| Redis 120u / 12p / 1 inst local | 109,1 | 12.399 | 12.399 | 150 ms | 230 ms | 270 ms |
| RabbitMQ 120u / 12p / 3 inst (mediana de 3) | 114,4 | 13.374 | 4.458 | 170 ms | 310 ms | 360 ms |
| RabbitMQ 120u / 12p / 6 inst | 114,4 | 13.375 | 2.229 | 160 ms | 290 ms | 350 ms |

As linhas de 120u/3 instâncias são medianas de 3 execuções (Redis: p50 95–96 ms; RabbitMQ: p50
170 ms nas três); as demais são execuções únicas. O controle com `COMPLEXAS_BUS_LATENCY=0` em
120u/3 (uma métrica por mensagem) deu 93/180/220 ms — igual às repetições, então o evento extra de
estatística não explica a latência.

Fórmula do fan-out (K instâncias, N usuários, R mensagens/s por usuário): `R × (N − 1) / K` por
instância e `R × N × (N − 1)` no total.

Leitura:

- No cliente no host, 3 vs 6 instâncias era inconclusivo (Redis 96 → 75 ms, RabbitMQ 170 → 160 ms,
  execuções únicas, dentro da variabilidade). Com o cliente na rede e 3 repetições o efeito é claro
  e depende do barramento: Redis 97 → 60 ms; RabbitMQ 150 → 150 ms (ver seção do cliente na rede).
- O ponto de 240 usuários/12 instâncias a 0,25 msg/s (cliente no host) ficou em 87/190/220 ms:
  mesmo total de entregas do 120/3, mas com 240 conexões. Ele não isola a divisão por instância e
  não é diretamente comparável aos testes na rede (seção seguinte); ficou como referência de que
  mais conexões também pesam.
- A curva de carga (cliente no host) tem um joelho: ~3,4 mil entregas/s → 14–17 ms; ~6,7 mil →
  39 ms; ~13,4 mil → 93–96 ms; ~26,8 mil → 99 ms. Com o cliente no host, o platô mistura o custo do
  servidor com o do caminho; na rede, o Redis melhora quando o fan-out é dividido em 6 instâncias.
- Uma única instância (12,4 mil entregas/s) dá 150/230/270 ms. Com o cliente na rede, o Redis cai
  para ~97 ms de p50 com 3 instâncias e ~60 ms com 6: há ganho de escala, com retornos decrescentes
  e dependente do barramento.
- RabbitMQ ficou ~1,8× o Redis no cliente no host (p50 170 vs 96 ms; p95 310 vs 180 ms). Na rede a
  diferença cai para ~1,55× no p50 (150 vs 97) e ~1,24× no p95 (260 vs 210), mas o RabbitMQ não
  melhora ao passar de 3 para 6 instâncias.
- Controle sem WSL (12 workers nativos no Windows, 120u): p50 130 ms, pior que o WSL — o hop não
  explica o platô; o fator comum é o pipeline compartilhado no mesmo host.

Conclusão para o artigo: o fan-out é O(N²) e distribuir em K instâncias divide o trabalho por
instância; o ganho de escala depende do barramento — com o cliente na rede, o Redis cai de 97 para
60 ms (3 → 6 instâncias) e o RabbitMQ fica em 150 ms nas duas. O teto absoluto continua limitado
pelo gerador (~2 núcleos) e pela contenção do host; para capacidade, outra máquina.

## Cliente dentro da rede Docker (sem proxy de portas)

Serviço `loadtest` no compose (profile `loadtest`, imagem `Dockerfile.loadtest`), rodando na mesma
rede `complexas_bus` e apontando para `ws://instance-N:8000/ws/message`:

```bash
docker compose --profile loadtest run --rm -T loadtest --headless -u 120 -r 10 -t 2m \
  --processes 12 --csv results/in-docker --only-summary
```

| Configuração (120u/12p, 2 min) | Redis p50 / p95 / p99 | RabbitMQ p50 / p95 / p99 |
| ----------------------------- | --------------------- | ------------------------ |
| 3 instâncias, cliente no host (WSL, mediana de 3) | 96 / 180 / 210 ms | 170 / 310 / 360 ms |
| 3 instâncias, cliente na rede Docker (mediana de 3) | 97 / 210 / 240 ms | 150 / 260 / 320 ms |
| 6 instâncias, cliente na rede Docker (mediana de 3) | 60 / 180 / 220 ms | 150 / 260 / 300 ms |

Leitura:

- Com o cliente na rede, o Redis **ganha** ao dobrar as instâncias: p50 97 → 60 ms e p95 210 → 180
  ms. O trabalho de fan-out por instância cai pela metade e o Pub/Sub não adiciona cópias caras.
- O RabbitMQ **não ganha**: p50 150 ms e p95 260 ms nas duas configurações. Cada instância nova
  adiciona uma fila durável e um consumidor (o app passou de ~65% para ~87% de CPU somada), e o
  caminho do broker domina; distribuir mais não compensa o custo extra.
- No cliente no host o ganho do Redis ficava mascarado: as execuções únicas de 3 vs 6 davam
  96 vs 75 ms, dentro da variabilidade; com o cliente na rede e 3 repetições o efeito aparece.
- CPU (amostragem de 1 s): Redis 6 instâncias ≈9,5% por instância (soma ~57%), Redis ~2%; RabbitMQ
  6 instâncias ≈14,4% por instância (soma ~87%), broker com mediana 35% e p95 267%; gerador
  ~2,0–2,2 núcleos nos dois. O gerador segue sendo o maior consumidor isolado.
- Conclusão para capacidade absoluta: o Redis escala horizontalmente até 6 instâncias neste
  cenário; o RabbitMQ não. Mas o gerador (~2 núcleos) e a contenção do host ainda limitam o teto
  absoluto — para isso, outra máquina.

## Limitações desta medição

- Gerador e servidores na mesma máquina; a latência ponta a ponta inclui a fila do processo
  Locust (cada cliente recebe ~119 msg/s e processa 2 eventos de estatística por mensagem). O
  controle com o cliente dentro da rede Docker repetiu o patamar de ~97 ms de p50 no Redis, então
  o proxy de portas não é o gargalo; a contenção de CPU do host permanece.
- O RabbitMQ é mais lento por desenho (`prefetch_count=1` + ack manual), mas não perdeu mensagens.
- O cenário principal foi repetido três vezes (medianas no texto); o Redis variou ~20–40 ms no
  tail entre execuções.
