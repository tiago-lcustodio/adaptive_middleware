# Adaptive Middleware

Protótipo em Go desenvolvido em uma pesquisa de mestrado sobre adaptação e tolerância a falhas em sistemas IoT. O middleware recebe mensagens MQTT do The Things Stack (TTS), encaminha os dados a um broker Mosquitto downstream e coleta métricas para orientar a aplicação de estratégias de resiliência e controle de tráfego.

## Arquitetura

```mermaid
flowchart LR
    TTS["The Things Stack"] -->|MQTT| MW["Middleware Go"]
    MW -->|MQTT| MQTT["Mosquitto downstream"]
    MQTT --> RX["Receiver Python"]
    MW -->|Métricas| PROM["Prometheus"]
    PROM --> GRAF["Grafana"]
```

- `cmd/middleware/` contém o ponto de entrada.
- `internal/router/` recebe os eventos do TTS e despacha as mensagens.
- `internal/analyzer/`, `internal/strategies/` e `internal/monitor/` concentram a análise, as estratégias e a instrumentação.
- `deployments/` contém a configuração do Mosquitto, Prometheus e Grafana.
- O [receiver de benchmark](https://github.com/tiago-lcustodio/mqtt_backend_receiver) roda separadamente e consome as mensagens publicadas no broker downstream.

## Pré-requisitos e execução

Use Go 1.24 ou superior, Docker com Compose e, para o receiver, Python com a biblioteca `paho-mqtt`. Execute os comandos na raiz do repositório, exceto o do receiver.

1. Suba a infraestrutura local.

   ```bash
   docker compose -f deployments/docker-compose.yml up -d
   ```

2. Para observar a entrega ponta a ponta, execute `python receiver_bench.py` na raiz do repositório do receiver.
3. Para receber eventos reais, configure `TTS_ENDPOINT`, `TTS_USER`, `TTS_PASSWORD` e `TTS_TOPIC` no ambiente. Use o endpoint, as credenciais MQTT e o tópico de uplink da sua aplicação no TTS.
4. Inicie o middleware no host.

   ```bash
   go run ./cmd/middleware
   ```

### Separar o TTS de teste do TTS da Unioeste

Use as mesmas variáveis (`TTS_ENDPOINT`, `TTS_USER`, `TTS_PASSWORD` e `TTS_TOPIC`) em dois ambientes de execução separados. No teste, configure as quatro para a aplicação de testes; na Unioeste, configure as quatro para a aplicação de produção. Não misture o endpoint, o usuário ou o tópico de um ambiente com a chave do outro.

`TTS_PASSWORD` não tem valor padrão. Injete a chave somente no ambiente do processo, sem incluí-la no Git. Ao configurar a Unioeste, use o endpoint MQTT com TLS informado pelo console da aplicação.

Se a conexão inicial com o TTS falhar, o middleware ativa uma simulação de telemetria para exercitar o analisador. Esse modo registra sintomas artificiais de falha e não gera mensagens para o receiver.

| Serviço | Endereço padrão no host |
| --- | --- |
| Mosquitto downstream | `tcp://localhost:1884` |
| Exportador de métricas do middleware | `http://localhost:8082/metrics` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` |

`RECEIVER_ENDPOINT` configura o endereço do broker downstream usado pelo middleware. Se mudar `PROMETHEUS_PORT`, ajuste também o alvo de coleta em `deployments/prometheus.yml`.

## Teste de falha total (Falha 2)

**Procedimento validado no experimento:** desligar o broker MQTT downstream com o middleware em execução. Para acompanhar a falha ponta a ponta, mantenha o envio de uplinks pelo TTS durante o teste.

1. Confirme que o receiver recebe mensagens com o broker disponível.
2. Pare o broker e mantenha-o desligado pela duração prevista para o cenário.

   ```bash
   docker stop mosquitto_unioeste_downstream
   ```

3. Durante a interrupção, acompanhe os logs e as métricas do middleware.
4. Religue o broker e observe a retomada das entregas no receiver.

   ```bash
   docker start mosquitto_unioeste_downstream
   ```

Registre os horários da parada e da retomada para alinhar os eventos com as métricas coletadas.

## Anotações operacionais do laboratório

### Payload de exemplo no TTS

O payload hexadecimal usado no teste foi `0A14`.

### Bloqueio da conexão downstream no Linux

Os testes preliminares incluíram uma tentativa que não funcionou como esperado. O caderno de operação também registrou o bloqueio da porta TCP 1884 como alternativa para interromper a conexão a partir do host do middleware. Remova a regra ao terminar o ensaio.

```bash
# Interromper a conexão
sudo iptables -A OUTPUT -p tcp --dport 1884 -j REJECT

# Restaurar a conexão
sudo iptables -D OUTPUT -p tcp --dport 1884 -j REJECT
```

### Porta 8082 ocupada

A porta 8082 pertence ao exportador do middleware. As anotações originais mencionam `killall main` e `fuser -k 8082/tcp` como tentativas de liberar a porta. Antes de encerrar um processo, identifique quem está escutando nela.

```bash
sudo lsof -nP -iTCP:8082 -sTCP:LISTEN
```

Se o processo for uma execução anterior do middleware, encerre-o no terminal de origem ou envie `SIGTERM` ao PID identificado.

### Reiniciar os contêineres do projeto

```bash
docker compose -f deployments/docker-compose.yml down
docker compose -f deployments/docker-compose.yml up -d
```

As anotações originais também registravam reiniciar Docker e containerd e remover contêineres como último recurso. Em um host compartilhado, essas ações afetam outros projetos. O reinício via Compose acima se limita aos serviços deste repositório.
