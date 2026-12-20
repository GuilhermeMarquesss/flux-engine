# Flux Engine

[![Rust](https://img.shields.io/badge/Rust-2024-292929?logo=rust)](Cargo.toml)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2468B4?logo=docker&logoColor=white)](compose.yaml)
[![CI](https://github.com/GuilhermeMarquesss/flux-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/GuilhermeMarquesss/flux-engine/actions/workflows/ci.yml)
[![Prometheus](https://img.shields.io/badge/Métricas-Prometheus-E6522C?logo=prometheus&logoColor=white)](#api-e-métricas)
[![Licença MIT](https://img.shields.io/badge/Licen%C3%A7a-MIT-087F69)](LICENSE)

**Motor de eventos em Rust que grava mensagens em disco, retoma o processamento após uma falha e permite reler o histórico a partir de qualquer posição válida.**

Imagine que uma loja enviou o pedido `ORD-1042` e perdeu a conexão antes de receber a confirmação. A loja pode reenviar o evento com o mesmo identificador. O Flux Engine preserva as duas publicações no histórico e o consumidor de demonstração registra o pedido uma única vez no SQLite.

[Executar localmente](#executar-localmente) · [Arquitetura](#arquitetura) · [Benchmark](#benchmark) · [API e métricas](#api-e-métricas) · [Testes](#testes-e-documentação)

![Saída da segunda execução da demonstração com o pedido ORD-1042, a posição no histórico e os contadores HTTP](docs/orders.png)

*Na segunda execução, o pedido ocupa o offset 1 da partição 2. O primeiro envio continua disponível no offset 0. Os contadores mostram duas gravações e duas leituras.*

## Executar localmente

Você precisa do Git, do Docker com Compose v2 e da porta 3000 disponível. Os comandos funcionam no PowerShell, Linux e WSL2.

```sh
git clone https://github.com/GuilhermeMarquesss/flux-engine.git
cd flux-engine
docker compose up --build -d
docker compose logs engine
```

Quando aparecer `listening`, publique um pedido sintético, leia o registro e consulte as métricas com um único comando.

```sh
docker compose exec -T engine sh /demo.sh
```

**O que acontece se o processo parar?** Execute a demonstração mais uma vez, reinicie o servidor e releia os dois registros.

```sh
docker compose exec -T engine sh /demo.sh
docker compose restart engine
docker compose exec -T engine flux replay orders 2 0 2
```

Em um volume novo, a leitura retorna duas linhas JSON com o mesmo `event_id` e offsets 0 e 1. O comando `replay` recebe o tópico, a partição, a posição inicial e a quantidade de registros. Ele só lê o histórico e mantém a posição do consumidor.

Para encerrar, rode `docker compose down`. O volume com os eventos permanece disponível na próxima inicialização.

<details>
<summary>Executar com Rust, sem Docker</summary>

Instale Rust estável pelo rustup. No Linux ou WSL2, instale um compilador C e um linker. No Windows, use o Visual Studio C++ Build Tools com o Windows SDK. O projeto compila o SQLite junto com o servidor.

```sh
cargo run --locked -p flux-server
```

Em outro terminal, na raiz do projeto, execute os comandos abaixo. A chave `123456789` seleciona a partição 2.

```sh
cargo run --locked -p flux -- publish orders 123456789 ORD-1042
cargo run --locked -p flux -- replay orders 2 0 10
cargo run --locked -p flux -- inspect
cargo run --locked -p flux -- consume orders 2 0
```

O último comando acompanha novos eventos até você pressionar Ctrl+C. Para definir o identificador do evento, passe um UUID após o conteúdo no comando `publish`.

Defina as variáveis no terminal antes de iniciar o servidor. O arquivo [.env.example](.env.example) mostra os padrões. A aplicação não carrega arquivos `.env` automaticamente.

| Variável | Padrão | Função |
| --- | --- | --- |
| `FLUX_DATA_DIR` | `./data` | Diretório dos segmentos e do banco SQLite |
| `FLUX_TOPICS` | `orders` | De 1 a 8 tópicos distintos, separados por vírgula, sem espaços |
| `FLUX_SEGMENT_BYTES` | `67108864` | Tamanho máximo de cada segmento em bytes, com mínimo de 1.048.584 |

Para conferir a deduplicação na instalação local, use o utilitário opcional `sqlite3` após publicar duas vezes o mesmo evento com UUID explícito.

```sh
sqlite3 -readonly data/consumer.sqlite3 "SELECT event_id,payload FROM sink;"
sqlite3 -readonly data/consumer.sqlite3 "SELECT topic,partition_id,next_offset FROM checkpoints;"
sqlite3 -readonly data/consumer.sqlite3 "SELECT topic,partition_id,position,reason FROM dead_letters;"
```

</details>

## Arquitetura

Um **tópico** agrupa eventos relacionados, como pedidos. Cada tópico tem quatro **partições**, que podem trabalhar em paralelo. Dentro de cada partição, um único escritor atribui a cada evento uma posição sequencial chamada **offset**.

```mermaid
flowchart LR
    A[Aplicação ou CLI] --> B[API HTTP · Axum]
    B --> C[Fila limitada · Tokio]
    C --> D[Escritor da partição]
    D --> E[(Segmentos em disco)]
    E --> F[Consumidor sequencial]
    F --> G[(Pedidos no SQLite)]
    F --> H[(Eventos conflitantes)]
    G --> I[Salvar próximo offset]
    H --> I
```

1. **Publicação.** A API usa o CRC32 da chave para escolher a partição. Eventos com a mesma chave seguem para a mesma fila. A ordem vale dentro de cada partição.
2. **Confirmação.** O escritor adiciona o registro ao fim do segmento e chama `sync_all`. A resposta HTTP `201` confirma essa gravação. O processamento pelo consumidor acontece depois.
3. **Entrega.** O consumidor grava o resultado no SQLite e salva o próximo offset em um *checkpoint*. Se o processo cair entre essas operações, o mesmo evento pode chegar novamente. Essa garantia é conhecida como *at-least-once*.
4. **Deduplicação.** O consumidor compara tópico, versão do esquema e conteúdo quando encontra um UUID já utilizado. Uma repetição idêntica não altera o resultado. Um conteúdo conflitante vai para `dead_letters` antes de o consumidor avançar.

### Quando o consumidor fica lento

Cada partição aceita até 32 comandos na fila. Ao acumular 256 eventos ainda não processados, ela recusa novas publicações com HTTP `429` até reduzir o atraso. Essa pressão de volta ao produtor, chamada *backpressure*, também se aplica quando a fila ou o limite global de 64 requisições simultâneas está cheio.

Falhas de leitura ou do SQLite preservam o checkpoint. O consumidor espera 25 ms antes da primeira nova tentativa e dobra o intervalo até o máximo de 2 segundos.

### Quando o servidor reinicia

O motor percorre os segmentos, verifica os checksums e reconstrói o índice em memória. Ele pode remover um registro incompleto no fim do último segmento. Se detectar corrupção no meio do histórico, interrompe a abertura e informa a posição do erro. Preserve os arquivos antes de investigar uma falha.

## Benchmark

**Como o número de produtores afeta a vazão e o tempo de resposta?** Com eventos de 128 bytes, a API passou de 52,7 para 163,9 eventos por segundo ao aumentar de um para quatro produtores. Com 4 KiB, o p95 subiu de 28,4 para 74,2 ms.

| Conteúdo | Produtores | Eventos/s | Mediana | p95 | Pico de memória |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 B | 1 | 52,7 | 18,9 ms | 25,3 ms | 6.008 KiB |
| 128 B | 4 | 163,9 | 21,7 ms | 30,6 ms | 10.336 KiB |
| 4 KiB | 1 | 42,4 | 21,4 ms | 28,4 ms | 6.124 KiB |
| 4 KiB | 4 | 123,6 | 26,8 ms | 74,2 ms | 6.112 KiB |

Cada cenário fez 200 publicações HTTP em um servidor novo, com os consumidores ativos em Docker Linux. O p95 indica o tempo dentro do qual 95% das respostas chegaram. O teste mede a confirmação da gravação e termina antes de esperar pelo processamento de todos os pedidos. São amostras locais curtas, sensíveis ao desempenho do disco.

[Metodologia, crescimento em disco e resultados do Criterion](docs/benchmarks.md)

## API e métricas

O endereço local é `http://127.0.0.1:3000`.

| Método | Rota | Resultado |
| --- | --- | --- |
| POST | `/v1/topics/{topic}/events` | Grava um evento e devolve partição e offset |
| GET | `/v1/topics/{topic}/events?partition=2&from=0&limit=10` | Lê até dez registros a partir do offset 0 |
| GET | `/healthz` | Indica se o processo responde |
| GET | `/metrics` | Expõe contadores de gravações, leituras, sobrecarga e erros no formato Prometheus |

Exemplo de corpo JSON para `POST /v1/topics/orders/events` com `Content-Type: application/json`.

```json
{
  "key": "123456789",
  "event_id": "11111111-2222-4333-8444-555555555555",
  "schema_version": 1,
  "payload": "ORD-1042"
}
```

Em uma partição vazia, o servidor responde com `201 Created` e `{"partition":2,"offset":0}`. O campo `event_id` é opcional. Para repetir uma requisição com segurança no consumidor de demonstração, gere o UUID no cliente e reutilize-o em todas as tentativas do mesmo evento.

- O corpo JSON aceita até 512 KiB. A chave deve ter de 1 a 256 bytes. O conteúdo é uma string.
- A leitura usa por padrão `partition=0`, `from=0` e `limit=100`. A página termina ao atingir o limite de 1 a 100 eventos ou acumular 1 MiB de conteúdo. Continue pelo último offset recebido mais um.
- Os principais erros são parâmetros inválidos (`400`), tópico desconhecido (`404`), corpo grande demais (`413`), sobrecarga (`429`) e armazenamento indisponível (`503`).

## Escopo e limites

Este projeto demonstra processamento de eventos em um único servidor. O histórico fica em arquivos segmentados. O SQLite mantém os resultados, os checkpoints e os registros rejeitados.

- A API local opera sem autenticação ou TLS. Use dados sintéticos e mantenha a porta restrita à máquina local. No Compose, compartilhe a rede apenas com serviços confiáveis.
- A recuperação foi testada com encerramento forçado do processo. Quedas de energia, perda do disco e replicação entre máquinas ficam fora das garantias.
- O índice cresce em memória e os segmentos permanecem em disco. Não há retenção automática, cotas ou reenvio automático de eventos rejeitados.
- A deduplicação vale para o SQLite de demonstração. Integrações externas precisam implementar sua própria idempotência.

## Testes e documentação

```sh
rustup component add rustfmt clippy
cargo fmt --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

O [teste de ponta a ponta](tests/acceptance.py) simula consumidor bloqueado, sobrecarga, encerramento forçado, reparo do último registro, replay, duplicatas e corrupção. Os [comandos de reprodução](docs/benchmarks.md) incluem os testes em Linux e as medições de desempenho.

| Componente | Responsabilidade | Decisões técnicas |
| --- | --- | --- |
| [storage](crates/storage) | Formato dos registros e recuperação | [Segmentos](docs/adr/0001-storage.md) · [Recuperação](docs/adr/0002-recovery.md) |
| [engine](crates/engine) | Filas, partições e consumidores | [Publicação](docs/adr/0003-producer.md) · [Entrega](docs/adr/0004-consumers.md) |
| [server](crates/server) | API HTTP e métricas | [Observabilidade](docs/adr/0005-tooling.md) |
| [cli](crates/cli) | Publicação e leitura pelo terminal | [Demonstração](examples/orders.sh) |

Código original sob [licença MIT](LICENSE). As dependências mantêm suas próprias licenças.
