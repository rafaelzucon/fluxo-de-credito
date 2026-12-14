# Fluxo de Crédito

Solicitação **assíncrona** de produto de crédito com resposta por evento. O cliente pode pedir um produto mesmo que ele não esteja no seu catálogo. A API responde na hora com `202 Accepted` e uma mensagem padrão. A decisão do motor de crédito chega depois, por e-mail e por notificação push no app.

Stack: Java 21, Spring Boot 4, Apache Kafka, AWS SNS/SQS (LocalStack no ambiente local), Oracle 23, Resilience4j, Flyway e Docker Compose.

## Visão geral da solução

![Desenho da solução: infraestrutura, dados, resiliência e design patterns](docs/solucao.svg)

> Fonte do diagrama: [`docs/solucao.mmd`](docs/solucao.mmd). Os nomes entre «» são os design patterns de cada componente. As linhas pontilhadas são os caminhos de falha e de resiliência.

| Cor | Significado |
|---|---|
| Verde | Componente de aplicação (controller, serviço, consumidor) |
| Azul-claro tracejado | **Porta** de saída (interface da camada de aplicação) |
| Amarelo com borda grossa | **Decorator** com circuit breaker |
| Azul-escuro | **Adapter** de infraestrutura (Kafka, SNS, SMTP, HTTP) |
| Rosa | **Observer** do estado do circuit breaker |
| Roxo / laranja | Tópicos Kafka / recursos AWS |
| Vermelho | Dead letter topic / dead letter queue |
| Cinza | Dados (Oracle) |

### Fluxo principal

1. O app envia `POST /api/v1/solicitacoes`. A API converte o request no comando `NovaSolicitacao` e devolve `202 Accepted` com o id e a mensagem *"Em breve você receberá a resposta por e-mail e por notificação no app"*.
2. O `SolicitacaoService` grava a solicitação como `PENDENTE` (montada pelo **Builder**).
3. A solicitação é publicada no tópico `solicitacao-criada`, passando pela porta → decorator (circuit breaker `kafka-producer`) → adapter Kafka.
4. O motor de crédito consome o evento e aplica as regras em **Chain of Responsibility**.
5. O motor publica a decisão em `decisao-tomada`.
6. O `ConsumidorDecisaoTomada` consome a decisão.
7. Numa única transação, o `ProcessadorDecisao` grava a chave de idempotência e atualiza o status (com a guarda de transição) …
8. … e publica a `DecisaoCredito` no SNS (circuit breaker `sns-publisher`).
9. O SNS faz fan-out para as filas `fila-email` e `fila-push`, e o serviço de notificações consome as duas.
10. O `ProcessadorNotificacao` escolhe a **Strategy** do canal. Ela chega envolvida pelo decorator de circuit breaker, monta o texto com o **Template Method** do canal e envia pelo provedor.

Diagramas complementares em `docs/`:

| Diagrama | Conteúdo |
|---|---|
| [Sequência](docs/sequencia.svg) | Fluxo ponta a ponta com os desvios de circuit breaker |
| [Falhas](docs/falhas.svg) | Retry + DLT no Kafka, visibility timeout + DLQ no SQS, idempotência |
| [Circuit breaker](docs/circuit-breaker.svg) | Estados FECHADO → ABERTO → MEIO-ABERTO e o efeito de cada um |
| [Arquitetura (resumo)](docs/arquitetura.svg) | Visão de componentes sem os detalhes internos |

## Módulos

| Módulo | Porta | Responsabilidade |
|---|---|---|
| `solicitacao-service` | 8080 | API REST, persistência da solicitação, publicação no Kafka, consumo da decisão e publicação no SNS |
| `motor-credito-simulador` | 8082 | Simula o motor de crédito: consome `solicitacao-criada`, decide e publica `decisao-tomada` |
| `notificacao-service` | 8081 | Consome as filas SQS e envia e-mail (SMTP) e push (HTTP) com idempotência por canal |

### Organização dos pacotes (portas e adaptadores)

```text
br.com.fluxocredito.solicitacao
├── api                 # controller, DTOs HTTP, tratamento de erros (ProblemDetail)
├── aplicacao           # casos de uso: SolicitacaoService, ProcessadorDecisao, RepublicadorSolicitacoesPendentes
│   └── porta           # portas de saída: PublicadorSolicitacaoCriada, PublicadorDecisaoCredito
├── dominio             # Solicitacao (+ Builder), StatusSolicitacao, Decisao, exceções de domínio
├── eventos             # contratos dos eventos: SolicitacaoCriada, DecisaoTomada, DecisaoCredito
├── config              # composição dos beans (PublicadoresConfig), propriedades, nomes dos circuit breakers
└── infra
    ├── kafka           # adapter de publicação, consumidor com retry/DLT, controle do consumer
    ├── sns             # adapter de publicação no SNS
    ├── resiliencia     # decorators de circuit breaker
    └── idempotencia    # registro de chaves (JDBC + UNIQUE)

br.com.fluxocredito.notificacao
├── aplicacao           # ProcessadorNotificacao e a interface EnviadorNotificacao (Strategy/porta)
├── dominio             # DecisaoCredito, Canal, MensagemCliente, ModeloMensagem (+ e-mail, push)
├── config              # composição dos enviadores (EnviadoresConfig), propriedades
└── infra
    ├── email | push    # adapters dos provedores
    ├── resiliencia     # decorator de circuit breaker por canal
    ├── sqs             # consumidores das filas e controle dos listeners
    └── idempotencia    # registro de envio (JDBC + UNIQUE)

br.com.fluxocredito.motor
├── MotorDecisao, MotorCreditoListener, ConsultaFatoresElegibilidade
└── regras              # RegraElegibilidade (Chain of Responsibility) e as regras concretas
```

A camada `aplicacao` não importa nada de `infra` nem de `api`: ela depende só das portas e do domínio. Os adapters e decorators são criados nas classes `*Config`. Só os decorators viram beans, então nenhum componente recebe um publicador ou enviador sem circuit breaker.

## Design patterns

### Criacionais

| Padrão | Onde | Por quê |
|---|---|---|
| **Builder** | `Solicitacao.builder()…build()` | Monta a entidade com nomes explícitos em vez de seis parâmetros posicionais. Valida campos obrigatórios e valor positivo no `build()`, e sempre gera id, status `PENDENTE` e datas. |
| Static Factory Method | `SolicitacaoCriada.de()`, `DecisaoCredito.de()`, `SolicitacaoResponse.de()`, `SolicitacaoAceitaResponse.para()` | Dá nome à conversão entre entidade, evento e DTO. |
| Factory Method (`@Bean`) | `PublicadoresConfig`, `EnviadoresConfig`, `Clocks`, `PushConfig` | O container cria os objetos já compostos (adapter + decorator). |
| Singleton (escopo do Spring) | Todos os `@Component`/`@Service` e o `Clock` | Uma instância por contexto sem `getInstance()` estático. Isso permite injetar um `Clock` fixo nos testes. |

### Estruturais

| Padrão | Onde | Por quê |
|---|---|---|
| **Adapter** | `PublicadorSolicitacaoCriadaKafka`, `PublicadorDecisaoSns`, `EnviadorEmail`, `EnviadorPush` | Traduzem as portas da aplicação para KafkaTemplate, SnsClient, JavaMailSender e RestClient. Trocar de broker ou provedor (por exemplo, Azure Service Bus) mexe só na infraestrutura. |
| **Decorator** | `PublicadorSolicitacaoCriadaComCircuitBreaker`, `PublicadorDecisaoComCircuitBreaker`, `EnviadorNotificacaoComCircuitBreaker` | Acrescentam o circuit breaker sem que os adapters saibam dele. A política de resiliência fica num só lugar e é testada isoladamente. |
| Proxy | Circuit breaker (proxy de proteção) e `@Transactional` (proxy do Spring) | Controlam o acesso ao objeto real: fail fast com o circuito aberto e transação em volta do processamento. |

### Comportamentais

| Padrão | Onde | Por quê |
|---|---|---|
| **Strategy** | `EnviadorNotificacao` + `EnumMap<Canal, EnviadorNotificacao>` no `ProcessadorNotificacao` | Cada canal é uma estratégia. Um canal novo (SMS, WhatsApp) exige uma classe e um valor no enum, sem alterar o processador. |
| **Chain of Responsibility** | `RegraElegibilidade` → `RegraRestricaoCadastral` → `RegraScoreMinimo` → `RegraLimiteDisponivel` | A primeira regra que nega encerra a avaliação com o motivo, e chegar ao fim da cadeia significa aprovação. A ordem vem de `@Order`, e uma regra nova é só um `@Component`. |
| **Template Method** | `ModeloMensagem.montar()` com `ModeloMensagemEmail` e `ModeloMensagemPush` | A sequência é fixa (formatar valor → corpo por decisão → rodapé) e o formato varia por canal: e-mail completo com saudação, push curto. |
| Template Method (framework) | `KafkaConfig extends RetryTopicConfigurationSupport` | Sobrescreve o hook `configureBlockingRetries` para fazer retry bloqueante quando o circuito está aberto. |
| **Observer** | `ControleConsumidorDecisao` e `ControleListeners` assinam `onStateTransition` dos circuit breakers | Pausam ou param os consumidores quando o circuito abre e os retomam em MEIO-ABERTO, sem acoplar o circuit breaker aos listeners. |
| Command | Lambdas `Runnable` passadas a `executeRunnable` | A chamada vira um objeto que o circuit breaker decide executar ou recusar. |

### Padrões de integração e resiliência

| Padrão | Onde |
|---|---|
| Circuit Breaker | 4 instâncias Resilience4j: `kafka-producer`, `sns-publisher`, `email-provider`, `push-provider` |
| Idempotent Consumer | `chave_idempotencia` e `envio_notificacao` com constraint UNIQUE, gravadas via JDBC na mesma transação |
| Retry Topic + Dead Letter Topic | `@RetryableTopic` (`*-retry`, `*-dlt`) nos dois consumidores Kafka |
| Dead Letter Queue | Redrive policy das filas SQS (`maxReceiveCount = 3`) |
| Publish-Subscribe / Fan-out | Tópicos Kafka e SNS → SQS (uma cópia por canal) |
| Polling Publisher | `RepublicadorSolicitacoesPendentes` republica `PENDENTE_PUBLICACAO` a cada 15 s |
| Repository | `SolicitacaoRepository` (Spring Data JPA) |
| Ports and Adapters | Portas em `aplicacao.porta` e `EnviadorNotificacao`; adapters em `infra` |

## Dados

Banco Oracle 23 Free (PDB `FREEPDB1`) com um schema por serviço, versionado pelo Flyway.

| Schema | Tabela | Uso |
|---|---|---|
| `solicitacao` | `solicitacao` | Solicitação, status (`PENDENTE`, `PENDENTE_PUBLICACAO`, `APROVADA`, `NEGADA`), motivo e datas. `@Version` faz lock otimista. Índice em `(status, criado_em)` para o job de republicação. |
| `solicitacao` | `chave_idempotencia` | Chave `decisao-tomada:{solicitacaoId}` com UNIQUE: cada decisão é processada uma vez. |
| `notificacao` | `envio_notificacao` | Chave `{canal}:{solicitacaoId}` com UNIQUE: no máximo um envio confirmado por canal. |

Transições de status:

```text
PENDENTE ──(falha ou CB aberto ao publicar)──► PENDENTE_PUBLICACAO ──(republicado)──► PENDENTE
PENDENTE / PENDENTE_PUBLICACAO ──(decisão)──► APROVADA | NEGADA   (estado final)
```

Uma decisão para solicitação já decidida lança `DecisaoJaRegistradaException`. Essa exceção não entra no retry e a mensagem vai direto para `decisao-tomada-dlt`.

## Resiliência

### Circuit breakers

Configuração comum: janela de 10 chamadas, mínimo de 5, abre com 50% de falhas ou 50% de chamadas lentas (> 2 s), fica 30 s aberto e testa com 3 chamadas em MEIO-ABERTO.

| Instância | Protege | Com o circuito aberto |
|---|---|---|
| `kafka-producer` | Publicação de `SolicitacaoCriada` | A API responde 202 do mesmo jeito. A solicitação fica `PENDENTE_PUBLICACAO` e o job a republica quando o circuito deixa de estar aberto. |
| `sns-publisher` | Publicação da decisão no SNS | Rollback (a chave é liberada), retry bloqueante sem gastar tentativas e consumers de `decisao-tomada` pausados até MEIO-ABERTO. |
| `email-provider` | SMTP | Rollback, `ChangeMessageVisibility` (30 s) e o listener de `fila-email` parado até MEIO-ABERTO. |
| `push-provider` | Provedor de push | O mesmo comportamento, no listener de `fila-push`. Os canais são independentes. |

### Retries e mensagens mortas

| Onde | Política |
|---|---|
| `solicitacao-criada` / `decisao-tomada` | 1 tentativa + 3 no tópico `-retry` (intervalo de 5 s), depois o `-dlt`. Payload inválido (e, em `decisao-tomada`, decisão já registrada) vai direto ao DLT. |
| `fila-email` / `fila-push` | A mensagem só é apagada em caso de sucesso. Senão, reaparece após o visibility timeout e vai para a `-dlq` no 3º recebimento. |

O estado dos circuitos fica exposto em `/actuator/health`, `/actuator/circuitbreakers` e `/actuator/circuitbreakerevents`.

## Como executar

Pré-requisito: Docker com Compose.

```bash
docker compose up --build -d          # sobe infraestrutura + 3 serviços (roda os testes no build)
SKIP_TESTS=true docker compose up --build -d   # build mais rápido, sem testes
```

| Serviço | Endereço |
|---|---|
| API de solicitações | <http://localhost:8080/api/v1/solicitacoes> |
| E-mails enviados (Mailpit) | <http://localhost:8025> |
| Requisições de push recebidas (WireMock) | <http://localhost:8089/__admin/requests> |
| Health / circuit breakers | <http://localhost:8080/actuator/health> (e nas portas 8081 e 8082) |

Criar uma solicitação:

```bash
curl -i -X POST http://localhost:8080/api/v1/solicitacoes \
  -H 'Content-Type: application/json' \
  -d '{"clienteId":"cliente-1","produtoCodigo":"CARTAO-GOLD","valorSolicitado":5000.00,
       "email":"cliente@exemplo.com","tokenDispositivo":"token-123"}'
```

Consultar o status (use o `solicitacaoId` da resposta):

```bash
curl http://localhost:8080/api/v1/solicitacoes/{solicitacaoId}
```

O simulador do motor é determinístico, para facilitar testes manuais:

- um `clienteId` que começa com `restrito` é negado por **restrição cadastral**;
- para os demais, o score (300 a 1000) e o limite (R$ 1.000 a R$ 50.000) são derivados do hash do `clienteId`. A decisão depende de score ≥ 500 e de valor ≤ limite.

### Testes

```bash
mvn verify               # testes unitários + testes de integração (precisa de Docker)
mvn verify -DskipITs     # só os testes unitários
```

- **Testes unitários** (`*Test`, Surefire): usam Mockito, `MockRestServiceServer` e `CircuitBreakerRegistry` em memória, sem infraestrutura.
- **Testes de integração** (`*IT`, Failsafe): sobem os serviços reais com [Testcontainers](https://testcontainers.com) e usam as mesmas imagens e o mesmo script de inicialização do LocalStack do `docker compose`. Sem Docker, eles são ignorados automaticamente (`@Testcontainers(disabledWithoutDocker = true)`).

| Teste | Containers | O que verifica |
|---|---|---|
| `FluxoSolicitacaoIT` | Oracle, Kafka, LocalStack | API → Oracle → `solicitacao-criada`; decisão no Kafka → status atualizado → SNS com fan-out para as duas filas SQS; decisão duplicada e contraditória ignorada pela chave de idempotência; payload inválido direto no DLT |
| `MotorCreditoIT` | Kafka | Cadeia de regras aprovando e negando via Kafka; payload inválido esgota o retry e cai no DLT |
| `FluxoNotificacaoIT` | Oracle, LocalStack, Mailpit, WireMock | SNS → e-mail (Mailpit) e push (WireMock); mensagem duplicada não reenvia; com o provedor de push respondendo 503, o circuito abre e para o listener, e depois volta e entrega tudo sem nada ir para a DLQ |

A primeira execução baixa as imagens (o Oracle tem cerca de 3 GB), e o Oracle leva por volta de 1 minuto para subir.

## Limitações conhecidas

- **Publicação sem outbox transacional.** A solicitação é gravada como `PENDENTE` e só depois publicada no Kafka. Se o processo cair entre a gravação e a publicação, ela fica `PENDENTE` sem evento, e o job de republicação não a encontra, porque só procura `PENDENTE_PUBLICACAO`. A correção é um Transactional Outbox: gravar como `PENDENTE_PUBLICACAO` (ou numa tabela de outbox), marcar `PENDENTE` após o ack e fazer o job ignorar registros recentes.
- **Envio de notificação at-least-once.** Se o provedor aceitar o envio e o commit da chave falhar depois, a mensagem é reprocessada e o cliente pode receber a notificação duas vezes.
- **Motor simulado.** `ConsultaFatoresElegibilidade` não consulta bureau nem cadastro reais.
