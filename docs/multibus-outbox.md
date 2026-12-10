# MultiBus Outbox — Transactional Outbox por bus (EF Core)

## Visão Geral

Esta extensão adiciona suporte ao **Transactional Outbox pattern** para cenários **MultiBus**, ou seja, quando a aplicação registra mais de um bus ao mesmo tempo (por exemplo, um bus primário em RabbitMQ e um bus secundário em Amazon SQS/SNS).

Ela vive no pacote `IATec.Shared.Net.EventBus.EntityFrameworkCore` e é composta por duas capacidades independentes, que podem ser usadas juntas ou separadamente:

1. **Outbox tipado por bus** (`AddMultiBusEntityFrameworkOutbox<TBus, TDbContext>`): dá a um bus adicional (tipado, como `ISnsBus`) o seu próprio outbox/inbox do EF Core, com `DbContext` e serviço de entrega (delivery service) próprios — totalmente independentes do bus padrão (`IBus`).
2. **Enlistamento transacional de um segundo `DbContext`** (`AddDbContextTransactionEnlister` + `UseEnlistDbContextTransaction`): permite que a escrita num `DbContext` secundário participe da mesma transação do outbox do consumer que roda sobre um `DbContext` primário, tornando as duas escritas atômicas.

## O problema que resolve

O outbox transacional do MassTransit no modo single-bus assume **um** `IBus` e **um** `DbContext`. A infraestrutura padrão (`AddEntityFrameworkOutbox<TDbContext>` + `UseBusOutbox`) registra o provedor de contexto de bus e o delivery service contra o `IBus` padrão.

Isso cria dois problemas quando você tem **dois bus**:

- **As tabelas de outbox são por bus.** Dois bus não podem compartilhar as mesmas tabelas `OutboxState` / `OutboxMessage`, porque cada delivery service drena a sua própria fila de mensagens pendentes e as entrega ao seu próprio transporte. Se compartilhassem a tabela, um delivery service tentaria entregar mensagens destinadas ao outro transporte.
- **O `UseBusOutbox` padrão só enxerga o `IBus`.** Um `publish`/`send` feito fora de um consumer (por exemplo num controller/request) só é interceptado e gravado no outbox para o bus padrão. Para o segundo bus (tipado), não há interceptação — a mensagem iria direto ao broker, sem garantia transacional.

A extensão resolve isso parametrizando toda a configuração do outbox por `TBus` e `TDbContext`:

- O provedor de contexto de bus (`IScopedBusContextProvider<TBus>`) é substituído **apenas para o bus tipado**, deixando o `IBus` padrão intacto.
- O delivery service (`MultiBusBusOutboxDeliveryService<TBus, TDbContext>`) e as opções (`MultiBusOutboxDeliveryServiceOptions<TBus>`) são registrados por bus, cada um drenando o seu próprio `DbContext`.
- O inbox cleanup service e as opções do outbox continuam chaveados por `TDbContext`, exatamente como no modo single-bus.

Resultado: cada bus tem o seu outbox isolado, no seu próprio conjunto de tabelas, com o seu próprio delivery service — e um `send`/`publish` para o bus tipado (dentro ou fora de um consumer) é gravado como `OutboxMessage` no `DbContext` correto e entregue depois, de forma assíncrona e confiável.

## Pré-requisitos

- **`DbContext` separado por bus.** Cada bus que terá outbox precisa do seu próprio `DbContext` com as entidades transacionais registradas via `modelBuilder.AddTransactionalOutboxEntities()`. Use schemas diferentes se os dois `DbContext` apontarem para o mesmo banco (por exemplo, o bus secundário no schema `sns`).
- **Bus tipado.** O bus adicional deve ser registrado como um bus tipado (`AddMassTransit<TBus>(...)`), onde `TBus : class, IBus`.
- **Provider relacional com transações.** A infraestrutura de outbox usa transações do EF Core. Em SQL Server, PostgreSQL e MySQL isso funciona nativamente.

---

## Capacidade 1 — Outbox tipado por bus

### Definição do bus tipado

```csharp
namespace ExemploMultiBusOutbox.Buses;

using MassTransit;

// Marcador do segundo bus. Qualquer interface que estenda IBus serve.
public interface ISnsBus : IBus
{
}
```

### `DbContext` do segundo bus

Isole as tabelas de outbox do segundo bus num schema próprio para não colidir com as do bus padrão.

```csharp
using MassTransit;
using Microsoft.EntityFrameworkCore;

public class SnsOutboxDbContext : DbContext
{
    public SnsOutboxDbContext(DbContextOptions<SnsOutboxDbContext> options) : base(options)
    {
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        // Outbox do segundo bus isolado no schema "sns".
        modelBuilder.HasDefaultSchema("sns");

        // Cria InboxState / OutboxState / OutboxMessage neste DbContext.
        modelBuilder.AddTransactionalOutboxEntities();
    }
}
```

### Registro

Dentro de `AddMassTransit<TBus>(...)`, troque a chamada de outbox padrão por `AddMultiBusEntityFrameworkOutbox<TBus, TDbContext>`:

```csharp
builder.Services.AddDbContext<SnsOutboxDbContext>(o => o.UseSqlServer(connectionString));

builder.Services.AddMassTransit<ISnsBus>(x =>
{
    x.AddMultiBusEntityFrameworkOutbox<ISnsBus, SnsOutboxDbContext>(o =>
    {
        o.UseSqlServer(enableSchemaCaching: false);
        o.QueryDelay = TimeSpan.FromSeconds(10);

        // Ativa o bus outbox para ESTE bus tipado: publish/send feitos fora de um consumer
        // são gravados como OutboxMessage no SnsOutboxDbContext em vez de ir direto ao broker.
        o.UseBusOutbox();
    });

    x.UsingAmazonSqs((context, cfg) =>
    {
        // ... configuração do transporte SQS/SNS
    });
});
```

A assinatura é:

```csharp
public static void AddMultiBusEntityFrameworkOutbox<TBus, TDbContext>(
    this IBusRegistrationConfigurator<TBus> configurator,
    Action<IEntityFrameworkOutboxConfigurator>? configure = null)
    where TBus : class, IBus
    where TDbContext : DbContext
```

### Opções disponíveis

O delegate `configure` recebe um `IEntityFrameworkOutboxConfigurator`, com os mesmos ajustes do outbox single-bus:

| Opção | Padrão | Descrição |
|---|---|---|
| `QueryDelay` | 10s | Intervalo entre varreduras do delivery service procurando mensagens pendentes. |
| `QueryMessageLimit` | 100 | Máximo de mensagens lidas por varredura. |
| `QueryTimeout` | 30s | Timeout da query de varredura. |
| `DuplicateDetectionWindow` | 30min | Janela de detecção de duplicatas (inbox). |
| `IsolationLevel` | RepeatableRead | Nível de isolamento da transação do outbox. |
| `UseSqlServer()` / `UsePostgres()` | — | Provider do lock statement. |
| `DisableInboxCleanupService()` | — | Desabilita o serviço de limpeza do inbox. |

Dentro de `UseBusOutbox(...)` há ainda:

| Opção | Padrão | Descrição |
|---|---|---|
| `MessageDeliveryLimit` | 100 | Mensagens entregues por ciclo pelo delivery service. |
| `MessageDeliveryTimeout` | 10s | Timeout de envio ao transporte. |
| `DisableDeliveryService()` | — | Registra o outbox sem subir o delivery service (útil se outra instância faz a entrega). |

### Publicando pelo bus tipado com outbox

Para que um `send`/`publish` seja gravado no outbox do segundo bus, use o `ISendEndpointProvider`/`IPublishEndpoint` **daquele bus**. Em um consumer do bus primário, injete-os via `Bind<TBus, TService>`:

```csharp
using MassTransit;
using MassTransit.DependencyInjection;

public class PedidoRecebidoConsumer : IConsumer<PedidoRecebido>
{
    readonly SnsOutboxDbContext _snsDb;
    readonly ISnsBus _snsBus;
    readonly Bind<ISnsBus, ISendEndpointProvider> _snsSendEndpointProvider;

    public PedidoRecebidoConsumer(
        SnsOutboxDbContext snsDb,
        ISnsBus snsBus,
        Bind<ISnsBus, ISendEndpointProvider> snsSendEndpointProvider)
    {
        _snsDb = snsDb;
        _snsBus = snsBus;
        _snsSendEndpointProvider = snsSendEndpointProvider;
    }

    public async Task Consume(ConsumeContext<PedidoRecebido> context)
    {
        // Resolve o endereço do tópico pelo próprio ISnsBus.
        if (!_snsBus.Topology.TryGetPublishAddress<PedidoEventoIntegracao>(out var destinationAddress))
            throw new InvalidOperationException("Não foi possível resolver o endereço do tópico");

        // Como o outbox está ativo para o ISnsBus, este Send grava uma OutboxMessage no
        // SnsOutboxDbContext em vez de ir direto ao broker.
        var endpoint = await _snsSendEndpointProvider.Value.GetSendEndpoint(destinationAddress);
        await endpoint.Send(new PedidoEventoIntegracao { PedidoId = context.Message.PedidoId }, context.CancellationToken);

        // Persiste a OutboxMessage. O delivery service do ISnsBus a entrega depois.
        await _snsDb.SaveChangesAsync(context.CancellationToken);
    }
}
```

> `Bind<TBus, TService>` está no namespace `MassTransit.DependencyInjection`. Ele resolve o serviço (`ISendEndpointProvider`, `IPublishEndpoint`, etc.) no escopo do bus tipado indicado.

---

## Capacidade 2 — Enlistamento transacional de um segundo DbContext

Em alguns cenários você quer que a escrita num `DbContext` secundário seja **atômica com o outbox do consumer** que roda sobre um `DbContext` primário — ou seja, ou tudo é commitado junto, ou nada.

Isso é feito enlistando o `DbContext` secundário na transação já aberta pelo outbox do consumer sobre o `DbContext` primário.

### Requisito crítico: conexão compartilhada

Os dois `DbContext` **devem compartilhar a mesma `DbConnection` scoped**. Caso contrário não há transação comum para enlistar. Em SQL Server, usar conexões separadas exigiria MSDTC (transações distribuídas), que **não** é suportado.

### Registro

```csharp
builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<MeuConsumer>();

    // Outbox do consumer sobre o DbContext primário.
    x.AddEntityFrameworkOutbox<PrimaryDbContext>(o => o.UseSqlServer());

    // Registra o enlister que fará o SecondaryDbContext participar da transação do outbox.
    x.AddDbContextTransactionEnlister<PrimaryDbContext, SecondaryDbContext>();

    x.UsingRabbitMq((context, cfg) =>
    {
        cfg.ReceiveEndpoint("minha-fila", e =>
        {
            e.UseEntityFrameworkOutbox<PrimaryDbContext>(context);

            // Enlista o SecondaryDbContext na transação do outbox ANTES do consumer rodar,
            // e faz o SaveChanges do SecondaryDbContext DEPOIS do consumer, dentro da mesma transação.
            e.UseEnlistDbContextTransaction(context);

            e.ConfigureConsumer<MeuConsumer>(context);
        });
    });
});
```

Assinaturas:

```csharp
public static IBusRegistrationConfigurator AddDbContextTransactionEnlister<TPrimaryDbContext, TSecondaryDbContext>(
    this IBusRegistrationConfigurator configurator)
    where TPrimaryDbContext : DbContext
    where TSecondaryDbContext : DbContext;

public static void UseEnlistDbContextTransaction(
    this IConsumePipeConfigurator configurator,
    IRegistrationContext context);
```

### Como funciona

O `UseEnlistDbContextTransaction` adiciona um consume filter que:

1. **Antes do consumer**: enlista o `DbContext` secundário na transação ambiente aberta pelo outbox do consumer sobre o `DbContext` primário.
2. **Executa o consumer**: que escreve no `DbContext` secundário (e, se for o caso, publica pelo segundo bus).
3. **Depois do consumer, ainda dentro da transação**: faz o `SaveChanges` do `DbContext` secundário, para que as escritas sejam enviadas dentro da transação compartilhada e commitadas junto pelo outbox do consumer.

Se o consumer lançar exceção, o passo 3 não é alcançado e tudo sofre rollback. É **no-op** quando não há transação ambiente no `DbContext` primário (por exemplo, se o outbox do consumer não estiver configurado naquele endpoint). Nesse caso, você precisa fazer o `SaveChanges` do contexto secundário manualmente.

---

## Com ou sem enlistamento: duas abordagens

As duas capacidades acima permitem dois desenhos distintos. Escolha conforme a garantia de atomicidade que você precisa.

### A. Outbox tipado SEM enlistamento (transações independentes)

O consumer do bus primário persiste o `DbContext` secundário com um `SaveChanges` manual, numa transação própria. As escritas do `DbContext` secundário (status + `OutboxMessage` do segundo bus) são atômicas **entre si**, mas **não** com o processamento do consumer primário.

- **Vantagem**: `DbContext` totalmente independentes, sem exigência de conexão compartilhada. Funciona bem e é mais simples de configurar.
- **Implicação**: como as transações são separadas, o processamento do consumer e a gravação no outbox do segundo bus podem divergir em caso de falha entre os dois commits. **O consumo do segundo bus / webhook deve ser idempotente.**

Esse é o desenho usado no projeto de exemplo `ExemploMultiBusOutbox`.

### B. Outbox tipado COM enlistamento (atomicidade total)

Usa a Capacidade 2 para que a escrita do `DbContext` secundário participe da transação do outbox do consumer. Tudo é commitado junto.

- **Vantagem**: atomicidade de ponta a ponta entre o processamento do consumer primário e o outbox do segundo bus.
- **Custo**: exige a conexão compartilhada entre os dois `DbContext` (ver requisito crítico acima).

---

## Exemplo completo (MultiBus RabbitMQ + SNS)

Configuração de uma API com bus primário RabbitMQ (outbox do consumer) e bus secundário SNS (outbox tipado), na abordagem **A** (sem enlistamento):

```csharp
var builder = WebApplication.CreateBuilder(args);
var connectionString = builder.Configuration.GetConnectionString("SqlServer")!;

builder.Services.AddDbContext<RabbitOutboxDbContext>(o => o.UseSqlServer(connectionString));
builder.Services.AddDbContext<SnsOutboxDbContext>(o => o.UseSqlServer(connectionString));

// Bus PRIMÁRIO: RabbitMQ
builder.Services.AddMassTransit(x =>
{
    x.AddConsumer<PedidoRecebidoConsumer>();

    x.AddEntityFrameworkOutbox<RabbitOutboxDbContext>(o =>
    {
        o.UseSqlServer(enableSchemaCaching: false);
        o.QueryDelay = TimeSpan.FromSeconds(10);
        o.UseBusOutbox();
    });

    x.UsingRabbitMq((context, cfg) =>
    {
        var rabbit = builder.Configuration.GetSection("RabbitMq");
        cfg.Host(rabbit["Host"], rabbit["VirtualHost"], h =>
        {
            h.Username(rabbit["Username"]!);
            h.Password(rabbit["Password"]!);
        });

        cfg.ReceiveEndpoint("pedido-recebido", e =>
        {
            e.UseEntityFrameworkOutbox<RabbitOutboxDbContext>(context);
            e.ConfigureConsumer<PedidoRecebidoConsumer>(context);
        });
    });
});

// Bus SECUNDÁRIO: Amazon SQS/SNS com outbox tipado
builder.Services.AddMassTransit<ISnsBus>(x =>
{
    x.AddMultiBusEntityFrameworkOutbox<ISnsBus, SnsOutboxDbContext>(o =>
    {
        o.UseSqlServer(enableSchemaCaching: false);
        o.QueryDelay = TimeSpan.FromSeconds(10);
        o.UseBusOutbox();
    });

    x.UsingAmazonSqs((context, cfg) =>
    {
        var aws = builder.Configuration.GetSection("Aws");
        cfg.Host(aws["Region"], h =>
        {
            h.AccessKey(aws["AccessKey"]!);
            h.SecretKey(aws["SecretKey"]!);
        });

        cfg.SubscribeTopicToHttpEndpoint<PedidoEventoIntegracao>(
            builder.Configuration["Sns:WebhookUrl"]!, s =>
            {
                s.RawMessageDelivery = false;
                s.DeadLetterQueueEnabled = true;
            });
    });
});

var app = builder.Build();

// Iniciar o segundo bus explicitamente (o host inicia o bus padrão automaticamente).
if (app.Services.GetRequiredService<ISnsBus>() is IBusControl snsControl)
    await snsControl.StartAsync();

app.Run();
```

> **Atenção ao start do segundo bus.** O host do MassTransit inicia automaticamente apenas o bus padrão (`IBus`). O bus tipado (`ISnsBus`) precisa ser iniciado explicitamente, como mostrado acima, para que o seu delivery service drene o outbox.

## Referência de API

Pacote: `IATec.Shared.Net.EventBus.EntityFrameworkCore`

| Membro | Tipo | Finalidade |
|---|---|---|
| `AddMultiBusEntityFrameworkOutbox<TBus, TDbContext>` | extensão de `IBusRegistrationConfigurator<TBus>` | Configura o outbox do EF Core para um bus tipado. |
| `AddDbContextTransactionEnlister<TPrimary, TSecondary>` | extensão de `IBusRegistrationConfigurator` | Registra o enlister do `DbContext` secundário na transação do outbox do consumer. |
| `UseEnlistDbContextTransaction` | extensão de `IConsumePipeConfigurator` | Adiciona o filtro que enlista e faz `SaveChanges` do `DbContext` secundário dentro da transação. |

## Notas de compatibilidade

- O pacote tem como alvo `net8.0`, `net9.0` e `net10.0`.
- Em `net8.0` depende de `Microsoft.EntityFrameworkCore.Relational` 8.0.x; em `net9.0`, 9.0.x; em `net10.0`, 10.0.x. Não é necessário migrar o target framework da aplicação para usar o pacote.
