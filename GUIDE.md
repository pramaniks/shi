# Shi — Workflow Service Guide

Shi is a workflow service for long-running business processes. You define **workflows** (orchestration logic) and **tasks** (individual units of work), register **workers** that execute them, and use the **client API** to start, monitor, and control runs.

This guide is written for application teams consuming Shi. It does not describe internal engine details.

---

## What Shi gives you

| Concept | What it means for you |
|--------|------------------------|
| **Workflow** | Durable process that can run for seconds or years, survive restarts, and coordinate tasks |
| **Task** | A single unit of work (API call, database update, file processing, etc.) executed by a worker |
| **Worker** | A running service that picks up work from a **queue** and executes workflows/tasks |
| **Queue** | A logical name that routes work (for example `"orders"`) — workers listen on it; clients target it when starting workflows. Not created separately. See [How workers, queues, and the engine connect](#how-workers-queues-and-the-engine-connect). |
| **Client** | API your app uses to start workflows, send signals, read status, cancel, etc. |

---

## Example — Offer workflow event history

Shi's **Event History** view shows how a production workflow progresses over time — orchestration steps, task workers, retries, and the durable event log.

The screenshot below is from an **Offer workflow** run on queue `OfferWorkflowQueue`. The timeline shows sequential steps (2 → 3 → 4 → 5), each lasting about two minutes, coordinated by `OfferApprovalProcessor` and `OfferProcessor` task workers.

![Offer workflow event history — Shi Event History UI](./assets/offer-workflow-event-history.png)

| What you see | Meaning |
|--------------|---------|
| **Timeline bars** | Sequential workflow steps with duration (e.g. step 2 · 2m) |
| **Green markers** | Task worker invocations — `OfferApprovalProcessor`, `OfferProcessor` |
| **Event log** | Full durable history — scheduled, started, timed out, failed, terminated |
| **Queue** | `OfferWorkflowQueue` — where the orchestrator picks up work |

```mermaid
flowchart TD
    A([Workflow started<br/>OfferWorkflowQueue]) --> B[OfferApprovalProcessor]
    B --> C[Step 2 · ~2m]
    C --> D[Step 3 · ~2m]
    D --> E[Step 4 · ~2m]
    E --> F[Step 5 · ~2m]
    F --> G[OfferProcessor]
    G --> H([Complete / terminate])
```

Every step and event is persisted — if a worker restarts or a process crashes, Shi replays from the event history and continues from the last completed step.

---

## Workflow vs task — where logic lives

This is the most important mental model.

| | **Workflow** | **Task** |
|---|-------------|----------|
| **Role** | Process coordinator | Business worker |
| **Contains** | *When* things happen, *in what order*, waits, signals, retries | *What* actually happens — API calls, DB, files, calculations |
| **Runs on** | Orchestrator (e.g. queue `"orders"`) | Task worker (e.g. queue `"inventory"`) |
| **Example** | “After approval, call inventory, then shipping, then billing” | “Reserve stock in warehouse system” |

**Your main business logic should live in tasks.** The workflow should stay thin — it coordinates tasks and handles process rules (timers, human approval, etc.), not heavy business code.

```csharp
// Workflow — thin coordinator (process logic only)
[WorkflowDefinition("order-processing")]
public sealed class OrderWorkflow : WorkflowBase
{
    [WorkflowEntryPoint]
    public async Task<string> RunAsync(OrderInput input)
    {
        await WaitUntilAsync(() => _approved);   // process: wait for human

        var prepared = await ExecuteTaskAsync<InventoryTask, string>(
            t => t.PrepareAsync(input.OrderId),
            new TaskOptions { Queue = "inventory" });

        var shipped = await ExecuteTaskAsync<ShippingTask, string>(
            t => t.ShipAsync(input.OrderId),
            new TaskOptions { Queue = "shipping" });

        return await ExecuteTaskAsync<BillingTask, string>(
            t => t.ChargeAsync(input.OrderId),
            new TaskOptions { Queue = "billing" });
    }
}

// Task — real business logic lives here
public sealed class InventoryTask
{
    [WorkflowTask("prepare-order")]
    public async Task<string> PrepareAsync(string orderId)
    {
        // Call warehouse API, update database, etc.
    }
}
```

A workflow can call **one or many tasks**, on the **same queue or different queues**.

### Where “3 tasks in this order” is defined

This is the piece that ties the orchestrator to the plan.

**The task list and execution order are defined in `OrderWorkflow` code** — not in `AddWorkflowWorker`, not in the API, not in the task workers.

```csharp
// OrderWorkflow.cs — THIS is the plan
public async Task<string> RunAsync(OrderInput input)
{
    await WaitUntilAsync(() => _approved);          // 1. wait for approval

    var prepared = await ExecuteTaskAsync<InventoryTask, ...>(...);  // 2. inventory task
    var shipped  = await ExecuteTaskAsync<ShippingTask, ...>(...);   // 3. shipping task (after inventory finishes)
    return await ExecuteTaskAsync<BillingTask, ...>(...);            // 4. billing task (after shipping finishes)
}
```

Because these are normal `await` calls **in sequence**, Shi guarantees: inventory completes → then shipping → then billing. That ordering is your C# code in `OrderWorkflow`.

| Question | Answer |
|----------|--------|
| **Where are the 3 tasks listed?** | In `OrderWorkflow.RunAsync` — three `ExecuteTaskAsync` calls |
| **Where is the order defined?** | Top-to-bottom in that method (`await` one after another) |
| **What does `AddWorkflow<OrderWorkflow>()` do?** | Tells the orchestrator: *“I can run this plan”* — it does **not** define the plan |
| **What does the orchestrator do?** | **Runs** `OrderWorkflow` line by line when work arrives on `"orders"` |
| **What do task workers do?** | **Execute one task** when the running workflow dispatches to their queue |

```
DEFINED HERE                    RUN HERE                      EXECUTE HERE
────────────                    ────────                      ─────────────
OrderWorkflow.cs                Orchestrator                  Task workers
(three ExecuteTaskAsync         (queue "orders")              (inventory, shipping, billing)
 in order)                      runs the plan                 run each task when called
```

**Orchestrator registration** (capability only):

```csharp
services.AddWorkflowWorker("orders", w => w.AddWorkflow<OrderWorkflow>());
// Means: "when work for OrderWorkflow arrives on orders, I can run it"
// Does NOT say how many tasks or what order — that's inside OrderWorkflow.cs
```

**Task worker registration** (capability only):

```csharp
services.AddWorkflowWorker("inventory", w => w.AddTask<InventoryTask>());
// Means: "when a task for InventoryTask arrives on inventory, I can run it"
// Does NOT know about the other two tasks or the overall order
```

Only `OrderWorkflow` sees the full picture: *approval → inventory → shipping → billing*. The orchestrator is the **runtime** that executes that script; task workers are **actors** that perform one scene when called.

---

## How work reaches the inventory queue (and other task queues)

The API **never** sends work directly to `"inventory"`. Only the **workflow** does that — while it is running on the **orchestrator** (`"orders"` queue).

### Step by step

```
1. API starts workflow
   StartAsync(..., Queue = "orders")
        │
        ▼
2. Shi engine puts WORKFLOW work on queue "orders"
        │
        ▼
3. Orchestrator (listening on "orders") picks it up
   (the microservice that called AddWorkflow<OrderWorkflow>())
   Runs OrderWorkflow.RunAsync(input)
        │
        ▼
4. Workflow code hits this line:
   ExecuteTaskAsync<InventoryTask>(..., new TaskOptions { Queue = "inventory" })
        │
        ▼
5. Shi engine puts TASK work on queue "inventory"   ← hand-off to another queue
        │
        ▼
6. Task worker on "inventory" picks it up
   (the microservice that called AddTask<InventoryTask>())
   Runs InventoryTask.PrepareAsync(orderId)
        │
        ▼
7. Result returns to the workflow still on "orders"
   Workflow continues (e.g. calls shipping next)
```

### The one line that routes to inventory

Work lands on `"inventory"` because **you say so in the workflow**:

```csharp
var prepared = await ExecuteTaskAsync<InventoryTask, string>(
    t => t.PrepareAsync(input.OrderId),
    new TaskOptions { Queue = "inventory" });   // ← routes THIS task to "inventory"
```

| Who | Queue they use | How |
|-----|----------------|-----|
| **API** | `"orders"` only | `WorkflowStartOptions.Queue = "orders"` |
| **Workflow** | `"inventory"`, `"shipping"`, … | `TaskOptions.Queue = "inventory"` on each `ExecuteTaskAsync` |
| **Inventory worker** | listens on `"inventory"` | `AddWorkflowWorker("inventory", ...)` |

The API chooses the **workflow queue**. The **workflow** chooses each **task queue**. Task workers just listen — they do not receive work until the workflow dispatches it.

### Visual flow

```mermaid
sequenceDiagram
    participant API as Orders.Api
    participant Engine as Shi engine
    participant Orch as Orchestrator<br/>queue "orders"
    participant Inv as Task worker<br/>queue "inventory"

    API->>Engine: StartAsync(OrderWorkflow, Queue="orders")
    Engine->>Orch: Workflow task on "orders"
    Orch->>Orch: OrderWorkflow.RunAsync runs

    Orch->>Engine: ExecuteTaskAsync(InventoryTask,<br/>Queue="inventory")
    Engine->>Inv: Task on "inventory"
    Inv->>Inv: InventoryTask.PrepareAsync
    Inv->>Engine: Task result
    Engine->>Orch: Result back to workflow
    Orch->>Orch: Continue (e.g. shipping task...)
```

### What if no inventory worker is running?

The workflow **pauses** at `ExecuteTaskAsync` until a worker listening on `"inventory"` with `AddTask<InventoryTask>()` comes online. The workflow does not fail immediately — it waits (with timeouts if you configure them).

### Same queue vs different queue

If you **omit** `TaskOptions.Queue`, the task is sent to the **same queue as the workflow** (`"orders"`). In that case the **orchestrator** must also register those tasks:

```csharp
// Local dev only — single host, all work on "orders"
services.AddWorkflowWorker("orders", w =>
{
    w.AddWorkflow<OrderWorkflow>();
    w.AddTask<InventoryTask>();   // required when Queue is omitted in workflow
});

// In OrderWorkflow — no TaskOptions.Queue → runs on "orders"
await ExecuteTaskAsync<InventoryTask, string>(t => t.PrepareAsync(orderId));
```

**Production microservices** route each task to its own queue:

```csharp
await ExecuteTaskAsync<InventoryTask, string>(
    t => t.PrepareAsync(orderId),
    new TaskOptions { Queue = "inventory" });
```

Use a separate task queue when a **different team’s worker** should execute the task.

---

## Setup (host application)

Reference these packages in your **host** project (the app that connects to Shi and runs workers):

- `Shi.Workflow.Abstractions` — shared contracts and workflow base class (safe everywhere)
- `Shi.Workflow` — DI extensions, client access, and worker registration

You do **not** reference or configure any workflow engine directly. Connection settings are the only host requirement.

### Connect and register workers

All connection fields are optional except where your deployment requires them. For local/self-hosted dev you often only need the defaults (`localhost:7233`, environment `default`, no API key, no TLS).

#### Local or self-hosted (no API key, no TLS)

```csharp
services.AddWorkflowEngine(options =>
{
    options.Connection = new WorkflowEngineConnectionOptions
    {
        Host = "localhost:7233",
        Environment = "default",
    };
});

// Or rely on the same defaults without setting Connection explicitly:
services.AddWorkflowEngine(_ => { });
```

#### Self-hosted with mTLS (client certificate + private key)

Use when your Shi service requires mutual TLS. Provide PEM bytes or file paths — both are optional conveniences; set only what you use.

```csharp
services.AddWorkflowEngine(options =>
{
    options.Connection = new WorkflowEngineConnectionOptions
    {
        Host = "shi.internal.example.com:7233",
        Environment = "production",
        Tls = TlsOptions.FromPemFiles(
            clientCertificatePath: "/certs/shi-client.pem",
            clientPrivateKeyPath: "/certs/shi-client.key",
            serverRootCaPath: "/certs/shi-ca.pem",   // optional
            serverName: "shi.internal.example.com"),   // optional SNI override
    };
});
```

Equivalent using inline PEM bytes:

```csharp
Tls = new TlsOptions
{
    ClientCertificate = await File.ReadAllBytesAsync("client.pem"),
    ClientPrivateKey = await File.ReadAllBytesAsync("client.key"),
    ServerRootCACert = await File.ReadAllBytesAsync("ca.pem"), // optional
    ServerName = "shi.internal.example.com",                   // optional
}
```

#### Managed Shi hosting (API key)

API keys are optional and only for managed hosting. TLS is enabled automatically when an API key is supplied.

```csharp
services.AddWorkflowEngine(options =>
{
    options.Connection = new WorkflowEngineConnectionOptions
    {
        Host = "your-environment.your-account.shi.cloud:7233",
        Environment = "your-environment.your-account",
        ApiKey = Environment.GetEnvironmentVariable("SHI_API_KEY"),
    };
});
```

#### Connection options reference

| Option | Required | Default | When to use |
|--------|----------|---------|-------------|
| `Host` | No | `localhost:7233` | Always — your Shi service address |
| `Environment` | No | `default` | Namespace/environment name |
| `ApiKey` | No | `null` | Managed Shi hosting only |
| `Tls` | No | `null` (plain connection) | mTLS, custom CA, or explicit TLS control |
| `Tls.ClientCertificate` / `ClientCertificatePath` | No | `null` | mTLS client auth |
| `Tls.ClientPrivateKey` / `ClientPrivateKeyPath` | No | `null` | mTLS client auth |
| `Tls.ServerRootCACert` / `ServerRootCACertPath` | No | `null` | Private or custom CA trust |
| `Tls.ServerName` | No | `null` | TLS domain override when host ≠ cert name |
| `Tls.Disabled` | No | `false` | Force plain connection (rare) |

Environment variables recognized by the sample host (all optional):

| Variable | Purpose |
|----------|---------|
| `WORKFLOW_HOST` | Service host (default `localhost:7233`) |
| `WORKFLOW_ENVIRONMENT` | Environment name (default `default`) |
| `WORKFLOW_API_KEY` | API key for managed hosting |
| `WORKFLOW_TLS_CLIENT_CERT` | Path to client certificate PEM |
| `WORKFLOW_TLS_CLIENT_KEY` | Path to client private key PEM |
| `WORKFLOW_TLS_SERVER_CA` | Path to server root CA PEM |
| `WORKFLOW_TLS_SERVER_NAME` | TLS server name override |
| `WORKFLOW_TLS=false` | Disable TLS explicitly |

### Step 1 — Define your workflow and tasks (your code)

`OrderWorkflow` and `InventoryTask` are **classes you write**. **Tasks** hold business logic; the **workflow** coordinates them (order, waits, signals).

**Workflow** — thin process coordinator:

```csharp
using Shi.Workflow.Abstractions;

public sealed record OrderInput(string OrderId, string CustomerEmail);

[WorkflowDefinition("order-processing")]
public sealed class OrderWorkflow : WorkflowBase
{
    [WorkflowEntryPoint]
    public async Task<string> RunAsync(OrderInput input)
    {
        return await ExecuteTaskAsync<InventoryTask, string>(
            t => t.PrepareAsync(input.OrderId),
            new TaskOptions { Queue = "inventory", Timeout = TimeSpan.FromMinutes(5) });
    }
}
```

**Task** — business logic (`[WorkflowTask]` in the SDK):

```csharp
public sealed class InventoryTask
{
    [WorkflowTask("prepare-order")]
    public Task<string> PrepareAsync(string orderId)
    {
        // Real logic — services, database, etc.
        return Task.FromResult($"Prepared-{orderId}");
    }
}
```

Split tasks per team: `InventoryTask`, `ShippingTask`, `BillingTask` — often in **separate projects**.

### Step 2 — Register workers (separate microservices)

**Yes — the orchestrator only registers the workflow.** It does **not** register task workers. Each microservice has its **own** `Program.cs` and registers **only itself**.

| Microservice | What it registers | What it does **not** register |
|--------------|-------------------|-------------------------------|
| **Orchestrator** | `AddWorkflow<OrderWorkflow>()` on `"orders"` | No tasks — no `AddTask` |
| **Inventory worker** | `AddTask<InventoryTask>()` on `"inventory"` | No workflow — no `AddWorkflow` |
| **Shipping worker** | `AddTask<ShippingTask>()` on `"shipping"` | No workflow |
| **Billing worker** | `AddTask<BillingTask>()` on `"billing"` | No workflow |

These are **four separate deployable apps**, not one combined registration block.

**Orchestrator microservice only** (`MyApp.Orders.Orchestrator.Worker/Program.cs`):

```csharp
services.AddWorkflowEngine(options => { options.Connection = ...; });

services.AddWorkflowWorker("orders", w =>
    w.AddWorkflow<OrderWorkflow>());   // workflow ONLY — no AddTask here
```

**Inventory task worker only** (`MyApp.Inventory.Worker/Program.cs`):

```csharp
services.AddWorkflowEngine(options => { options.Connection = ...; });

services.AddWorkflowWorker("inventory", w =>
    w.AddTask<InventoryTask>());     // tasks ONLY — no AddWorkflow here
```

**Shipping task worker only** (`MyApp.Shipping.Worker/Program.cs`):

```csharp
services.AddWorkflowWorker("shipping", w => w.AddTask<ShippingTask>());
```

**Billing task worker only** (`MyApp.Billing.Worker/Program.cs`):

```csharp
services.AddWorkflowWorker("billing", w => w.AddTask<BillingTask>());
```

| Worker service | Queue | Registers | Needs `OrderWorkflow`? |
|----------------|-------|-----------|------------------------|
| Orchestrator | `"orders"` | `AddWorkflow<OrderWorkflow>()` only | Yes (in its project) |
| Inventory worker | `"inventory"` | `AddTask<InventoryTask>()` only | **No** |
| Shipping worker | `"shipping"` | `AddTask<ShippingTask>()` only | **No** |
| Billing worker | `"billing"` | `AddTask<BillingTask>()` only | **No** |

The API starts a workflow on `"orders"` with input. The **orchestrator** runs `OrderWorkflow`. When that code calls `ExecuteTaskAsync` with `Queue = "inventory"`, the **inventory microservice** (a completely separate app) executes it.

> **SDK note:** `AddTask` registers task handler classes (`[WorkflowTask]` methods).

If you forget `AddWorkflow<OrderWorkflow>()` on the orchestrator, nothing runs the workflow. If a task worker forgets `AddTask<InventoryTask>()`, that task fails when dispatched to its queue.

### Step 3 — Start the workflow (client app)

The client uses the **same** `OrderWorkflow` and `OrderInput` types you defined:

```csharp
await workflows.RunAsync<OrderWorkflow, OrderInput, string>(
    new OrderInput("ORD-001", "customer@example.com"),
    new WorkflowRunOptions
    {
        Id = "order-ORD-001",
        Queue = "orders",   // must match AddWorkflowWorker queue name
    });
```

**End-to-end picture:**

```
Client/API          Orchestrator             Task workers (independent)
──────────          (queue "orders")         (queue "inventory", etc.)
StartAsync          AddWorkflow              AddTask<InventoryTask>
OrderWorkflow  →    on "orders"         →    on "inventory"
with input          runs coordination        runs business logic
                    dispatches tasks         (no OrderWorkflow reference)
```

Run at least one worker process per queue your workflows use. Keep workers running in production.

---

## How workers, queues, and the engine connect

This section explains what happens at runtime — who connects to what, and when queues come into play.

### Short answer

- **Queues are not created as a separate step.** A queue is just a **name** (for example `"orders"`). You choose the name when you register a worker and use the **same name** when you start a workflow.
- **Workers connect to the Shi engine** when your host application starts. They open a long-lived connection and **listen** on the queue name you gave in `AddWorkflowWorker`.
- **Starting a workflow does not create a queue.** It **targets** a queue name. The engine holds tasks on that queue until a worker listening on that name picks them up.
- **If no worker is listening** on that queue, the workflow is accepted but **does not run** — it waits until a worker appears.

### The three roles

| Role | What it is | How it connects |
|------|------------|-----------------|
| **Shi engine** | Central workflow service (your `Host` / `Environment` settings) | Workers and clients connect to it over the network |
| **Worker** | A running process that executes workflows and tasks | Connects on startup, polls one or more queue names |
| **Client** | Your app code that starts workflows, sends signals, etc. | Connects when needed via `IWorkflowClient` |

Workers and clients use the **same connection settings** (`AddWorkflowEngine`). They talk to the same Shi environment, but do different jobs: workers **execute** work; clients **submit and control** work.

### Lifecycle (what happens in order)

There are **two kinds of workers**: the **orchestrator** and **task workers**. The steps below cover both.

| Worker type | Queue example | Registers | What it runs |
|-------------|---------------|-----------|--------------|
| **Orchestrator** | `"orders"` | `AddWorkflow<OrderWorkflow>()` | Workflow coordination code |
| **Task worker** | `"inventory"` | `AddTask<InventoryTask>()` | Task/business logic code |

```mermaid
sequenceDiagram
    participant API as Client (API)
    participant Engine as Shi engine
    participant Orch as Orchestrator<br/>queue "orders"
    participant TW as Task worker<br/>queue "inventory"

    Note over Orch,TW: Steps 1–3: startup (before any order runs)
    Orch->>Engine: Connect + listen on "orders"
    TW->>Engine: Connect + listen on "inventory"

    Note over API,TW: Step 4: client starts a workflow
    API->>Engine: StartAsync(Queue = "orders")

    Note over API,TW: Step 5: orchestrator runs coordination
    Engine->>Orch: Workflow task
    Orch->>Orch: Run OrderWorkflow

    Note over API,TW: Step 6: orchestrator dispatches a task
    Orch->>Engine: ExecuteTaskAsync(Queue = "inventory")
    Engine->>TW: Task on "inventory"
    TW->>TW: Run InventoryTask
    TW->>Engine: Task result
    Engine->>Orch: Result to workflow
```

**1. Configure the engine** — `AddWorkflowEngine` stores connection settings (`Host`, `Environment`, optional TLS/API key). Every microservice (API, orchestrator, and task workers) does this.

**2. Register workers** — **Each microservice registers only itself.** The orchestrator does **not** register task workers; task workers do **not** register the workflow.

- **Orchestrator app** → `AddWorkflowWorker("orders", w => w.AddWorkflow<OrderWorkflow>())`
- **Inventory app** → `AddWorkflowWorker("inventory", w => w.AddTask<InventoryTask>())`
- *(shipping and billing apps register their own queues the same way)*

```csharp
// Orchestrator Program.cs — workflow ONLY
services.AddWorkflowWorker("orders", w => w.AddWorkflow<OrderWorkflow>());

// Inventory Program.cs — tasks ONLY (separate microservice)
services.AddWorkflowWorker("inventory", w => w.AddTask<InventoryTask>());
```

**3. Start the hosts** — When each microservice runs (`await host.RunAsync()`), its worker connects to the Shi engine and polls **its** queue in the background. The orchestrator polls `"orders"`; task workers poll their own queues.

**4. Start a workflow (client)** — The API calls `StartAsync` / `RunAsync` with `Queue = "orders"`. Work goes to the **orchestrator** queue — not to inventory, shipping, etc.

**5. Orchestrator executes the plan** — The orchestrator on `"orders"` picks up the work and runs `OrderWorkflow.RunAsync`. That method **is the plan**: which tasks run, in what order, with what waits/signals. The orchestrator does not choose the tasks — it **follows the code** you wrote in `OrderWorkflow`.

**6. Orchestrator dispatches each task in order** — As `OrderWorkflow` hits each `await ExecuteTaskAsync(...)` line, it sends that task to the right queue (`"inventory"`, then `"shipping"`, then `"billing"`). Each task worker runs its piece and returns; the orchestrator continues to the **next line** in `OrderWorkflow`.

### Queue names must match

The queue on **start** must match a queue the **orchestrator** is listening on.

**Production (orchestrator microservice only):**

```csharp
// MyApp.Orders.Orchestrator.Worker/Program.cs — workflow ONLY
services.AddWorkflowWorker("orders", w =>
    w.AddWorkflow<OrderWorkflow>());

// MyApp.Orders.Api — client must target the same queue
await workflows.RunAsync<OrderWorkflow, OrderInput, string>(
    input,
    new WorkflowRunOptions
    {
        Id = "order-123",
        Queue = "orders",   // ← must match orchestrator queue
    });
```

Task queues (`"inventory"`, `"shipping"`, etc.) are matched in **`OrderWorkflow`** via `TaskOptions.Queue` — not in `StartAsync`. See [How work reaches the inventory queue](#how-work-reaches-the-inventory-queue-and-other-task-queues).

If you start with `Queue = "shipping"` as the **workflow** queue but only an orchestrator on `"orders"` is running, the workflow **stays queued** until a worker on `"shipping"` registers that workflow.

> **Local dev only (Option A):** A single combined host may register both workflow and tasks on one queue if every task omits `TaskOptions.Queue`. That is **not** the microservices layout — see [Option A](#typical-deployment-layout) below.

### Two kinds of queue usage

| Kind | Where you set it | Purpose |
|------|------------------|---------|
| **Workflow queue** | `WorkflowStartOptions.Queue` / `WorkflowRunOptions.Queue` | Which queue runs **orchestration** (`OrderWorkflow`) |
| **Task queue** | `TaskOptions.Queue` (optional) | Which queue runs a **specific task** |

**Production — four separate microservices** (each line is a different `Program.cs`):

```csharp
// MyApp.Orders.Orchestrator.Worker
services.AddWorkflowWorker("orders", w => w.AddWorkflow<OrderWorkflow>());

// MyApp.Inventory.Worker
services.AddWorkflowWorker("inventory", w => w.AddTask<InventoryTask>());

// MyApp.Shipping.Worker
services.AddWorkflowWorker("shipping", w => w.AddTask<ShippingTask>());

// MyApp.Billing.Worker
services.AddWorkflowWorker("billing", w => w.AddTask<BillingTask>());
```

**Client** starts on the orchestrator queue:

```csharp
await workflows.StartAsync<OrderWorkflow, ...>(..., new WorkflowStartOptions { Queue = "orders", ... });
```

**Inside `OrderWorkflow`**, each task names its queue:

```csharp
await ExecuteTaskAsync<InventoryTask, ...>(..., new TaskOptions { Queue = "inventory" });
await ExecuteTaskAsync<ShippingTask, ...>(..., new TaskOptions { Queue = "shipping" });
await ExecuteTaskAsync<BillingTask, ...>(..., new TaskOptions { Queue = "billing" });
```

The workflow queue and task queues are **independent names**. You must have workers listening on **every queue** you use (workflow queue + each task queue).

### Do you create the queue first, or the worker, or the workflow?

There is no “create queue” API. In practice:

1. **Decide queue names** as part of your design (for example `"orders"`, `"billing"`).
2. **Deploy workers** that listen on those names.
3. **Start workflows** that target those names.

The queue exists logically as soon as either a worker polls it or work is sent to it. **Workers should be running before (or soon after) you start workflows** in production, otherwise work waits.

### Typical deployment layout

**Option A — Combined host (local dev / small apps only)**

One process connects to the engine, may run orchestrator + tasks on **one queue**, and can expose `IWorkflowClient`:

```csharp
services.AddWorkflowEngine(...);

// All on "orders" — only when tasks omit TaskOptions.Queue
services.AddWorkflowWorker("orders", w =>
{
    w.AddWorkflow<OrderWorkflow>();
    w.AddTask<InventoryTask>();   // same host runs tasks too
});

// IWorkflowClient available in the same app
```

For production, use **Option C** (orchestrator and task workers in separate microservices).

**Option B — Separate API and worker services**

| Process | Responsibility |
|---------|----------------|
| **Orchestrator service** | `AddWorkflowEngine` + `AddWorkflowWorker` on workflow queue only |
| **Task worker services** | `AddWorkflowEngine` + `AddWorkflowWorker` per task queue (`AddTask` only) |
| **API / web app** | `AddWorkflowEngine` + `IWorkflowClient`; **no** `AddWorkflowWorker` |

All services use the same `Host` and `Environment`.

**Option C — One microservice per queue (recommended for larger systems)**

Split into **orchestrator**, **task workers**, and **API**. Task workers listen on a queue and register **only their tasks** — they do **not** depend on the workflow.

#### Project layout

```
MyApp.OrderWorkflow/              ← OrderWorkflow + OrderInput
MyApp.Inventory.Task/            ← InventoryTask
MyApp.Shipping.Task/             ← ShippingTask
MyApp.Billing.Task/              ← BillingTask

MyApp.Orders.Api/                 ← starts workflows
MyApp.Orders.Orchestrator.Worker/ ← orchestrator on "orders"
MyApp.Inventory.Worker/           ← task worker on "inventory"
MyApp.Shipping.Worker/            ← task worker on "shipping"
MyApp.Billing.Worker/             ← task worker on "billing"
```

| Project | References | Registers at runtime |
|---------|------------|----------------------|
| `Orders.Api` | `OrderWorkflow` | *(client only)* |
| `Orders.Orchestrator.Worker` | `OrderWorkflow` | `AddWorkflow<OrderWorkflow>()` |
| `Inventory.Worker` | `Inventory.Task` only | `AddTask<InventoryTask>()` |
| `Shipping.Worker` | `Shipping.Task` only | `AddTask<ShippingTask>()` |
| `Billing.Worker` | `Billing.Task` only | `AddTask<BillingTask>()` |

#### Orchestrator (queue `"orders"` — runs `OrderWorkflow` only)

```csharp
builder.Services.AddWorkflowWorker("orders", w =>
    w.AddWorkflow<OrderWorkflow>());   // no AddTask — tasks run on other queues
await builder.Build().RunAsync();
```

#### Task worker (independent — inventory example)

```csharp
// Does NOT reference OrderWorkflow — only InventoryTask
builder.Services.AddWorkflowWorker("inventory", w =>
    w.AddTask<InventoryTask>());
await builder.Build().RunAsync();
```

#### API (starts work with input + queue name)

```csharp
await workflows.StartAsync<OrderWorkflow, OrderInput, string>(
    input,
    new WorkflowStartOptions { Id = $"order-{input.OrderId}", Queue = "orders" });
```

The API tells Shi: *start `order-processing` on queue `orders` with this input*. The **orchestrator** picks it up. When the workflow dispatches tasks to `"inventory"`, `"shipping"`, etc., those **task workers** handle them.

#### Full picture

```
       Orders.Api  ──StartAsync + input──►  Shi engine
                                                  │
                    ┌─────────────────────────────┼─────────────────────────────┐
                    ▼                             ▼                             ▼
         Orders.Orchestrator.Worker       Inventory.Worker              Shipping.Worker
         queue "orders"                   queue "inventory"             queue "shipping"
         AddWorkflow only                 AddTask only                 AddTask only
         (runs OrderWorkflow)              (runs InventoryTask)         (runs ShippingTask)
```

**Practices:**

- **Business logic in task projects** — one per team.
- **Workflow stays thin** — task order, waits, signals.
- **Task workers never call `AddWorkflow`**.
- **Orchestrator on `"orders"` only needs `AddWorkflow`** when tasks use other queues.

Each worker host uses `AddWorkflowWorker`, which registers a background service that connects and polls — you do not implement polling yourself.

### Checklist before starting workflows

1. Shi engine is reachable (`Host`, `Environment`, TLS/API key if needed).
2. **Orchestrator** is running on the workflow queue and registered `AddWorkflow<YourWorkflow>()`.
3. **Task workers** are running on every queue used in `TaskOptions.Queue` and registered `AddTask<...>()`.
4. Client `WorkflowStartOptions.Queue` or `WorkflowRunOptions.Queue` matches the **orchestrator** queue.
5. `OrderWorkflow` (or your workflow) lists tasks and order in `RunAsync`; task queues are set per `ExecuteTaskAsync`.

---

### Inject the client in your app

```csharp
public class OrderService(IWorkflowClient workflows)
{
    // ...
}
```

---

## Use case 1 — Start a workflow and wait for the result

Use when the caller can wait (HTTP request, background job, etc.).

```csharp
var result = await workflows.RunAsync<OrderWorkflow, OrderInput, string>(
    new OrderInput("ORD-001", "customer@example.com"),
    new WorkflowRunOptions
    {
        Id = "order-ORD-001",   // unique business id
        Queue = "orders",
    });
```

---

## Use case 2 — Start a workflow without waiting (fire-and-forget)

Use when you only need to kick off the process and track it later.

```csharp
var handle = await workflows.StartAsync<OrderWorkflow, OrderInput, string>(
    input,
    new WorkflowStartOptions
    {
        Id = "order-ORD-001",
        Queue = "orders",
    });

// Later
var result = await handle.GetResultAsync();
```

---

## Use case 3 — Pause and resume automatically (timers)

Workflows can **wait** for a duration and then continue on their own—no manual intervention. The wait survives process restarts and server failures.

```csharp
[WorkflowDefinition("subscription-renewal")]
public sealed class SubscriptionWorkflow : WorkflowBase
{
    [WorkflowEntryPoint]
    public async Task<string> RunAsync(SubscriptionInput input)
    {
        // Waits 30 days, then continues automatically
        await DelayAsync(TimeSpan.FromDays(30));

        return await ExecuteTaskAsync<BillingTask, string>(
            task => task.RenewAsync(input.SubscriptionId));
    }
}
```

You can also wait until a condition becomes true (with an optional timeout):

```csharp
await WaitUntilAsync(() => _approved, TimeSpan.FromHours(8));
```

---

## Use case 4 — Human approval (signals)

Pause a workflow until an external event arrives—a user approval, webhook, or another system.

**Workflow:**

```csharp
[WorkflowDefinition("approval")]
public sealed class ApprovalWorkflow : WorkflowBase
{
    private bool _approved;

    [WorkflowEntryPoint]
    public async Task<string> RunAsync(ApprovalInput input)
    {
        await WaitUntilAsync(() => _approved, TimeSpan.FromHours(24));
        return $"Approved: {input.RequestId}";
    }

    [WorkflowSignalHandler("approve")]
    public Task ApproveAsync()
    {
        _approved = true;
        return Task.CompletedTask;
    }

    [WorkflowQueryHandler("status")]
    public string GetStatus() => _approved ? "approved" : "pending";
}
```

**Client — send approval:**

```csharp
var handle = workflows.GetHandle<string>("approval-req-100");
await handle.SignalAsync<ApprovalWorkflow>("approve");
```

**Client — read status without changing state:**

```csharp
var status = await handle.QueryAsync<ApprovalWorkflow, string>("status");
```

---

## Use case 5 — Multiple tasks in one workflow

Chain tasks in order inside `OrderWorkflow`. Each `await ExecuteTaskAsync` runs after the previous one finishes.

```csharp
[WorkflowEntryPoint]
public async Task<string> RunAsync(OrderInput input)
{
    await ExecuteTaskAsync<ValidationTask, bool>(
        t => t.ValidateAsync(input));

    return await ExecuteTaskAsync<FulfillmentTask, string>(
        t => t.FulfillAsync(input.OrderId),
        new TaskOptions { Timeout = TimeSpan.FromMinutes(5) });
}
```

This example omits `TaskOptions.Queue` — both tasks run on the **workflow queue** (`"orders"`). The orchestrator must then register those tasks too (`AddTask`), or use **Use case 6** to route each task to its own microservice.

```csharp
public sealed class FulfillmentTask
{
    [WorkflowTask("fulfill-order")]
    public Task<string> FulfillAsync(string orderId) =>
        Task.FromResult($"Shipped-{orderId}");
}
```

---

## Use case 6 — Different task workers per queue

Route tasks to dedicated microservices using **per-task queues**. The **orchestrator registers the workflow only**; each **task worker registers its tasks only** — in **separate apps**.

**Orchestrator** (`MyApp.Orders.Orchestrator.Worker/Program.cs`):

```csharp
services.AddWorkflowWorker("orders", w =>
    w.AddWorkflow<OrderWorkflow>());
```

**Task workers** (each its own `Program.cs`):

```csharp
// MyApp.Inventory.Worker
services.AddWorkflowWorker("inventory", w => w.AddTask<InventoryTask>());

// MyApp.Shipping.Worker
services.AddWorkflowWorker("shipping", w => w.AddTask<ShippingTask>());

// MyApp.Billing.Worker
services.AddWorkflowWorker("billing", w => w.AddTask<BillingTask>());
```

**Workflow** (thin — dispatches tasks by queue):

```csharp
var prepared = await ExecuteTaskAsync<InventoryTask, string>(
    t => t.PrepareAsync(orderId),
    new TaskOptions { Queue = "inventory" });

var shipped = await ExecuteTaskAsync<ShippingTask, string>(
    t => t.ShipAsync(orderId),
    new TaskOptions { Queue = "shipping" });

var billed = await ExecuteTaskAsync<BillingTask, string>(
    t => t.ChargeAsync(orderId),
    new TaskOptions { Queue = "billing" });
```

The **orchestrator** on `"orders"` runs coordination. **Task workers** on `"inventory"`, `"shipping"`, and `"billing"` run business logic independently.

---

## Use case 7 — Task retries when a worker fails

When a task throws (transient API error, timeout, worker crash), Shi can **retry automatically**. Configure per task via `TaskOptions.RetryPolicy`:

| `RetryPolicy` property | Purpose |
|------------------------|---------|
| `MaximumAttempts` | Total tries including the first attempt (e.g. `3` = up to 3 runs) |
| `InitialInterval` | Wait before the first retry (e.g. `TimeSpan.FromSeconds(10)`) |
| `BackoffCoefficient` | Multiplier between retries (`2.0` doubles the wait each time) |
| `MaximumInterval` | Cap on retry delay |

**Workflow** — retry a flaky task up to 3 times, waiting 10 seconds between attempts:

```csharp
return await ExecuteTaskAsync<PaymentTask, string>(
    task => task.ChargeAsync(orderId),
    new TaskOptions
    {
        Timeout = TimeSpan.FromMinutes(5),
        RetryPolicy = new RetryPolicy
        {
            MaximumAttempts = 3,
            InitialInterval = TimeSpan.FromSeconds(10),
            BackoffCoefficient = 1.0,   // fixed 10s between retries
        },
    });
```

If the task succeeds on attempt 2 or 3, the workflow continues normally. If all attempts fail, the workflow fails — handle that in your API or monitoring layer.

> Retries re-run the **same task invocation**. Make task handlers **idempotent** when they touch external systems (use idempotency keys, upserts, etc.).

---

## Use case 8 — Conditional loop (re-run earlier tasks)

Use normal C# control flow in the workflow. After task 2 returns, check its output — either run task 3 or **loop back** to task 1.

```csharp
[WorkflowEntryPoint]
public async Task<string> RunAsync(OrderInput input)
{
    var iterations = 0;
    const int maxIterations = 5;

    while (true)
    {
        iterations++;
        if (iterations > maxIterations)
        {
            throw new InvalidOperationException("Score threshold not met.");
        }

        await ExecuteTaskAsync<ValidateTask, bool>(
            task => task.ValidateAsync(input.OrderId));

        var score = await ExecuteTaskAsync<ScoreTask, int>(
            task => task.ScoreAsync(input.OrderId));

        if (score >= input.RequiredScore)
        {
            return await ExecuteTaskAsync<FinalizeTask, string>(
                task => task.FinalizeAsync(input.OrderId, score));
        }

        // Condition not met — loop runs task 1 again on the next iteration
    }
}
```

**Example:** validation runs → score is 40 (too low) → loop repeats → score is 90 → finalize runs and workflow completes. Always add a **max-iterations guard** so a bad state cannot loop forever.

---

## Use case 9 — Conditional branch (task 2 **or** task 3, then final task)

After an initial task, branch on its output — run **one** path, then always run a shared final task.

```csharp
[WorkflowEntryPoint]
public async Task<string> RunAsync(string orderType)
{
    var route = await ExecuteTaskAsync<ClassifyTask, string>(
        task => task.ClassifyAsync(orderType));

    string branchResult;
    if (string.Equals(route, "express", StringComparison.OrdinalIgnoreCase))
    {
        branchResult = await ExecuteTaskAsync<ExpressTask, string>(
            task => task.FulfillAsync(orderType));
    }
    else
    {
        branchResult = await ExecuteTaskAsync<StandardTask, string>(
            task => task.FulfillAsync(orderType));
    }

    return await ExecuteTaskAsync<CompleteTask, string>(
        task => task.CompleteAsync(branchResult));
}
```

Only **one** branch runs (`ExpressTask` or `StandardTask`), then `CompleteTask` always runs. Use `switch` expressions, multiple `if`/`else if` blocks, or helper methods — the workflow stays plain C#.

---

## Use case 10 — Parent and child workflows

Split complex processes into smaller workflows. A **parent** starts a **child**, optionally signals it, and waits for completion.

```csharp
[WorkflowEntryPoint]
public async Task<string> RunAsync(OrchestratorInput input)
{
    var childId = $"order-{input.OrderId}";

    var child = await StartChildWorkflowAsync<OrderWorkflow, OrderInput, string>(
        new OrderInput(input.OrderId),
        new ChildWorkflowStartOptions
        {
            Id = childId,
            WaitForResult = false,
        });

    await SignalExternalWorkflowAsync(childId, "approve", input.Approver);

    var childResult = await child.GetResultAsync();
    return $"Done: {childResult}";
}
```

Use child workflows when teams own separate workflow definitions or you need independent lifecycle/timeouts per sub-process.

---

## Use case 11 — Cancel a running workflow

**Cancel** requests graceful shutdown. Use when a user abandons an operation or a compensating action is needed.

```csharp
var handle = workflows.GetHandle<string>("order-ORD-001");
await handle.CancelAsync();

var info = await handle.DescribeAsync();
// info.Status == WorkflowExecutionStatus.Cancelled
```

---

## Use case 12 — Terminate a workflow immediately

**Terminate** stops a workflow immediately. Use for admin cleanup or irreversible failure scenarios.

```csharp
await handle.TerminateAsync("Duplicate submission detected");
```

---

## Use case 13 — Scheduled / recurring workflows

Create schedules that start workflows on an interval or cron-like pattern. Inject `IWorkflowScheduleClient` the same way as `IWorkflowClient`.

```csharp
await schedules.CreateAsync(new ScheduleOptions
{
    Id = "daily-report",
    Queue = "reports",
    WorkflowType = "daily-report",   // matches [WorkflowDefinition("daily-report")]
    WorkflowInput = new ReportInput(DateOnly.FromDateTime(DateTime.UtcNow)),
    Spec = new ScheduleSpec
    {
        Intervals = [TimeSpan.FromDays(1)],
        // Or use CronExpression = "0 9 * * *", TimeZone = "UTC", etc.
    },
});
```

Pause, resume, or trigger manually (use the same `Id` you passed to `CreateAsync`):

```csharp
await schedules.PauseAsync("daily-report");
await schedules.UnpauseAsync("daily-report");
await schedules.TriggerAsync("daily-report");
```

---

## Use case 14 — Long-running subscriptions and renewals

Combine **timers**, **tasks**, and **search attributes** for billing cycles, trials, and renewals.

```csharp
await DelayAsync(TimeSpan.FromDays(365));

UpsertSearchAttributes(new Dictionary<string, object>
{
    ["CustomerId"] = input.CustomerId,
    ["Phase"] = "renewing",
});

return await ExecuteTaskAsync<BillingTask, string>(
    task => task.RenewAsync(input.SubscriptionId));
```

---

## Use case 15 — Continue as new (very long histories)

For workflows that run indefinitely (e.g. counters, perpetual subscriptions), use **continue as new** to start a fresh run while preserving business identity.

```csharp
await ContinueAsNewAsync(new CounterInput(Count + 1));
```

---

## Client API reference

### `IWorkflowClient`

| Method | Purpose |
|--------|---------|
| `StartAsync` | Start workflow; returns handle |
| `RunAsync` | Start and wait for result |
| `GetHandle` | Get handle for existing workflow id |
| `ListAsync` | Search/list workflow executions |

### `IWorkflowHandle`

| Method | Purpose |
|--------|---------|
| `GetResultAsync` | Wait for completion result |
| `SignalAsync` | Send event to running workflow |
| `QueryAsync` | Read workflow state (read-only) |
| `UpdateAsync` | Request validated state change |
| `DescribeAsync` | Status, timestamps, metadata |
| `CancelAsync` | Request cancellation |
| `TerminateAsync` | Force stop |
| `GetHistoryAsync` | Execution history (support/debug) |

### Authoring helpers on `WorkflowBase`

| Method | Purpose |
|--------|---------|
| `ExecuteTaskAsync` | Run a task with optional timeout, queue, retries |
| `DelayAsync` | Wait for a duration |
| `WaitUntilAsync` | Wait until condition or timeout |
| `StartChildWorkflowAsync` | Start child without blocking |
| `ExecuteChildWorkflowAsync` | Run child and wait |
| `SignalExternalWorkflowAsync` | Signal another workflow |
| `UpsertSearchAttributes` | Index/search metadata |
| `ContinueAsNewAsync` | Start next run with same workflow id |

---

## Operational checklist

1. **Workers must be running** on every queue your workflows and tasks use — starting a workflow does not start a worker.
2. **Orchestrator** registers `AddWorkflow` only; **task workers** register `AddTask` only — separate microservices in production.
3. **Queue names must match** — `WorkflowStartOptions.Queue` / `WorkflowRunOptions.Queue` → orchestrator queue; `TaskOptions.Queue` → task worker queue.
4. **Workflow ids** should be stable business keys when you need idempotency (`order-{orderId}`).
5. **Timeouts** on tasks prevent stuck work: `new TaskOptions { Timeout = TimeSpan.FromMinutes(5) }`.
6. **Retries** on tasks handle transient failures: `new TaskOptions { RetryPolicy = new RetryPolicy { MaximumAttempts = 3, InitialInterval = TimeSpan.FromSeconds(10) } }`.
7. **Signals** are for events; **queries** are for read-only inspection.
8. **Cancel** vs **terminate**: prefer cancel for user-driven stops; terminate for admin force-stop.

---

## Running the sample

The repository includes `samples/Shi.Workflow.Sample` demonstrating orders, long-running timers, parent-child orchestration, and schedules.

```bash
# Terminal 1 — start worker
dotnet run --project samples/Shi.Workflow.Sample

# Terminal 2 — run a demo
dotnet run --project samples/Shi.Workflow.Sample -- start
dotnet run --project samples/Shi.Workflow.Sample -- start-long
dotnet run --project samples/Shi.Workflow.Sample -- start-parent
```

Configure connection settings (host, environment, API key) in your host project's configuration or environment variables.

---

## Getting help

- Define workflows and tasks in class libraries that reference only `Shi.Workflow.Abstractions`.
- Wire engine connection and workers in the host/bootstrap project (references `Shi.Workflow`).
- Use the client interfaces (`IWorkflowClient`, `IWorkflowHandle`) from application services—never from workflow code.

For platform-specific connection values (host URL, environment name, API keys), contact your Shi platform team.