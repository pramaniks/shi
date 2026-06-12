# Shi — Seamless Harmonic Integration

**Shi** is a durable workflow engine for long-running business processes. Application teams define **workflows** (orchestration) and **tasks** (business logic), register **workers** on named **queues**, and use the **client API** to start, monitor, signal, and control runs.

Built by [Pointlabs](https://pointlabs.ai) Engineering.

## Documentation

**Full guide (web):** [https://pramaniks.github.io/shi/](https://pramaniks.github.io/shi/)

The guide covers:

- Workflow vs task mental model
- Queue-based microservice deployment
- Connection setup (local, mTLS, managed hosting)
- 15 practical use cases (timers, signals, retries, child workflows, schedules)
- Client API reference (`IWorkflowClient`, `IWorkflowHandle`, `WorkflowBase`)
- Operational checklist

## Quick mental model

| Concept | Role |
|--------|------|
| **Workflow** | Thin coordinator — *when* and *in what order* |
| **Task** | Business worker — *what* actually happens |
| **Worker** | Service that executes workflows or tasks on a queue |
| **Queue** | Logical routing name (e.g. `"orders"`, `"inventory"`) |

```csharp
// Workflow — process logic only
[WorkflowDefinition("order-processing")]
public sealed class OrderWorkflow : WorkflowBase
{
    [WorkflowEntryPoint]
    public async Task<string> RunAsync(OrderInput input)
    {
        await WaitUntilAsync(() => _approved);
        return await ExecuteTaskAsync<BillingTask, string>(
            t => t.ChargeAsync(input.OrderId),
            new TaskOptions { Queue = "billing" });
    }
}
```

## Packages

Reference in your host application:

- `Shi.Workflow.Abstractions` — contracts and workflow base class
- `Shi.Workflow` — DI extensions, client access, worker registration

## License

Documentation © Pointlabs. SDK licensing — contact Pointlabs Engineering.

## Links

- [Workflow Service Guide (HTML)](https://pramaniks.github.io/shi/)
- [GUIDE.md](./GUIDE.md) — full markdown source
