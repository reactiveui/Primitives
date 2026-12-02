# ReactiveUI.Primitives.OccasionallyConnected.Hosting

Host lifecycle and health-check integration for an OccasionallyConnected client. It starts the registered context with the .NET host, stops it during graceful shutdown, and exposes its synchronization health through Microsoft.Extensions health checks.

## Install

```bash
dotnet add package ReactiveUI.Primitives.OccasionallyConnected.Hosting
```

Source builds target `net10.0` and `net11.0`. The package depends on the dependency-injection integration and Microsoft.Extensions hosting and health-check abstractions.

## Release assets

A package asset is a library built for one target framework.
Stable and prerelease packages include the .NET 10 and .NET 11 assets built from source.

## Use

After registering the client with `AddOccasionallyConnected(...)`, call `IServiceCollection.AddOccasionallyConnectedHosting()` to bind startup and shutdown to the host. Add `IHealthChecksBuilder.AddOccasionallyConnected()` to report the context's health.

See the [collaboration client example](https://github.com/reactiveui/Primitives/blob/main/src/examples/OccasionallyConnected.Collaboration.Client/README.md) and [ResilienceLab](https://github.com/reactiveui/Primitives/blob/main/src/examples/OccasionallyConnected.ResilienceLab/README.md) for client setup and runtime behavior.

This is the first V1 release of the feature. There is no earlier OccasionallyConnected package version to migrate from.
