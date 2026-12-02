# tools

Maintenance notes for the ReactiveUI.Primitives repository.

## OccasionallyConnected CI gates

Run the coverage, package, supply-chain, mutation and Native AOT gates with the .NET 11 SDK.

```sh
dotnet run --project tools/OccasionallyConnected.Ci --framework net11.0 -- coverage --framework net10.0 --run-id 123 --run-attempt 1 --runner-os Linux
dotnet run --project tools/OccasionallyConnected.Ci --framework net11.0 -- packages --version 0.1.0-ocpkg.123.1 --skip-aot
dotnet run --project tools/OccasionallyConnected.Ci --framework net11.0 -- supply-chain --version 0.1.0-ocscan.123
dotnet run --project tools/OccasionallyConnected.Ci --framework net11.0 -- mutation --campaign Durability
dotnet run --project tools/OccasionallyConnected.Ci --framework net11.0 -- aot --version 0.1.0-ocaot.123.1
```

Coverage checks .NET 10 and .NET 11. The package gate checks the complete local dependency graph and validates
stable and prerelease packages for both targets.

## Regenerating the public API baselines

Each shipped library tracks its public surface per target framework with PublicApiSharp:

```
src/<Project>/PublicAPI/<tfm>/PublicAPI.txt
```

There is one `PublicAPI.txt` per target framework. When you add, remove, or change public
API, the matching file must be updated or the build fails with a PublicApiSharp diagnostic.
The review of that file's diff is the record of the public API change.

### Linux and macOS

Run the shared file-based app from the ReactiveUI `actions-common` repository:

```bash
dotnet run --file ~/source/reactiveui/actions-common/.github/actions/publicapi-regenerate/publicapi-regenerate.cs -- <abs src dir> [tfm-filter] [projects]
```

* `<abs src dir>` is the absolute path to this repository's `src` directory.
* `tfm-filter` is an optional comma-separated list of substrings. Only target frameworks
  that contain one of them are regenerated, for example `net10.0,net11.0`.
* `projects` is an optional comma-separated list of exact project names.

The app asks the host which target frameworks it can build, so Apple target frameworks
only appear on macOS with the workloads installed.

### Windows and .NET Framework targets

The Windows-desktop and .NET Framework (`net47` to `net481`) baselines are generated on
the Windows VM with `winvm publicapi`. See `~/vms/windows/README.md` for starting the VM
and sharing the repository into it.

### When to run

* After changing any public API (or `protected` API on a public type).
* After adding a target framework to a shipped library.
* After bumping the PublicApiSharp analyzer in a way that changes how the surface is rendered.
