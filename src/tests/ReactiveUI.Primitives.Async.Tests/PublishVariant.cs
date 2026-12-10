// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>A named way to publish a sequence through a connectable signal, used as test data.</summary>
/// <param name="Name">The name shown in test results.</param>
/// <param name="Publish">Publishes a source through a connectable signal.</param>
/// <param name="StartValue">The value the published signal starts with, or <see langword="null"/> when it has none.</param>
public sealed record PublishVariant(
    string Name,
    Func<IObservableAsync<int>, ConnectableSignalAsync<int>> Publish,
    int? StartValue)
{
    /// <inheritdoc/>
    public override string ToString() => Name;
}
