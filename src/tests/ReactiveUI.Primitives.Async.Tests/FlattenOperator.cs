// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>A named operator that flattens a source of sources into one sequence, used as test data.</summary>
/// <param name="Name">The name shown in test results.</param>
/// <param name="Flatten">Flattens the outer source.</param>
public sealed record FlattenOperator(string Name, Func<IObservableAsync<IObservableAsync<int>>, IObservableAsync<int>> Flatten)
{
    /// <inheritdoc/>
    public override string ToString() => Name;
}
