// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Advanced;

/// <summary>Immutable accumulator that counts every observed value as an <see cref="int"/>.</summary>
/// <typeparam name="T">The observed value type.</typeparam>
[System.Diagnostics.DebuggerDisplay("CountAggregator: Result = {Result}")]
public readonly record struct CountAggregator<T> : IAggregator<T, int, CountAggregator<T>>
{
    /// <summary>Initializes a new instance of the <see cref="CountAggregator{T}"/> struct.</summary>
    /// <param name="result">The current accumulated count.</param>
    private CountAggregator(int result) => Result = result;

    /// <inheritdoc/>
    public int Result { get; }

    /// <inheritdoc/>
    public CountAggregator<T> Add(T value) => new(checked(Result + 1));
}
