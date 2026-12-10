// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.ArityOperators;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Sources combined by one arity-based operator overload, and what the combined sequence delivered.</summary>
/// <param name="Sources">The source signals, in argument order.</param>
/// <param name="Values">Every value the combined sequence emitted.</param>
/// <param name="Errors">Every resumable error the combined sequence forwarded.</param>
/// <param name="Completed">Finishes with the combined sequence's terminal result.</param>
/// <param name="Subscription">The subscription to the combined sequence.</param>
internal sealed record ArityOperatorHarness(
    ISignalAsync<int>[] Sources,
    List<int> Values,
    List<Exception> Errors,
    Task<Result> Completed,
    IAsyncDisposable Subscription) : IAsyncDisposable
{
    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask DisposeAsync() => Subscription.DisposeAsync();

    /// <summary>Gets the value a source emits first, distinct per source so every sum is unique.</summary>
    /// <param name="source">The zero-based source position.</param>
    /// <returns>The source's first value.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int ValueOf(int source) => 1 << source;

    /// <summary>Gets the sum of every source's first value.</summary>
    /// <param name="count">The number of sources.</param>
    /// <returns>The first combined value.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int SumOf(int count) => (1 << count) - 1;

    /// <summary>Creates the sources and subscribes to their sum, recording what the combined sequence delivers.</summary>
    /// <param name="entry">The operator overload under test.</param>
    /// <returns>The subscribed harness.</returns>
    internal static async Task<ArityOperatorHarness> SubscribeAsync(ArityOperator<IObservableAsync<int>> entry)
    {
        var count = entry.Arity;
        var sources = new ISignalAsync<int>[count];
        var observables = new IObservableAsync<int>[count];
        for (var index = 0; index < count; index++)
        {
            sources[index] = Signal.Create<int>();
            observables[index] = sources[index].Values;
        }

        List<int> values = [];
        List<Exception> errors = [];
        TaskCompletionSource<Result> completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscription = await entry.Combine(observables).SubscribeAsync(
            (value, _) =>
            {
                values.Add(value);
                return default;
            },
            (error, _) =>
            {
                errors.Add(error);
                return default;
            },
            result =>
            {
                _ = completed.TrySetResult(result);
                return default;
            });

        return new(sources, values, errors, completed.Task, subscription);
    }

    /// <summary>Sends each source its first value, skipping one source when asked.</summary>
    /// <param name="skipped">The source to leave silent, or -1 to send every source a value.</param>
    /// <returns>A task that completes once the values are delivered.</returns>
    internal async Task EmitFirstValuesAsync(int skipped = -1)
    {
        for (var source = 0; source < Sources.Length; source++)
        {
            if (source != skipped)
            {
                await Sources[source].OnNextAsync(ValueOf(source), CancellationToken.None);
            }
        }
    }

    /// <summary>Completes every source successfully, in the given order.</summary>
    /// <param name="order">The source positions, in completion order.</param>
    /// <returns>A task that completes once every source has completed.</returns>
    internal async Task CompleteInOrderAsync(IEnumerable<int> order)
    {
        foreach (var source in order)
        {
            await Sources[source].OnCompletedAsync(Result.Success);
        }
    }
}
