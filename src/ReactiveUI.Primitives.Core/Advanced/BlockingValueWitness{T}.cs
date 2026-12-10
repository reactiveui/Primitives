// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Advanced;

/// <summary>
/// Observer used by the value-returning <c>WaitFor</c> path: captures the last value,
/// signals the gate on terminal, swallows errors (caller's timeout / default reflects outcome).
/// </summary>
/// <typeparam name="T">The element type of the source.</typeparam>
/// <param name="done">The gate signalled on terminal.</param>
[System.Diagnostics.DebuggerDisplay("BlockingValueWitness: Result = {Result}")]
public sealed class BlockingValueWitness<T>(ManualResetEventSlim done) : IObserver<T>
{
    /// <summary>Gets the most recent value seen.</summary>
    public T? Result { get; private set; }

    /// <summary>Blocks until <paramref name="source"/> completes and returns the observed values.</summary>
    /// <param name="source">The source sequence.</param>
    /// <returns>The values observed before completion.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="source"/> is <see langword="null"/>.</exception>
    public static IEnumerable<T> ToEnumerable(IObservable<T> source)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);

        List<T> values = [];
        Exception? error = null;
        using ManualResetEventSlim completed = new();
        using var subscription = source.Subscribe(
            values.Add,
            ex =>
            {
                error = ex;
                completed.Set();
            },
            completed.Set);

        completed.Wait();

        return error is null ? values : CapturedFailure.Rethrow(error, values);
    }

    /// <inheritdoc/>
    public void OnNext(T value) => Result = value;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnError(Exception error) => done.Set();

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    [System.Diagnostics.CodeAnalysis.SuppressMessage(
        "Design",
        "SST2318:Members should not have identical bodies",
        Justification =
            "Completion and error are distinct IObserver<T> channels that deliberately share one action: "
            + "releasing the gate.")]
    public void OnCompleted() => done.Set();
}
