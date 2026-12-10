// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Records what an async observer receives, safe for signals that deliver concurrently.</summary>
internal sealed class AsyncSignalRecorder
{
    /// <summary>Guards the recorded lists against concurrent delivery.</summary>
    private readonly Lock _gate = new();

    /// <summary>The values received, in arrival order.</summary>
    private readonly List<int> _values = [];

    /// <summary>The resumable errors received, in arrival order.</summary>
    private readonly List<Exception> _errors = [];

    /// <summary>Finishes with the terminal result.</summary>
    private readonly TaskCompletionSource<Result> _completed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>How many terminal results arrived.</summary>
    private int _completionCount;

    /// <summary>Gets a snapshot of the values received.</summary>
    internal int[] Values
    {
        get
        {
            lock (_gate)
            {
                return [.. _values];
            }
        }
    }

    /// <summary>Gets a snapshot of the resumable errors received.</summary>
    internal Exception[] Errors
    {
        get
        {
            lock (_gate)
            {
                return [.. _errors];
            }
        }
    }

    /// <summary>Gets a task that finishes with the terminal result.</summary>
    internal Task<Result> Completed => _completed.Task;

    /// <summary>Gets how many terminal results arrived.</summary>
    internal int CompletionCount => Volatile.Read(ref _completionCount);

    /// <summary>Subscribes to the sequence, recording everything it delivers.</summary>
    /// <param name="sequence">The sequence to record.</param>
    /// <returns>The subscription.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ValueTask<IAsyncDisposable> SubscribeAsync(IObservableAsync<int> sequence) =>
        sequence.SubscribeAsync(OnNextAsync, OnErrorResumeAsync, OnCompletedAsync);

    /// <summary>Records a value.</summary>
    /// <param name="value">The value.</param>
    /// <param name="cancellationToken">Not observed; recording never waits.</param>
    /// <returns>A completed task.</returns>
    internal ValueTask OnNextAsync(int value, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        lock (_gate)
        {
            _values.Add(value);
        }

        return default;
    }

    /// <summary>Records a resumable error.</summary>
    /// <param name="error">The error.</param>
    /// <param name="cancellationToken">Not observed; recording never waits.</param>
    /// <returns>A completed task.</returns>
    internal ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        lock (_gate)
        {
            _errors.Add(error);
        }

        return default;
    }

    /// <summary>Records the terminal result.</summary>
    /// <param name="result">The result.</param>
    /// <returns>A completed task.</returns>
    internal ValueTask OnCompletedAsync(Result result)
    {
        _ = Interlocked.Increment(ref _completionCount);
        _ = _completed.TrySetResult(result);
        return default;
    }
}
