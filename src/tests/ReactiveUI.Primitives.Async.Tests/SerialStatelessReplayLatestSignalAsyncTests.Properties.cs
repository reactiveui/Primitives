// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks the lifetime of tokens received during replay.</summary>
public class SerialStatelessReplayLatestSignalAsyncTests
{
    /// <summary>A callback can reuse the replay token and both subscriptions observe cancellation when the signal is disposed.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public Task ReplayTokenCanBeReusedForAnotherSubscription() =>
        Gen.Int.SampleAsync(static async value =>
        {
            SerialStatelessReplayLatestSignalAsync<int> signal = new(new(value));
            ReplayWitness first = new();
            ReplayWitness second = new();
            await using (signal)
            {
                await using var firstSubscription = await signal.SubscribeAsync(first, CancellationToken.None);
                await using var secondSubscription = await signal.SubscribeAsync(second, first.Token);

                await Assert.That(first.Values.SequenceEqual([value])).IsTrue();
                await Assert.That(second.Values.SequenceEqual([value])).IsTrue();
                await Assert.That(first.Token.IsCancellationRequested).IsFalse();
                await Assert.That(second.Token.IsCancellationRequested).IsFalse();
            }

            await Assert.That(first.Token.IsCancellationRequested).IsTrue();
            await Assert.That(second.Token.IsCancellationRequested).IsTrue();
        });

    /// <summary>Records replay notifications without linking their tokens to a delegate subscription.</summary>
    private sealed class ReplayWitness : IObserverAsync<int>
    {
        /// <summary>Gets the replayed values.</summary>
        public List<int> Values { get; } = [];

        /// <summary>Gets the token delivered with the replayed value.</summary>
        public CancellationToken Token { get; private set; }

        /// <inheritdoc/>
        public ValueTask OnNextAsync(int value, CancellationToken cancellationToken)
        {
            Values.Add(value);
            Token = cancellationToken;
            return default;
        }

        /// <inheritdoc/>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public ValueTask OnErrorResumeAsync(Exception error, CancellationToken cancellationToken) => ValueTask.FromException(error);

        /// <inheritdoc/>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public ValueTask OnCompletedAsync(Result result) => default;

        /// <inheritdoc/>
        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public ValueTask DisposeAsync() => default;
    }
}
