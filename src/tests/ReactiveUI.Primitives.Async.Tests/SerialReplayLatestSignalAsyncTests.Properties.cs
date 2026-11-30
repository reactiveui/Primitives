// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks serial and concurrent replay-latest signals against the same late-subscription model.</summary>
public class SerialReplayLatestSignalAsyncTests
{
    /// <summary>The largest generated input.</summary>
    private const int InputLimit = 24;

    /// <summary>Before termination a late subscriber gets the latest value, while after termination it gets only the result.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task LateReplayAndTerminalMatchTheModel() =>
        Gen.Select(Gen.Int.Array[0, InputLimit], Gen.Int[0, InputLimit], Gen.Bool, Gen.Bool).SampleAsync(static async (values, offset, concurrent, fail) =>
        {
            var token = CancellationToken.None;
            await using ISignalAsync<int> source = concurrent ? new ConcurrentReplayLatestSignalAsync<int>(default) : new SerialReplayLatestSignalAsync<int>(default);
            var split = offset % (values.Length + 1);
            foreach (var value in values.Take(split))
            {
                await source.OnNextAsync(value, token);
            }

            List<int> observed = [];
            List<Result> terminals = [];
            Func<int, CancellationToken, ValueTask> recordValue = (value, _) =>
            {
                observed.Add(value);
                return default;
            };
            Func<Result, ValueTask> recordTerminal = result =>
            {
                terminals.Add(result);
                return default;
            };
            var observer = new CallbackWitnessAsync<int>(recordValue, null, recordTerminal);
            await using var subscription = await source.Values.SubscribeAsync(observer, token);
            foreach (var value in values.Skip(split))
            {
                await source.OnNextAsync(value, token);
            }

            var result = fail ? Result.Failure(new InvalidOperationException("Source failed")) : Result.Success;
            await source.OnCompletedAsync(result);
            await Assert.That(observed.SequenceEqual(values.Skip(Math.Max(0, split - 1)))).IsTrue();
            await Assert.That(terminals).IsCollectionEqualTo([result]);

            observed.Clear();
            terminals.Clear();
            var late = new CallbackWitnessAsync<int>(recordValue, null, recordTerminal);
            await using var lateSubscription = await source.Values.SubscribeAsync(late, token);
            await Assert.That(observed).IsEmpty();
            await Assert.That(terminals).IsCollectionEqualTo([result]);
        });
}
