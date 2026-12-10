// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Property-based checks of <see cref="FoldAsyncSignal{T, TAcc}"/>.</summary>
public class FoldAsyncSignalTests
{
    /// <summary>A subscriber receives every running total, whether each accumulator step finishes at once or later.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task FoldDeliversEveryRunningTotalToASubscriber() =>
        RunningTotalModel.Inputs.SampleAsync(static async (values, seed, yields) =>
        {
            List<int> received = [];
            TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var subscription = await values.ToAsyncSignal()
                .Fold(seed, RunningTotalModel.Accumulator(yields))
                .SubscribeAsync(
                    (total, _) =>
                    {
                        received.Add(total);
                        return default;
                    },
                    null,
                    _ =>
                    {
                        completed.SetResult();
                        return default;
                    });
            await completed.Task;

            await Assert.That(received.SequenceEqual(RunningTotalModel.Expected(values, seed, includeSeed: false))).IsTrue();
        });
}
