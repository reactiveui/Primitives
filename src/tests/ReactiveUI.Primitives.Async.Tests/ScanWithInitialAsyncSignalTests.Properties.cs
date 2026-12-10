// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Property-based checks of the asynchronous-accumulator form of <c>ScanWithInitial</c>.</summary>
public class ScanWithInitialAsyncSignalTests
{
    /// <summary>The output is the seed then every running total, whether each step finishes at once or later.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task ScanWithInitialMatchesARunningTotal() =>
        RunningTotalModel.Inputs.SampleAsync(static async (values, seed, yields) =>
        {
            var result = await values.ToAsyncSignal()
                .ScanWithInitial(seed, RunningTotalModel.Accumulator(yields))
                .ToListAsync();

            await Assert.That(result.SequenceEqual(RunningTotalModel.Expected(values, seed, includeSeed: true))).IsTrue();
        });
}
