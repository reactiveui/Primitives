// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Threading.Channels;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks async enumerable bridges as a lossless round trip.</summary>
public class AsyncEnumerableSignalTests
{
    /// <summary>The longest generated stream.</summary>
    private const int InputLimit = 32;

    /// <summary>Crossing both async enumerable adapters preserves every value in order.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task BridgeRoundTripPreservesValues() =>
        Gen.Int.Array[0, InputLimit].SampleAsync(static async values =>
        {
            var token = CancellationToken.None;
            var enumerable = values.ToAsyncSignal().ToAsyncEnumerable(static () => Channel.CreateUnbounded<int>());
            var result = await SignalAsync.FromAsyncEnumerable(enumerable).ToListAsync(token);
            await Assert.That(result.SequenceEqual(values)).IsTrue();
        });
}
