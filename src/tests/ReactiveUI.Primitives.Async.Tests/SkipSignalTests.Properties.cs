// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks that combining skip counts preserves the dropped prefix.</summary>
public class SkipSignalTests
{
    /// <summary>The largest generated input sequence and the largest ordinary skip count.</summary>
    private const int SourceLimit = 30;

    /// <summary>Fused skips match LINQ at ordinary counts and when the sum exceeds the largest integer.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public Task FusedSkipsMatchLinqWithoutOverflow() =>
        Gen.Select(Gen.Int.Array[0, SourceLimit], Gen.Int[1, SourceLimit], Gen.Bool)
            .SampleAsync(static async (values, count, largeSkip) =>
            {
                var first = largeSkip ? int.MaxValue : count;
                var actual = values.ToAsyncSignal().Skip(first).Skip(count);
                var expected = values.Skip(first).Skip(count);

                await Assert.That((await actual.ToListAsync(CancellationToken.None)).SequenceEqual(expected)).IsTrue();
                var empty = SignalAsync.Empty<int>();
                var never = SignalAsync.Never<int>();
                await Assert.That(empty.Skip(count)).IsSameReferenceAs(empty);
                await Assert.That(never.Skip(count)).IsSameReferenceAs(never);
            });
}
