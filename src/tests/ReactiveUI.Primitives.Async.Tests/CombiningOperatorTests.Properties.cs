// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks multi-source operators against independent sequence models.</summary>
public partial class CombiningOperatorTests
{
    /// <summary>The largest generated interleaving.</summary>
    private const int PropertyScriptLimit = 48;

    /// <summary>Zip pairs each source's values in arrival order regardless of the interleaving between sources.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task ZipMatchesLinqAcrossInterleavings() =>
        Gen.Select(Gen.Bool, Gen.Int).Array[0, PropertyScriptLimit].SampleAsync(static async script =>
        {
            var token = CancellationToken.None;
            await using SerialSignalAsync<int> left = new();
            await using SerialSignalAsync<int> right = new();
            var values = left.Zip(right).ToListAsync(token);
            foreach (var (isLeft, value) in script)
            {
                await (isLeft ? left : right).OnNextAsync(value, token);
            }

            await left.OnCompletedAsync(Result.Success);
            await right.OnCompletedAsync(Result.Success);

            var expected = script.Where(static step => step.Item1).Select(static step => step.Item2)
                .Zip(script.Where(static step => !step.Item1).Select(static step => step.Item2));
            await Assert.That((await values).SequenceEqual(expected)).IsTrue();
        });
}
