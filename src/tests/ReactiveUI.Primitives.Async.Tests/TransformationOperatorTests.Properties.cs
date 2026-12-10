// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks asynchronous transformations against LINQ.</summary>
public partial class TransformationOperatorTests
{
    /// <summary>The largest generated source.</summary>
    private const int PropertySourceLimit = 30;

    /// <summary>The synchronous predicate choice in a generated chain.</summary>
    private const int SyncKeep = 2;

    /// <summary>Generates many duplicate values to exercise distinct and filtering paths.</summary>
    private static readonly Gen<int[]> PropertyValues = Gen.Int[-8, 8].Array[0, PropertySourceLimit];

    /// <summary>Sync and async projection and filter delegates agree with LINQ on cold and manually driven sources.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task MapAndKeepMatchLinqForColdAndPushedValues() =>
        Gen.Select(PropertyValues, Gen.Int[0, 3].Array[1, 4], Gen.Int[-8, 8])
            .SampleAsync(static async (values, steps, threshold) =>
            {
                var token = CancellationToken.None;
                await using SerialSignalAsync<int> active = new();
                var pushed = ApplyMapAndKeep(active, steps, threshold).ToListAsync(token);
                var cold = ApplyMapAndKeep(values.ToAsyncSignal(), steps, threshold);
                IEnumerable<int> model = values;
                foreach (var step in steps)
                {
                    model = step is 0 or 1
                        ? model.Select(value => value + threshold)
                        : model.Where(value => value >= threshold);
                }

                foreach (var value in values)
                {
                    await active.OnNextAsync(value, token);
                }

                await active.OnCompletedAsync(Result.Success);
                await Assert.That((await pushed).SequenceEqual(model)).IsTrue();
                await Assert.That((await cold.ToListAsync(token)).SequenceEqual(model)).IsTrue();
            });

    /// <summary>Subsequence and distinct operators match their LINQ counterparts for small finite sources.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task SubsequenceOperatorsMatchLinq() =>
        Gen.Select(PropertyValues, Gen.Int[0, PropertySourceLimit], Gen.Int[-8, 8], Gen.Bool)
            .SampleAsync(static async (values, count, threshold, yieldFirst) =>
            {
                var token = CancellationToken.None;
                var source = values.ToAsyncSignal();
                var expected = values.Skip(count).TakeWhile(value => value != threshold).Distinct();

                // A predicate that yields first completes asynchronously, which takes TakeWhile's awaited path.
                var actual = source.Skip(count)
                    .TakeWhile((value, _) => yieldFirst
                        ? KeepAfterYieldAsync(value != threshold)
                        : ValueTask.FromResult(value != threshold))
                    .Distinct();

                await Assert.That((await actual.ToListAsync(token)).SequenceEqual(expected)).IsTrue();
                await Assert.That((await source.Take(count).ToListAsync(token)).SequenceEqual(values.Take(count))).IsTrue();
                var skipped = await source.SkipWhile(value => value != threshold).ToListAsync(token);
                await Assert.That(skipped.SequenceEqual(values.SkipWhile(value => value != threshold))).IsTrue();
            });

    /// <summary>Returns <paramref name="keep"/> after yielding, so the predicate never completes synchronously.</summary>
    /// <param name="keep">The predicate result.</param>
    /// <returns>The result, after a yield.</returns>
    private static async ValueTask<bool> KeepAfterYieldAsync(bool keep)
    {
        await Task.Yield();
        return keep;
    }

    /// <summary>Applies the generated sequence of projection and filter operators.</summary>
    /// <param name="source">The source whose values are transformed.</param>
    /// <param name="steps">The operator choices, including both delegate shapes.</param>
    /// <param name="threshold">The offset and filter limit.</param>
    /// <returns>The transformed source.</returns>
    private static IObservableAsync<int> ApplyMapAndKeep(IObservableAsync<int> source, int[] steps, int threshold)
    {
        foreach (var step in steps)
        {
            source = step switch
            {
                0 => source.Map(value => value + threshold),
                1 => source.Map((value, _) => ValueTask.FromResult(value + threshold)),
                SyncKeep => source.Keep(value => value >= threshold),
                _ => source.Keep((value, _) => ValueTask.FromResult(value >= threshold)),
            };
        }

        return source;
    }
}
