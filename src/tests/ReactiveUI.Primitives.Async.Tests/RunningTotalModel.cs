// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>A running-total model for accumulating operators, with accumulator steps that finish at once or later.</summary>
internal static class RunningTotalModel
{
    /// <summary>The longest generated stream.</summary>
    internal const int InputLimit = 24;

    /// <summary>The smallest generated value.</summary>
    private const int MinValue = -100;

    /// <summary>The largest generated value.</summary>
    private const int MaxValue = 100;

    /// <summary>Gets a generator for the input values, the seed and whether each accumulator step yields first.</summary>
    internal static Gen<(int[] Values, int Seed, bool[] Yields)> Inputs { get; } = Gen.Select(
        Gen.Int[MinValue, MaxValue].Array[0, InputLimit],
        Gen.Int[MinValue, MaxValue],
        Gen.Bool.Array[InputLimit]);

    /// <summary>Creates an accumulator that adds each value, yielding first on the steps <paramref name="yields"/> marks.</summary>
    /// <param name="yields">Whether each step finishes asynchronously, cycling when the stream is longer.</param>
    /// <returns>The accumulator.</returns>
    internal static Func<int, int, CancellationToken, ValueTask<int>> Accumulator(bool[] yields)
    {
        var step = 0;
        return (accumulated, value, _) =>
        {
            var yieldFirst = yields[step % yields.Length];
            step++;
            return yieldFirst ? AccumulateAfterYieldAsync(accumulated, value) : new(accumulated + value);
        };
    }

    /// <summary>Computes every running total, optionally preceded by the seed.</summary>
    /// <param name="values">The input values.</param>
    /// <param name="seed">The starting total.</param>
    /// <param name="includeSeed">Whether the seed is the first output.</param>
    /// <returns>The expected outputs.</returns>
    internal static List<int> Expected(int[] values, int seed, bool includeSeed)
    {
        List<int> expected = includeSeed ? [seed] : [];
        var total = seed;
        foreach (var value in values)
        {
            total += value;
            expected.Add(total);
        }

        return expected;
    }

    /// <summary>Adds two values after yielding, so the step finishes asynchronously.</summary>
    /// <param name="accumulated">The running total.</param>
    /// <param name="value">The value to add.</param>
    /// <returns>The new total.</returns>
    private static async ValueTask<int> AccumulateAfterYieldAsync(int accumulated, int value)
    {
        await Task.Yield();
        return accumulated + value;
    }
}
