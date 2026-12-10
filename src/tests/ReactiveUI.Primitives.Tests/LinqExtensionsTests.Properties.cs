// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Globalization;
using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks that the synchronous operators agree with their LINQ models.</summary>
public partial class LinqExtensionsTests
{
    /// <summary>The smallest generated value, kept small so that duplicates are common.</summary>
    private const int ValueMinimum = -5;

    /// <summary>The largest generated value, kept small so that duplicates are common.</summary>
    private const int ValueMaximum = 5;

    /// <summary>The longest generated source.</summary>
    private const int SourceLength = 40;

    /// <summary>The largest generated count, deliberately larger than some sources.</summary>
    private const int CountMaximum = 50;

    /// <summary>The divisor that separates even values from odd values.</summary>
    private const int Pair = 2;

    /// <summary>The multiplier used by the projection under test.</summary>
    private const int Multiplier = 3;

    /// <summary>The value placed around sources by the prepend and append operators.</summary>
    private const int Extra = 99;

    /// <summary>The seed for the accumulating operators.</summary>
    private const int Seed = 7;

    /// <summary>Generates short sources of small integers.</summary>
    private static readonly Gen<List<int>> Sources = Gen.Int[ValueMinimum, ValueMaximum].List[0, SourceLength];

    /// <summary>Generates a source together with a count.</summary>
    private static readonly Gen<(List<int> Values, int Count)> SourcesWithCounts =
        Gen.Select(Sources, Gen.Int[0, CountMaximum]);

    /// <summary>Map applies the projection to every value in order.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Map_WhenGivenAnySource_ThenMatchesSelect() =>
        await Assert.That(static () => Sources.Sample(static values =>
            Matches(values.ToSignal().Map(static x => (x * Multiplier) + 1), values.Select(static x => (x * Multiplier) + 1)))).ThrowsNothing();

    /// <summary>Keep emits exactly the values that satisfy the predicate.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Keep_WhenGivenAnySource_ThenMatchesWhere() =>
        await Assert.That(static () => Sources.Sample(static values =>
            Matches(values.ToSignal().Keep(static x => x % Pair == 0), values.Where(static x => x % Pair == 0)))).ThrowsNothing();

    /// <summary>Take emits the first count values, and Skip emits the rest.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TakeAndSkip_WhenGivenAnySourceAndCount_ThenMatchTakeAndSkipAndPartitionTheSource() =>
        await Assert.That(static () => SourcesWithCounts.Sample(static (values, count) =>
            Matches(values.ToSignal().Take(count), values.Take(count))
            && Matches(values.ToSignal().Skip(count), values.Skip(count))
            && Matches(values.ToSignal().Take(count).Chain(values.ToSignal().Skip(count)), values))).ThrowsNothing();

    /// <summary>A negative count is refused by Take and Skip.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TakeAndSkip_WhenTheCountIsNegative_ThenThrowArgumentOutOfRange() =>
        await Assert.That(static () => Gen.Int[int.MinValue, -1].Sample(static count =>
        {
            var source = Signal.Emit(1);

            return Assert.Throws<ArgumentOutOfRangeException>(() => source.Take(count)) is not null
                && Assert.Throws<ArgumentOutOfRangeException>(() => source.Skip(count)) is not null;
        })).ThrowsNothing();

    /// <summary>
    /// TakeWhile and SkipWhile split the source at the first value that fails the predicate, for list sources, for
    /// ranges (which take a dedicated loop, including a predicate that holds for the whole range) and for a reference type.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TakeWhileAndSkipWhile_WhenGivenAnySource_ThenMatchLinq() =>
        await Assert.That(static () => SourcesWithCounts.Sample(static (values, threshold) =>
        {
            var limit = threshold % (ValueMaximum + 1);
            var length = values.Count;
            var range = Enumerable.Range(0, length).ToArray();
            var text = values.Select(static x => x.ToString(CultureInfo.InvariantCulture)).ToArray();
            var textLimit = limit.ToString(CultureInfo.InvariantCulture);

            return Matches(values.ToSignal().TakeWhile(x => x <= limit), values.TakeWhile(x => x <= limit))
                && Matches(values.ToSignal().SkipWhile(x => x <= limit), values.SkipWhile(x => x <= limit))
                && Matches(Signal.Range(0, length).TakeWhile(x => x <= limit), range.TakeWhile(x => x <= limit))
                && Matches(Signal.Range(0, length).SkipWhile(x => x <= limit), range.SkipWhile(x => x <= limit))
                && Matches(Signal.Range(0, length).SkipWhile(static _ => true), [])
                && Matches(text.ToSignal().SkipWhile(x => x != textLimit), text.SkipWhile(x => x != textLimit));
        })).ThrowsNothing();

    /// <summary>Distinct and DistinctBy keep the first occurrence of each value or key.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task DistinctAndDistinctBy_WhenGivenAnySource_ThenMatchLinq() =>
        await Assert.That(static () => Sources.Sample(static values =>
            Matches(values.ToSignal().Distinct(), values.Distinct())
            && Matches(values.ToSignal().Distinct(EqualityComparer<int>.Default), values.Distinct())
            && Matches(values.ToSignal().DistinctBy(static x => x % Multiplier), values.DistinctBy(static x => x % Multiplier))
            && Matches(
                values.ToSignal().DistinctBy(static x => x % Multiplier, EqualityComparer<int>.Default),
                values.DistinctBy(static x => x % Multiplier)))).ThrowsNothing();

    /// <summary>Unique and UniqueBy drop a value only when it equals its direct predecessor.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task UniqueAndUniqueBy_WhenGivenAnySource_ThenDropOnlyAdjacentDuplicates() =>
        await Assert.That(static () => Sources.Sample(static values =>
        {
            var model = AdjacentDistinct(values, static x => x);
            var keyedModel = AdjacentDistinct(values, static x => x % Multiplier);

            return Matches(values.ToSignal().Unique(), model)
                && Matches(values.ToSignal().Unique(EqualityComparer<int>.Default), model)
                && Matches(values.ToSignal().UniqueBy(static x => x % Multiplier), keyedModel)
                && Matches(values.ToSignal().UniqueBy(static x => x % Multiplier, EqualityComparer<int>.Default), keyedModel);
        })).ThrowsNothing();

    /// <summary>Fold emits every running total and Reduce emits only the last one.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task FoldAndReduce_WhenGivenAnySource_ThenMatchRunningAndFinalAggregates() =>
        await Assert.That(static () => Sources.Sample(static values =>
        {
            List<int> running = [];
            var total = Seed;
            foreach (var value in values)
            {
                total += value;
                running.Add(total);
            }

            return Matches(values.ToSignal().Fold(Seed, static (acc, x) => acc + x), running)
                && Matches(values.ToSignal().Reduce(Seed, static (acc, x) => acc + x), [total]);
        })).ThrowsNothing();

    /// <summary>Count, Any, All and Contains agree with the LINQ answers.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CountAnyAllAndContains_WhenGivenAnySource_ThenMatchLinq() =>
        await Assert.That(static () => SourcesWithCounts.Sample(static (values, probe) =>
        {
            var target = (probe % (ValueMaximum - ValueMinimum + 1)) + ValueMinimum;
            var greater = values.Count(x => x > target);

            return Matches(values.ToSignal().Count(), [values.Count])
                && Matches(values.ToSignal().LongCount(), [(long)values.Count])
                && Matches(values.ToSignal().Count(x => x > target), [greater])
                && Matches(values.ToSignal().LongCount(x => x > target), [(long)greater])
                && Matches(values.ToSignal().Any(), [values.Count > 0])
                && Matches(values.ToSignal().Any(x => x == target), [values.Contains(target)])
                && Matches(values.ToSignal().All(x => x >= target), [values.TrueForAll(x => x >= target)])
                && Matches(values.ToSignal().Contains(target), [values.Contains(target)])
                && Matches(values.ToSignal().Contains(target, EqualityComparer<int>.Default), [values.Contains(target)])
                && Matches(values.ToSignal().IsEmpty(), [values.Count == 0]);
        })).ThrowsNothing();

    /// <summary>Lead, Prepend, Append and DefaultIfEmpty add the expected values around the source.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task LeadPrependAppendAndDefaultIfEmpty_WhenGivenAnySource_ThenMatchLinq() =>
        await Assert.That(static () => Sources.Sample(static values =>
            Matches(values.ToSignal().Lead(Extra), values.Prepend(Extra))
            && Matches(values.ToSignal().Prepend(Extra), values.Prepend(Extra))
            && Matches(values.ToSignal().Prepend(Extra, Extra + 1), [Extra, Extra + 1, .. values])
            && Matches(values.ToSignal().Prepend((IEnumerable<int>)[Extra, Extra + 1]), [Extra, Extra + 1, .. values])
            && Matches(values.ToSignal().Append(Extra), values.Append(Extra))
            && Matches(values.ToSignal().DefaultIfEmpty(), values.DefaultIfEmpty())
            && Matches(values.ToSignal().DefaultIfEmpty(Extra), values.DefaultIfEmpty(Extra)))).ThrowsNothing();

    /// <summary>CollectList and CollectArray gather the whole source into one value.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CollectListAndCollectArray_WhenGivenAnySource_ThenEmitTheWholeSourceOnce() =>
        await Assert.That(static () => Sources.Sample(static values =>
        {
            var list = Observe(values.ToSignal().CollectList());
            var array = Observe(values.ToSignal().CollectArray());

            return list.Values.Count == 1
                && list.Values[0].SequenceEqual(values)
                && array.Values.Count == 1
                && array.Values[0].SequenceEqual(values)
                && list.Completed == 1
                && array.Completed == 1;
        })).ThrowsNothing();

    /// <summary>Subscribes a recording observer to a synchronous signal.</summary>
    /// <typeparam name="T">The value type.</typeparam>
    /// <param name="signal">The signal to observe.</param>
    /// <returns>The observer holding everything the signal delivered.</returns>
    private static RecordingWitness<T> Observe<T>(IObservable<T> signal)
    {
        RecordingWitness<T> witness = new();
        using var subscription = signal.Subscribe(witness);
        return witness;
    }

    /// <summary>Checks a synchronous signal delivers the model values in order and then completes once with no error.</summary>
    /// <typeparam name="T">The value type.</typeparam>
    /// <param name="signal">The signal under test.</param>
    /// <param name="model">The expected values.</param>
    /// <returns><see langword="true"/> when the signal matches the model.</returns>
    private static bool Matches<T>(IObservable<T> signal, IEnumerable<T> model)
    {
        var witness = Observe(signal);
        return witness.Values.SequenceEqual(model) && witness.Completed == 1 && witness.Errors.Count == 0;
    }

    /// <summary>Removes every value whose key equals the key of the value before it.</summary>
    /// <typeparam name="T">The value type.</typeparam>
    /// <typeparam name="TKey">The key type.</typeparam>
    /// <param name="values">The values to filter.</param>
    /// <param name="keySelector">Selects the comparison key.</param>
    /// <returns>The values with adjacent duplicate keys removed.</returns>
    private static List<T> AdjacentDistinct<T, TKey>(List<T> values, Func<T, TKey> keySelector)
    {
        List<T> result = [];
        foreach (var value in values)
        {
            if (result.Count == 0 || !EqualityComparer<TKey>.Default.Equals(keySelector(result[^1]), keySelector(value)))
            {
                result.Add(value);
            }
        }

        return result;
    }
}
