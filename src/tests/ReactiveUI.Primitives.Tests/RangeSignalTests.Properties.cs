// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks that the range, repeat and generate sources agree with LINQ and System.Reactive.</summary>
public class RangeSignalTests
{
    /// <summary>The largest count generated.</summary>
    private const int CountMaximum = 40;

    /// <summary>How close to the ends of the int range the starts are drawn.</summary>
    private const int EdgeDistance = 60;

    /// <summary>The most ranges concatenated or switched in one check.</summary>
    private const int RangeListMaximum = 6;

    /// <summary>The largest start used for ranges that must not overflow.</summary>
    private const int SafeStartMaximum = 1000;

    /// <summary>The multiplier applied by the zip selector.</summary>
    private const int ZipScale = 2;

    /// <summary>The number of ticks that lets every scheduled range finish.</summary>
    private const long AdvanceTicks = TimeSpan.TicksPerDay;

    /// <summary>Generates range starts that favour both ends of the int range.</summary>
    private static readonly Gen<int> Starts = Gen.OneOf(
        Gen.Int,
        Gen.Int[int.MaxValue - EdgeDistance, int.MaxValue],
        Gen.Int[int.MinValue, int.MinValue + EdgeDistance],
        Gen.Int[-SafeStartMaximum, SafeStartMaximum]);

    /// <summary>Generates counts, including negative ones that must be refused.</summary>
    private static readonly Gen<int> Counts = Gen.OneOf(Gen.Int[0, CountMaximum], Gen.Int[-CountMaximum, CountMaximum]);

    /// <summary>Generates ranges that never overflow.</summary>
    private static readonly Gen<(int Start, int Count)> SafeRanges =
        Gen.Select(Gen.Int[-SafeStartMaximum, SafeStartMaximum], Gen.Int[0, CountMaximum]);

    /// <summary>Range emits what Enumerable.Range yields and rejects exactly the pairs Enumerable.Range rejects.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Range_WhenGivenAnyStartAndCount_ThenMatchesEnumerableRange() =>
        await Assert.That(static () => Gen.Select(Starts, Counts).Sample(static (start, count) =>
        {
            var valid = count >= 0 && (long)start + count - 1 <= int.MaxValue;
            if (!valid)
            {
                return Assert.Throws<ArgumentOutOfRangeException>(() => Signal.Range(start, count)) is not null
                    && Assert.Throws<ArgumentOutOfRangeException>(() => Signal.Sequence(start, count)) is not null
                    && Assert.Throws<ArgumentOutOfRangeException>(() => Signal.Range(start, count, new VirtualClock())) is not null
                    && Assert.Throws<ArgumentOutOfRangeException>(() => Signal.Sequence(start, count, new VirtualClock())) is not null;
            }

            var model = Enumerable.Range(start, count);

            return RecordingWitness<int>.Run(Signal.Range(start, count)).CompletedWith(model)
                && RecordingWitness<int>.Run(Signal.Sequence(start, count)).CompletedWith(model);
        })).ThrowsNothing();

    /// <summary>A range on a virtual clock emits the same values once the clock advances.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Range_WhenScheduledOnAVirtualClock_ThenEmitsTheSameValues() =>
        await Assert.That(static () => SafeRanges.Sample(static range =>
        {
            VirtualClock clock = new();
            RecordingWitness<int> recording = new();
            using var subscription = Signal.Range(range.Start, range.Count, clock).Subscribe(recording);
            clock.AdvanceBy(TimeSpan.FromTicks(AdvanceTicks));

            return recording.CompletedWith(Enumerable.Range(range.Start, range.Count));
        })).ThrowsNothing();

    /// <summary>The callback subscription of a range and of a repeated value emits the same values as the observer subscription.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Subscribe_WhenUsingCallbacks_ThenRangeAndRepeatEmitTheSameValuesAsObservers() =>
        await Assert.That(static () => SafeRanges.Sample(static range =>
        {
            List<int> rangeValues = [];
            var rangeCompletions = 0;
            _ = new RangeSignal(range.Start, range.Count).Subscribe(rangeValues.Add, static _ => { }, () => rangeCompletions++);
            List<int> repeatValues = [];
            var repeatCompletions = 0;
            _ = new RepeatSignal<int>(range.Start, range.Count).Subscribe(repeatValues.Add, static _ => { }, () => repeatCompletions++);

            return rangeValues.SequenceEqual(Enumerable.Range(range.Start, range.Count))
                && repeatValues.SequenceEqual(Enumerable.Repeat(range.Start, range.Count))
                && rangeCompletions == 1
                && repeatCompletions == 1
                && RecordingWitness<int>.Run(new RangeSignal(range.Start, range.Count)).CompletedWith(rangeValues)
                && RecordingWitness<int>.Run(new RepeatSignal<int>(range.Start, range.Count)).CompletedWith(repeatValues);
        })).ThrowsNothing();

    /// <summary>Concatenating ranges equals Enumerable.Concat, and zipping two ranges equals Enumerable.Zip even when their lengths differ.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ConcatAndZip_WhenGivenRanges_ThenMatchEnumerable() =>
        await Assert.That(static () => Gen.Select(SafeRanges.List[0, RangeListMaximum], SafeRanges, SafeRanges).Sample(static (ranges, left, right) =>
        {
            var signals = ranges.Select(static range => Signal.Range(range.Start, range.Count)).ToArray();
            var concatModel = ranges.SelectMany(static range => Enumerable.Range(range.Start, range.Count)).ToList();
            var zipModel = Enumerable.Range(left.Start, left.Count).Zip(Enumerable.Range(right.Start, right.Count), static (a, b) => (a * ZipScale) - b).ToList();
            var zipped = Signal.Range(left.Start, left.Count).Zip(Signal.Range(right.Start, right.Count), static (a, b) => (a * ZipScale) - b);

            return RecordingWitness<int>.Run(Signal.Concat(signals)).CompletedWith(concatModel)
                && RecordingWitness<int>.Run(Signal.Chain(signals)).CompletedWith(concatModel)
                && RecordingWitness<int>.Run(zipped).CompletedWith(zipModel);
        })).ThrowsNothing();

    /// <summary>Repeating a value or a finite source equals Enumerable.Repeat, and a negative count is refused.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Repeat_WhenGivenACount_ThenMatchesEnumerableRepeat() =>
        await Assert.That(static () => Gen.Select(Gen.Int, Gen.Int[-CountMaximum, CountMaximum], Gen.Int[0, CountMaximum].List[0, RangeListMaximum]).Sample(static (value, count, source) =>
            count < 0
                ? Assert.Throws<ArgumentOutOfRangeException>(() => Signal.Loop(value, count)) is not null
                    && Assert.Throws<ArgumentOutOfRangeException>(() => source.ToSignal().Repeat(count)) is not null
                : RecordingWitness<int>.Run(Signal.Loop(value, count)).CompletedWith(Enumerable.Repeat(value, count))
                    && RecordingWitness<int>.Run(source.ToSignal().Repeat(count)).CompletedWith(Enumerable.Repeat(source, count).SelectMany(static values => values)))).ThrowsNothing();

    /// <summary>Unfold and Iterate equal the equivalent loop and System.Reactive's Generate.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Unfold_WhenGivenAStateMachine_ThenMatchesTheLoopAndGenerate() =>
        await Assert.That(static () => Gen.Select(Gen.Int[-SafeStartMaximum, SafeStartMaximum], Gen.Int[1, CountMaximum], Gen.Int[1, CountMaximum]).Sample(static (start, limit, step) =>
        {
            List<string> model = [];
            for (var state = start; state < start + limit; state += step)
            {
                model.Add($"v{state}");
            }

            var end = start + limit;

            return RecordingWitness<string>.Run(Signal.Unfold(start, state => state < end, state => state + step, static state => $"v{state}")).CompletedWith(model)
                && RecordingWitness<string>.Run(Signal.Iterate(start, state => state < end, state => state + step, static state => $"v{state}")).CompletedWith(model)
                && RecordingWitness<string>.Run(Signal.Generate(start, state => state < end, state => state + step, static state => $"v{state}")).CompletedWith(model)
                && RecordingWitness<string>.Run(System.Reactive.Linq.Observable.Generate(start, state => state < end, state => state + step, static state => $"v{state}")).CompletedWith(model);
        })).ThrowsNothing();

    /// <summary>Switching over an indexable list of ranges takes the fast path and matches the general path behind a lazy enumerable.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Switch_WhenGivenAListOfRanges_ThenTheFastPathMatchesTheGeneralPath() =>
        await Assert.That(static () => SafeRanges.List[0, RangeListMaximum].Sample(static ranges =>
        {
            var inners = ranges.Select(static range => Signal.Range(range.Start, range.Count)).ToList();
            var model = ranges.SelectMany(static range => Enumerable.Range(range.Start, range.Count)).ToList();
            var lazy = inners.Select(static inner => inner);

            return RecordingWitness<int>.Run(Signal.Switch(Signal.FromEnumerable(inners))).CompletedWith(model)
                && RecordingWitness<int>.Run(Signal.Switch(Signal.FromEnumerable(lazy))).CompletedWith(model);
        })).ThrowsNothing();
}
