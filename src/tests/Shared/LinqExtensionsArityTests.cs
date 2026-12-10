// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.ArityOperators;
using SyncArityOperator = ReactiveUI.Primitives.ArityOperators.ArityOperator<System.IObservable<int>>;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>
/// Runs every sync <c>CombineLatest</c>, <c>SyncLatest</c> and <c>CombineLatestSignal</c> overload through the same
/// checks. Each test project compiles this file against its own generated <see cref="ArityOperatorTable"/>, so a new
/// arity joins these tests on the next build.
/// </summary>
public class LinqExtensionsArityTests
{
    /// <summary>The widest overload the library offers, which every family must reach.</summary>
    private const int MaxArity = 16;

    /// <summary>How many times its first value a source sends when it sends again.</summary>
    private const int ResendMultiplier = 3;

    /// <summary>The values emitted once every source has a value and one source then sends again.</summary>
    private const int ValuesAfterResend = 2;

    /// <summary>Gets every sync arity-based overload, as test data.</summary>
    /// <returns>One factory per overload.</returns>
    public static IEnumerable<Func<SyncArityOperator>> ArityOperators()
    {
        foreach (var entry in ArityOperatorTable.Observable)
        {
            yield return () => entry;
        }
    }

    /// <summary>Gets every sync arity-based overload paired with each of its source positions, as test data.</summary>
    /// <returns>One factory per overload and position.</returns>
    public static IEnumerable<Func<(SyncArityOperator Entry, int Source)>> ArityOperatorPositions()
    {
        foreach (var entry in ArityOperatorTable.Observable)
        {
            for (var source = 0; source < entry.Arity; source++)
            {
                var current = (entry, source);
                yield return () => current;
            }
        }
    }

    /// <summary>Verifies that every family in the table runs without gaps up to the widest overload.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task EveryFamilyCoversEveryArityUpToTheWidest()
    {
        var families = ArityOperatorTable.Observable.GroupBy(static entry => entry.Name[..entry.Name.LastIndexOf(' ')]).ToList();

        await Assert.That(families).IsNotEmpty();
        foreach (var family in families)
        {
            var arities = family.Select(static entry => entry.Arity).Order().ToList();
            await Assert.That(arities[^1]).IsEqualTo(MaxArity).Because(family.Key);
            await Assert.That(arities[^1] - arities[0] + 1).IsEqualTo(arities.Count).Because(family.Key);
        }
    }

    /// <summary>Verifies that every source sending a value emits the combination of all of them.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    public async Task WhenEverySourceSends_ThenTheCombinationIsEmitted(SyncArityOperator entry)
    {
        using var harness = ObservableArityHarness.Subscribe(entry);

        harness.EmitFirstValues();

        await Assert.That(harness.Values).Count().IsEqualTo(1);
        await Assert.That(harness.Values[0]).IsEqualTo(ObservableArityHarness.SumOf(entry.Arity));
    }

    /// <summary>Verifies that nothing is emitted while any one source has not sent a value.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that stays silent.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenASourceHasNoValue_ThenNothingIsEmitted(SyncArityOperator entry, int source)
    {
        using var harness = ObservableArityHarness.Subscribe(entry);

        harness.EmitFirstValues(skipped: source);

        await Assert.That(harness.Values).IsEmpty();
    }

    /// <summary>Verifies that a source sending again emits the combination with its new value.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that sends again.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenASourceSendsAgain_ThenTheNewCombinationIsEmitted(SyncArityOperator entry, int source)
    {
        using var harness = ObservableArityHarness.Subscribe(entry);
        harness.EmitFirstValues();

        var resent = ObservableArityHarness.ValueOf(source) * ResendMultiplier;
        harness.Sources[source].OnNext(resent);

        await Assert.That(harness.Values).Count().IsEqualTo(ValuesAfterResend);
        await Assert.That(harness.Values[^1]).IsEqualTo(ObservableArityHarness.SumOf(entry.Arity) - ObservableArityHarness.ValueOf(source) + resent);
    }

    /// <summary>Verifies that a failing source fails the combined sequence with its error.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that fails.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenASourceFails_ThenTheCombinedSequenceFailsWithItsError(SyncArityOperator entry, int source)
    {
        using var harness = ObservableArityHarness.Subscribe(entry);
        harness.EmitFirstValues();
        InvalidOperationException error = new("source failed");

        harness.Sources[source].OnError(error);
        harness.EmitFirstValues();

        await Assert.That(harness.Error).IsSameReferenceAs(error);
        await Assert.That(harness.Values).Count().IsEqualTo(1);
    }

    /// <summary>
    /// Verifies that the other sources keep their last values after completing, so the one still running goes on
    /// emitting, and the combined sequence completes only when that last source completes.
    /// </summary>
    /// <param name="entry">The overload under test.</param>
    /// <param name="source">The zero-based position of the source that completes last.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperatorPositions))]
    public async Task WhenOtherSourcesHaveCompleted_ThenTheLastSourceStillEmitsAndEndsTheSequence(SyncArityOperator entry, int source)
    {
        using var harness = ObservableArityHarness.Subscribe(entry);
        harness.EmitFirstValues();
        harness.CompleteAllBut(source);

        var resent = ObservableArityHarness.ValueOf(source) * ResendMultiplier;
        harness.Sources[source].OnNext(resent);

        await Assert.That(harness.IsCompleted).IsFalse();
        await Assert.That(harness.Values[^1]).IsEqualTo(ObservableArityHarness.SumOf(entry.Arity) - ObservableArityHarness.ValueOf(source) + resent);

        harness.Sources[source].OnCompleted();

        await Assert.That(harness.IsCompleted).IsTrue();
    }

    /// <summary>Verifies that values sent after disposal are ignored, and that disposing twice is safe.</summary>
    /// <param name="entry">The overload under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ArityOperators))]
    public async Task WhenDisposed_ThenLaterValuesAreIgnored(SyncArityOperator entry)
    {
        var harness = ObservableArityHarness.Subscribe(entry);
        harness.EmitFirstValues();

        harness.Dispose();
        harness.Dispose();
        harness.EmitFirstValues();

        await Assert.That(harness.Values).Count().IsEqualTo(1);
    }
}
